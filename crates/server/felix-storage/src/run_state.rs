//! Whether the last broker on a data directory stopped cleanly.
//!
//! `<durable root>/run-state` says either that a broker is running there, and
//! whether its fsync mode acknowledges records before they are synced, or that
//! the last one stopped after syncing everything it acknowledged. A crash
//! leaves the first. Under `FsyncMode::Periodic` or `None` a crash of the
//! machine can have lost acknowledged records while the storage id stayed the
//! same, so [`begin`] gives the directory a new id, and peers start their copy
//! of it over. A crash of the process alone loses nothing the kernel accepted,
//! so the record also names the boot it was written in, and a crash in the
//! boot still running keeps the id. See `docs/durable-storage.md`, "Storage
//! identity".
//!
//! `<durable root>/registration` keeps the node incarnation the control plane
//! last gave this broker. A directory restored from a snapshot or copied in
//! carries an older one than the control plane holds, which a crash cannot
//! show, so [`begin`] rotates the id for that too.
//!
//! `<durable root>/head-trimmed` says a log here may hold a head trim, which
//! an older broker cannot read. The broker writes it before it stores its
//! first trim record, whether it leads the shard or replicates it, and never
//! removes it, so a broker can refuse to join a fleet that has not finalized
//! `head_trim` without opening every log. See [`record_head_trimmed`].
//!
//! `<durable root>/vouched-unsynced` says a Raft copy here told a leader it
//! had written a record before syncing it, so a machine crash rotates the id
//! whatever the fsync mode. See [`record_vouched_unsynced`].
//!
//! `<durable root>/record-headers` says the same of a record with a key or
//! headers block and `record_headers`. See
//! [`record_headers_stored`].
//!
//! `<durable root>/replaced-storage` says the control plane once registered
//! this node under another storage id, so this directory may lack copies the
//! node held. See [`record_replaced`].
//!
//! `<durable root>/rotated-ids` names the ids this directory had before a
//! crash rotated them while it kept every ballot. See [`record_rotated_id`].
//!
//! `<durable root>/relaxed-crash-id` names the id a relaxed crash or a
//! restore through Felix's tooling gave the directory, so a standalone
//! broker can tell that a rotated copy was rotated by one of them, and not
//! by an operator deleting the id. See [`reform_evidence`].
//!
//! `<durable root>/restore-pending` says a restore tool is rotating the id.
//! No start runs while it is there. See [`rotate_for_restore`].
//!
//! `<durable root>/run-token` pairs the directory with a witness outside it,
//! which a restore cannot bring back. See [`witness`].

mod boot;
pub(crate) mod rotation;
pub mod witness;

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use parking_lot::Mutex;

pub use self::boot::{BootId, this_boot};
pub use self::rotation::rotate_storage_id;
use crate::io::sync_dir;
use crate::storage_identity::{self, Origin, StorageId};
use crate::{Result, StorageError};

/// `"FLRN"`: Felix RuN.
const MAGIC: u32 = 0x464C_524E;
const VERSION: u16 = 1;
/// A running record that names its boot. Older builds do not decode it, which
/// they read as a relaxed crash, as they would read the record they wrote for
/// the same run. A clean stop is always written at [`VERSION`], so a
/// downgrade after one keeps the id.
const VERSION_BOOT: u16 = 2;
/// magic(4) + version(2) + state(1) + flags(1) + id(16) + crc(4) over
/// everything before it.
pub(crate) const ENCODED_LEN: usize = 28;
/// [`ENCODED_LEN`] with the boot(16) before the crc.
pub(crate) const ENCODED_LEN_BOOT: usize = 44;
/// The file's name under the durable root. Not a directory, so shard
/// discovery passes over it.
pub const FILE_NAME: &str = "run-state";

/// `"FLRG"`: Felix ReGistration.
const REGISTRATION_MAGIC: u32 = 0x464C_5247;
const REGISTRATION_VERSION: u16 = 1;
/// magic(4) + version(2) + incarnation(8) + crc(4) over everything before it.
pub(crate) const REGISTRATION_LEN: usize = 18;
/// The registration record's name under the durable root.
pub const REGISTRATION_FILE_NAME: &str = "registration";

const RUNNING: u8 = 1;
const STOPPED: u8 = 2;
/// The run acknowledges records before they are synced.
const RELAXED: u8 = 1;

/// Directories whose record [`forget_boot`] rewrites once any log in this
/// process is poisoned. See [`watch_poison`].
static WATCHED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// The boot each directory's run began in, which [`record_vouched_unsynced`]
/// names in the record of a run that began strict.
static BEGAN_IN: Mutex<Vec<(PathBuf, Option<BootId>)>> = Mutex::new(Vec::new());

/// Directories whose run under way began relaxed, so a machine crash of it
/// rotates the storage id. See [`rotates_on_crash`].
static RELAXED_RUNS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// Held across a read, decision, and rewrite of the run-state record so
/// [`forget_boot`], [`name_boot`], [`mark_clean`], and [`begin_with`] never
/// interleave or overwrite each other's updates, and writers of the shared
/// temporary file stay apart.
///
/// Global lock order across this module is strictly:
/// `REWRITE` -> `ID_RECORDS` -> `DURABLE_CHANGES` -> leaf locks
/// (`STOPPED_DIRS`, `WATCHED`, `BEGAN_IN`, `RELAXED_RUNS`).
/// Any durable sync failure while `REWRITE` or `ID_RECORDS` is held on the
/// current thread defers [`forget_watched`] until the outermost guard drops.
static REWRITE: Mutex<()> = Mutex::new(());

thread_local! {
    /// Nesting depth of `REWRITE` and `ID_RECORDS` guards on the current
    /// thread. While non-zero, [`durable_change`] queues failed-sync
    /// directories here instead of calling [`forget_watched`] inline.
    static DEFER_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static DEFERRED_STOPS: std::cell::RefCell<Vec<PathBuf>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

struct StopDeferral;

impl StopDeferral {
    fn enter() -> Self {
        DEFER_DEPTH.with(|depth| depth.set(depth.get() + 1));
        Self
    }

    fn defer(dir: &Path) -> bool {
        DEFER_DEPTH.with(|depth| {
            if depth.get() == 0 {
                return false;
            }
            DEFERRED_STOPS.with(|stops| stops.borrow_mut().push(dir.to_path_buf()));
            true
        })
    }

    fn leave(self) {
        std::mem::forget(self);
        Self::finish();
    }

    fn finish() {
        let drain = DEFER_DEPTH.with(|depth| {
            let next = depth.get().saturating_sub(1);
            depth.set(next);
            next == 0
        });
        if drain {
            let dirs: Vec<PathBuf> =
                DEFERRED_STOPS.with(|stops| std::mem::take(&mut *stops.borrow_mut()));
            for dir in dirs {
                crate::disk_log::note_lost_durability(&dir);
                forget_watched(&dir);
            }
        }
    }
}

impl Drop for StopDeferral {
    fn drop(&mut self) {
        Self::finish();
    }
}

pub(crate) struct DeferredLockGuard {
    guard: Option<parking_lot::MutexGuard<'static, ()>>,
    deferral: Option<StopDeferral>,
}

impl Drop for DeferredLockGuard {
    fn drop(&mut self) {
        // Release the mutex before running any deferred `forget_watched`,
        // which re-acquires `REWRITE`.
        drop(self.guard.take());
        if let Some(deferral) = self.deferral.take() {
            deferral.leave();
        }
    }
}

fn lock_rewrite() -> DeferredLockGuard {
    let guard = REWRITE.lock();
    DeferredLockGuard {
        guard: Some(guard),
        deferral: Some(StopDeferral::enter()),
    }
}

pub(crate) fn lock_id_records() -> DeferredLockGuard {
    let guard = ID_RECORDS.lock();
    DeferredLockGuard {
        guard: Some(guard),
        deferral: Some(StopDeferral::enter()),
    }
}

/// What the record says about the run before this one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LastRun {
    /// No record: a new directory, or one only older builds have run on.
    Unrecorded,
    /// It stopped after syncing everything it acknowledged.
    Clean,
    /// It did not stop cleanly. `relaxed` when its fsync mode acknowledged
    /// records before syncing them, so the crash may have lost some. `boot`
    /// is the boot it ran in, when it recorded one. A record that does not
    /// decode, or that names another storage id, reads as a relaxed crash in
    /// an unknown boot.
    Crashed { relaxed: bool, boot: Option<BootId> },
}

/// The node incarnation this directory last recorded, from
/// [`record_registration`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recorded {
    /// No record: a new directory, or one only older builds have run on.
    Unrecorded,
    /// The control plane registered this node at `incarnation` while this
    /// directory was in use.
    At(u64),
    /// A record that does not decode.
    Unreadable,
}

impl Recorded {
    /// Whether a control plane that has this node at `registered` has seen a
    /// registration this directory missed, so the directory is older than the
    /// node's last one. Only a control plane ahead counts: one behind was
    /// restored or lost the node, which says nothing about this directory.
    pub fn behind(self, registered: Option<u64>) -> bool {
        match (self, registered) {
            (_, None) | (Self::Unrecorded, _) => false,
            (Self::At(recorded), Some(registered)) => registered > recorded,
            (Self::Unreadable, Some(_)) => true,
        }
    }
}

/// The identity a run starts under, from [`begin`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Begun {
    pub id: StorageId,
    /// Where the id on disk came from, before any rotation.
    pub origin: Origin,
    pub last_run: LastRun,
    /// The node incarnation the directory last recorded.
    pub recorded: Recorded,
    /// Whether `id` is new because the last run may have lost records it
    /// acknowledged, or because the directory is older than the node's last
    /// registration.
    pub rotated: bool,
}

/// Whether a run under `fsync_mode` acknowledges records before they are
/// synced, so that a machine crash of it must rotate the storage id. True
/// under `Periodic` and `None`. A run under `OnCommit` is relaxed too once a
/// Raft copy in the directory has vouched for an unsynced record, which
/// [`begin`] reads from [`vouched_unsynced`] itself.
pub fn relaxed(fsync_mode: &crate::log::FsyncMode) -> bool {
    !matches!(fsync_mode, crate::log::FsyncMode::OnCommit)
}

/// Whether `dir` is under a directory whose run in this process [`begin`]
/// recorded as relaxed. A machine crash of such a run rotates the storage id
/// at the next start, so a Raft copy under it may count an entry before its
/// fsync: a copy that loses the entry no longer votes.
pub fn rotates_on_crash(dir: &Path) -> bool {
    RELAXED_RUNS.lock().iter().any(|root| dir.starts_with(root))
}

/// Start a run on the directory at `root`: read its storage id, give it a new
/// one when the last run may have lost records it acknowledged or the
/// directory is older than the node's last registration, then record that a
/// run under `relaxed` is under way in `boot`. Call before any store opens,
/// and announce only the id this returns. Any reason to rotate wins.
///
/// `registered` is the incarnation the control plane holds for this node, or
/// `None` when it was not asked or has never registered the node. Ahead of
/// what the directory recorded, the directory was restored or copied from
/// before that registration and may hold less than peers counted.
///
/// A relaxed crash keeps the id only when it was recorded in `boot` and `boot`
/// is known: the machine has not restarted since, so its page cache still
/// holds every write the crashed run made. An unknown boot on either side
/// rotates.
///
/// `repair_pending` is asked only when there is no record but an id was
/// loaded, which is the first start after an upgrade: then a torn tail or
/// another repair startup would make is the only sign of a crash. Every
/// rotation and the new record are synced, with the directory, before this
/// returns.
pub fn begin(
    root: &Path,
    relaxed: bool,
    registered: Option<u64>,
    boot: Option<BootId>,
    repair_pending: impl FnOnce() -> bool,
    fresh: impl FnMut() -> [u8; 16],
) -> Result<Begun> {
    begin_with(
        root,
        relaxed,
        registered,
        RootCopies::default(),
        boot,
        repair_pending,
        fresh,
    )
}

/// The copies of the data root's Raft root sequence kept outside it, which
/// [`begin_with`] compares the root with before a relaxed crash rotates it.
#[derive(Debug, Clone, Copy, Default)]
pub struct RootCopies<'a> {
    /// Where the run witness is kept ([`witness::default_dir`]).
    pub witness_dir: Option<&'a Path>,
    /// The control plane's copy: the storage id it holds a sequence for,
    /// and the highest sequence a heartbeat carried for it.
    pub control_plane: Option<(StorageId, u64)>,
}

/// [`begin`], with the copies of the root sequence outside the root. When a
/// relaxed crash rotates the id and the root's mark log is not behind any
/// copy for the old id, with at least one copy there, the mark log is set
/// aside rather than removed: a copy minted under the old id then rotates as
/// a power cut when its copy id and vote still meet its marks, so a re-form
/// can count its vote. Without a copy, or behind one, the root may have been
/// put back from a backup, and every copy rotates as a restore. See
/// `docs/per-shard-raft.md`, "A relaxed crash keeps the marks it can vouch
/// for".
pub fn begin_with(
    root: &Path,
    relaxed: bool,
    registered: Option<u64>,
    copies: RootCopies<'_>,
    boot: Option<BootId>,
    repair_pending: impl FnOnce() -> bool,
    mut fresh: impl FnMut() -> [u8; 16],
) -> Result<Begun> {
    // Hold `REWRITE` across the read, rotation decision, and write of
    // `run-state` so a detached `forget_boot` or `name_boot` from an earlier
    // run in this process cannot land between reading the last run's record
    // and writing the new one (#3672).
    let _rewrite = lock_rewrite();
    // A restore that stopped part way may have put older data back under
    // the id it had, with no evidence yet; a start would hand out its
    // offsets again.
    if crate::fs::try_exists(root.join(RESTORE_PENDING_FILE_NAME)).map_err(StorageError::Io)? {
        return Err(StorageError::Io(std::io::Error::other(format!(
            "a restore of the data directory {} did not finish ({RESTORE_PENDING_FILE_NAME} is \
             there); with the broker stopped, run `felix-broker rotate-storage-id --dir {}` and \
             start it again",
            root.display(),
            root.display(),
        ))));
    }
    // A deleted storage-id is a rotation too: start the Raft mark log over
    // before the new id exists, as `rotate_storage_id` does.
    if storage_identity::load(root)?.is_none() {
        rotation::forget_raft_marks(root)?;
    }
    let (loaded, origin) = storage_identity::load_or_create(root, &mut fresh)?;
    // After the id: a crash in between leaves an id with no record, which
    // only costs the mint its readmission credit.
    if origin != Origin::Loaded {
        record_mint(
            root,
            Mint {
                id: loaded,
                bound: None,
            },
        )?;
    }
    remove_retired(root)?;
    // A copy that vouched for unsynced records did so after the run's record
    // was written, so the marker speaks for the last run and for this one.
    // That run's record gets its boot right after the marker. A record still
    // without one is a crash in between, which rotates.
    let vouched = vouched_unsynced(root)?;
    let relaxed = relaxed || vouched;
    let last_run = match read(root, loaded)? {
        LastRun::Crashed {
            relaxed: false,
            boot,
        } if vouched => LastRun::Crashed {
            relaxed: true,
            boot,
        },
        last_run => last_run,
    };
    #[cfg(test)]
    tests::begin_read(root);
    let recorded = read_registration(root)?;
    let restored = origin == Origin::Loaded && recorded.behind(registered);
    // A new id already tells peers to start over. `||` order matters: the
    // filesystem is synced only when nothing else would rotate the id.
    let crashed = origin == Origin::Loaded
        && !restored
        && match last_run {
            LastRun::Clean | LastRun::Crashed { relaxed: false, .. } => false,
            LastRun::Crashed {
                relaxed: true,
                boot: crashed_in,
            } => crashed_in.is_none() || crashed_in != boot || !synced_after_crash(root),
            LastRun::Unrecorded => repair_pending(),
        };
    let rotate = restored || crashed;
    let id = if rotate {
        let next = fresh();
        let relaxed_crash = matches!(last_run, LastRun::Crashed { relaxed: true, .. });
        // Before the new id: a crash after the rotation but before the
        // evidence would keep every standalone shard held, with no operator
        // way out. Evidence naming an id never installed is void, and the
        // retry's record keeps its chain. A directory older than its
        // registration is a restore whatever its last run did.
        if relaxed_crash {
            record_relaxed_crash(root, loaded, StorageId::from_bytes(next), restored)?;
        }
        #[cfg(test)]
        tests::crash_point(1)?;
        // Checked now: the control plane's copy for the old id is replaced
        // at the next heartbeat, and the witness is cleared by a reboot.
        let keep_marks = relaxed_crash && !restored && marks_vouched(root, loaded, copies);
        // Before the new id: a crash in between must not leave a rotated
        // directory whose copies a later clean start still trusts.
        let id = if keep_marks {
            rotation::rotate_storage_id_keeping_marks(root, next)?
        } else {
            rotation::rotate_storage_id(root, next)?
        };
        #[cfg(test)]
        tests::crash_point(2)?;
        if restored {
            tracing::warn!(
                previous = %loaded,
                storage_id = %id,
                recorded = ?recorded,
                registered = ?registered,
                "this data directory is older than the node's last registration, as a restored \
                 snapshot or a copy is; gave it a new storage id, so peers copy it again"
            );
        } else {
            tracing::warn!(
                previous = %loaded,
                storage_id = %id,
                last_run = ?last_run,
                "the last run on this data directory did not stop cleanly and may have lost \
                 records it acknowledged; gave it a new storage id, so peers copy it again"
            );
        }
        id
    } else {
        if origin == Origin::Loaded && matches!(last_run, LastRun::Crashed { relaxed: true, .. }) {
            tracing::info!(
                storage_id = %loaded,
                "the last run on this data directory crashed in this boot of the machine, \
                 so the page cache kept what it wrote; keeping the storage id"
            );
        }
        loaded
    };
    // The boot matters only to a relaxed run, and only that record is one an
    // older build cannot read.
    let record = match (relaxed, boot) {
        (true, Some(boot)) => encode_boot(id, boot).to_vec(),
        (true, None) => encode(RUNNING, RELAXED, id).to_vec(),
        (false, _) => encode(RUNNING, 0, id).to_vec(),
    };
    // `REWRITE` is already held from the start of `begin_with`, keeping any
    // detached `name_boot` or `forget_boot` off the shared temporary file.
    durable_change(root, FILE_NAME, || {
        replace_file(root, FILE_NAME, &record, true)
    })?;
    {
        let mut began = BEGAN_IN.lock();
        began.retain(|(began, _)| began != root);
        began.push((root.to_path_buf(), boot));
        let mut runs = RELAXED_RUNS.lock();
        runs.retain(|run| run != root);
        if relaxed {
            runs.push(root.to_path_buf());
        }
    }
    Ok(Begun {
        id,
        origin,
        last_run,
        recorded,
        rotated: rotate,
    })
}

/// Whether the Raft mark log under `root`, with storage id `id`, is at or
/// above every copy of its root sequence kept outside the root for `id`,
/// with at least one such copy: the gate's test, made before the rotation
/// that would start the comparison over. A root sequence of 0 holds no
/// marks to keep.
#[cfg(feature = "raft")]
fn marks_vouched(root: &Path, id: StorageId, copies: RootCopies<'_>) -> bool {
    let Some(sequence) = crate::raft_copy::sequence_before(root, id).filter(|s| *s > 0) else {
        return false;
    };
    let witnessed = witness::recorded_sequence(root, copies.witness_dir)
        .filter(|(recorded, _)| *recorded == id)
        .map(|(_, sequence)| sequence);
    let control_plane = copies
        .control_plane
        .filter(|(held, _)| *held == id)
        .map(|(_, sequence)| sequence);
    (witnessed.is_some() || control_plane.is_some())
        && witnessed.is_none_or(|copy| sequence >= copy)
        && control_plane.is_none_or(|copy| sequence >= copy)
}

/// A build without the Raft engine keeps no mark log.
#[cfg(not(feature = "raft"))]
fn marks_vouched(_root: &Path, _id: StorageId, _copies: RootCopies<'_>) -> bool {
    false
}

/// Push everything the crashed run left in the page cache to the device,
/// before the kept id is announced or a clean stop could be recorded under
/// it. Without this a later clean stop would vouch for pages only the kernel
/// held, such as a retired segment whose seal never ran, and a power loss
/// after it would lose them under the same id. A failure, which includes a
/// writeback error the crashed run never saw, or a platform that cannot do
/// it (anything but Linux), means the id cannot be kept.
fn synced_after_crash(root: &Path) -> bool {
    #[cfg(test)]
    {
        // Unit tests judge the decision on every platform; the real call is
        // tested on its own.
        let _ = root;
        tests::SYNCS.with(|syncs| syncs.set(syncs.get() + 1));
        !tests::SYNC_FAILS.with(std::cell::Cell::get)
    }
    #[cfg(not(test))]
    match crate::io::sync_filesystems(root) {
        Ok(()) => true,
        Err(err) => {
            tracing::warn!(
                root = %root.display(),
                error = %err,
                "could not sync the data directory's filesystems after a process crash; \
                 taking a new storage id"
            );
            false
        }
    }
}

/// Record that the control plane registered this node at `incarnation`. Call
/// on every registration, before the incarnation is acted on.
///
/// A crash between a registration and this record makes the next start read
/// the directory as older than it is and rotate its id, which costs a copy
/// and loses nothing.
pub fn record_registration(root: &Path, incarnation: u64) -> Result<()> {
    write_atomically(
        root,
        REGISTRATION_FILE_NAME,
        &encode_registration(incarnation),
        true,
    )
}

/// The head-trim marker's name under the durable root. Not a directory, so
/// shard discovery passes over it.
pub const HEAD_TRIMMED_FILE_NAME: &str = "head-trimmed";

/// Record, durably, that a log under `root` is about to take a head trim.
/// Call before the first trim's record is written: a crash after the record
/// and before the marker would let the directory join an older fleet.
pub fn record_head_trimmed(root: &Path) -> Result<()> {
    write_atomically(root, HEAD_TRIMMED_FILE_NAME, b"head_trim\n", true)
}

/// Whether a log under `root` may hold a head trim. Only the file's presence
/// counts: it is renamed into place whole, and it is never removed.
pub fn head_trimmed(root: &Path) -> Result<bool> {
    crate::fs::try_exists(root.join(HEAD_TRIMMED_FILE_NAME)).map_err(StorageError::Io)
}

/// The name, under the durable root, of the marker a Raft copy leaves before
/// it vouches for a record it has not synced. Not a directory, so shard
/// discovery passes over it.
pub const VOUCHED_UNSYNCED_FILE_NAME: &str = "vouched-unsynced";

/// Record, durably, that a Raft copy under `root` is about to tell a leader
/// it has written a record it has not synced, or to count its own such
/// write toward an acknowledgement. Call before the first one leaves. Always
/// written and synced, even over a marker already there: one a crashed
/// process left may be in the page cache only.
///
/// Then the run's record, if it began strict, becomes a relaxed one naming
/// the boot [`begin`] was given, so a process crash from here on keeps the
/// id as it does for a run that began relaxed.
pub fn record_vouched_unsynced(root: &Path) -> Result<()> {
    write_atomically(root, VOUCHED_UNSYNCED_FILE_NAME, b"written\n", true)?;
    if let Err(err) = name_boot(root) {
        tracing::warn!(
            root = %root.display(),
            error = %err,
            "could not name the boot in the run record; a process crash of this run \
             takes a new storage id"
        );
    }
    Ok(())
}

/// Make the strict record of the run under way on `root` a relaxed one with
/// its boot. Only after the marker is synced: the strict record with the
/// marker rotates on any crash, and without it a machine crash would keep
/// the id. Not synced, as in [`forget_boot`]: a machine crash rotates under
/// either record.
fn name_boot(root: &Path) -> Result<()> {
    let began = BEGAN_IN
        .lock()
        .iter()
        .find(|(began, _)| began == root)
        .map(|(_, boot)| *boot);
    let Some(Some(boot)) = began else {
        return Ok(());
    };
    let _rewrite = lock_rewrite();
    let bytes = match crate::fs::read(path_in(root)) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(StorageError::Io(err)),
    };
    #[cfg(test)]
    tests::name_boot_read(root);
    // A record that already lost its boot is relaxed, and keeps none.
    match decode(&bytes) {
        Some(Record {
            state: RUNNING,
            flags: 0,
            id,
            boot: None,
        }) => write(root, &encode_boot(id, boot), false),
        _ => Ok(()),
    }
}

/// Whether a copy under `root` may have vouched for an unsynced record. The
/// marker is never removed: a copy that vouched once may have a leader still
/// counting it, and only a rotation ends that.
pub fn vouched_unsynced(root: &Path) -> Result<bool> {
    crate::fs::try_exists(root.join(VOUCHED_UNSYNCED_FILE_NAME)).map_err(StorageError::Io)
}

/// The record-headers marker's name under the durable root. Not a directory,
/// so shard discovery passes over it.
pub const RECORD_HEADERS_FILE_NAME: &str = "record-headers";

/// Record, durably, that a log under `root` is about to store a record with
/// a key or headers block. Call before the first such record is written: a
/// crash after the record and before the marker would let the directory join
/// an older fleet.
pub fn record_headers_stored(root: &Path) -> Result<()> {
    write_atomically(root, RECORD_HEADERS_FILE_NAME, b"record_headers\n", true)
}

/// Whether a log under `root` may hold a record with headers. Only the
/// file's presence counts: it is renamed into place whole, and never removed.
pub fn has_record_headers(root: &Path) -> Result<bool> {
    crate::fs::try_exists(root.join(RECORD_HEADERS_FILE_NAME)).map_err(StorageError::Io)
}

/// The encrypted-storage marker's name under the durable root. Not a
/// directory, so shard discovery passes over it.
pub const ENCRYPTED_STORAGE_FILE_NAME: &str = "encrypted-storage";

/// Record, durably, that a log under `root` is about to write a sealed
/// segment. Call before the first sealed frame is written: a crash after the
/// frame and before the marker would let the directory start under a build
/// that takes a sealed segment for a damaged one.
pub fn record_encrypted_storage(root: &Path) -> Result<()> {
    write_atomically(
        root,
        ENCRYPTED_STORAGE_FILE_NAME,
        b"encrypted_storage\n",
        true,
    )
}

/// Whether a log under `root` may hold a sealed segment. Only the file's
/// presence counts: it is renamed into place whole, and never removed, since
/// a sealed segment can outlive every key rotation.
pub fn has_encrypted_storage(root: &Path) -> Result<bool> {
    crate::fs::try_exists(root.join(ENCRYPTED_STORAGE_FILE_NAME)).map_err(StorageError::Io)
}

/// The replaced-storage marker's name under the durable root.
pub const REPLACED_FILE_NAME: &str = "replaced-storage";

/// Record, durably, that the control plane last registered this node under
/// another storage id, when its record of the node was at incarnation
/// `after` and the directory now runs under `storage_id`. Call before the
/// node registers `storage_id`, after which the registration no longer says
/// so. Never removed, since a copy with no replica set on this directory may
/// be one the node held under the old id, however many restarts later. A
/// later replacement overwrites the incarnation and id.
///
/// Removes the control-plane view first, durably: a view on disk predates the
/// replacement, and `after` alone cannot date it, since the control plane's
/// incarnations restart when a node is deleted or the control plane is
/// restored. So any view beside a marker was written after it.
pub fn record_replaced(root: &Path, storage_id: StorageId, after: u64) -> Result<()> {
    crate::controlplane_view::forget(root)?;
    let body = format!(
        "replaced\nstorage_id={}\nafter={after}\n",
        storage_id.to_hex()
    );
    write_atomically(root, REPLACED_FILE_NAME, body.as_bytes(), true)
}

/// Whether [`record_replaced`] ran on `root`.
pub fn replaced(root: &Path) -> Result<bool> {
    crate::fs::try_exists(root.join(REPLACED_FILE_NAME)).map_err(StorageError::Io)
}

/// The lost-copy marker's name under the durable root. Not a directory, so
/// shard discovery passes over it.
pub const LOST_COPY_FILE_NAME: &str = "lost-copy";

/// Record, durably, whether this directory replaced a copy the node lost:
/// one wiped, restored from a snapshot, or not the one the control plane
/// last registered. Unlike [`record_replaced`], never written for a storage
/// id a crash rotated on the same directory. Callers never write `false`
/// over `true`, and the file is never removed.
pub fn record_lost_copy(root: &Path, lost: bool) -> Result<()> {
    let body: &[u8] = if lost { b"lost\n" } else { b"kept\n" };
    write_atomically(root, LOST_COPY_FILE_NAME, body, true)
}

/// What [`record_lost_copy`] last wrote under `root`, or `None` if it never
/// ran there. A file that says anything else reads as a lost copy.
pub fn lost_copy(root: &Path) -> Result<Option<bool>> {
    match crate::fs::read(root.join(LOST_COPY_FILE_NAME)) {
        Ok(bytes) => Ok(Some(bytes != b"kept\n")),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(StorageError::Io(err)),
    }
}

/// The rotated-ids record's name under the durable root. Not a directory, so
/// shard discovery passes over it.
pub const ROTATED_IDS_FILE_NAME: &str = "rotated-ids";
const ROTATED_IDS_HEADER: &str = "rotated_ids\n";
/// How many ids [`record_rotated_id`] keeps, newest first. A set naming an
/// older one reads as naming a lost copy, which costs a readmission, no more.
const ROTATED_IDS_KEPT: usize = 16;

/// The name, under the durable root, of the record of the ids relaxed
/// crashes and restores rotated away. Not a directory, so shard discovery
/// passes over it.
pub const RELAXED_CRASH_FILE_NAME: &str = "relaxed-crash-id";
const RELAXED_CRASH_HEADER: &str = "relaxed_crash\n";
/// Marks an id in that record that a restore rotated away.
const RESTORE_TAG: &str = " restore";

/// The name, under the durable root, of the marker [`rotate_for_restore`]
/// holds while it runs.
pub const RESTORE_PENDING_FILE_NAME: &str = "restore-pending";

/// An id [`reform_evidence`] names: one a relaxed crash rotated away, or,
/// with `restore`, one a restore did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rotated {
    pub id: StorageId,
    pub restore: bool,
}

/// Give the data directory at `root` the storage id `fresh` because its
/// contents were put back from a copy, and record that as the evidence a
/// standalone broker re-forms on: its groups then start above every offset
/// they could have given out (`docs/per-shard-raft.md`, "A standalone broker
/// re-forms itself"). For the restore tools, with the broker stopped.
///
/// [`RESTORE_PENDING_FILE_NAME`] is written first and removed last, and
/// [`begin`] refuses to start while it is there: a crash part way could
/// otherwise leave restored data under the old id with no evidence. Running
/// this again finishes it and keeps the evidence of the first run.
pub fn rotate_for_restore(root: &Path, fresh: [u8; 16]) -> Result<StorageId> {
    let Some(from) = storage_identity::load(root)? else {
        // No id: no copy was minted under one, so there is nothing to chain.
        return rotation::rotate_storage_id(root, fresh);
    };
    let marker = format!("restore_pending\n{}\n", from.to_hex());
    write_atomically(root, RESTORE_PENDING_FILE_NAME, marker.as_bytes(), true)?;
    #[cfg(test)]
    tests::crash_point(3)?;
    record_relaxed_crash(root, from, StorageId::from_bytes(fresh), true)?;
    #[cfg(test)]
    tests::crash_point(4)?;
    let id = rotation::rotate_storage_id(root, fresh)?;
    #[cfg(test)]
    tests::crash_point(5)?;
    remove_record(root, RESTORE_PENDING_FILE_NAME)?;
    Ok(id)
}
/// The newest ids the record keeps whatever is on disk. An older one stays
/// only while a copy minted under it is ([`minted_ids`]).
const RELAXED_CRASHES_KEPT: usize = 8;

/// Write the record: the id `to` this crash or restore gave the directory,
/// then the ids it and the ones before it rotated away, newest first, each
/// marked when a restore rotated it. A chain that does not end at `from` was
/// broken by another kind of rotation, so it starts over.
///
/// The record is bounded by the copies on disk and not by a count of
/// crashes: dropping an id a copy still names would hold that shard for
/// good, since a standalone broker re-forms only a copy minted under an id
/// in the record.
fn record_relaxed_crash(root: &Path, from: StorageId, to: StorageId, restore: bool) -> Result<()> {
    let mut restore = restore;
    let mut sources = match read_relaxed_crash(root)? {
        Some((head, sources)) if head == from => sources,
        // A record for a rotation from `from` that a crash cut short. A
        // restore's mark stays with the retry.
        Some((_, mut sources)) if sources.first().is_some_and(|first| first.id == from) => {
            restore |= sources.remove(0).restore;
            sources
        }
        _ => Vec::new(),
    };
    sources.insert(0, Rotated { id: from, restore });
    if sources.len() > RELAXED_CRASHES_KEPT {
        match minted_ids(root) {
            Ok(minted) => {
                let mut at = 0;
                sources.retain(|rotated| {
                    at += 1;
                    at <= RELAXED_CRASHES_KEPT || minted.contains(&rotated.id)
                });
            }
            // Not knowing which ids are still named, keep them all: a long
            // record costs bytes, a short one can hold a shard.
            Err(err) => tracing::warn!(
                root = %root.display(),
                error = %err,
                "could not read every Raft copy's storage id; kept every id relaxed crashes \
                 rotated away"
            ),
        }
    }
    let mut body = format!("{RELAXED_CRASH_HEADER}{}\n", to.to_hex());
    for rotated in &sources {
        body.push_str(&rotated.id.to_hex());
        if rotated.restore {
            body.push_str(RESTORE_TAG);
        }
        body.push('\n');
    }
    write_atomically(root, RELAXED_CRASH_FILE_NAME, body.as_bytes(), true)
}

/// The storage id every Raft copy under `root` was minted under: the copies
/// in shard directories and the ones rotations kept or set aside. Symlinks
/// are not followed.
#[cfg(feature = "raft")]
fn minted_ids(root: &Path) -> std::io::Result<HashSet<StorageId>> {
    let mut minted = HashSet::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        if let Some(copy) = crate::raft_copy::copy_file::load(&dir)? {
            minted.insert(copy.minted);
        }
        for entry in crate::fs::read_dir(&dir)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                pending.push(entry.path());
            }
        }
    }
    Ok(minted)
}

/// A build without the Raft engine cannot read a copy file, so it drops no
/// id a Raft build's copy may wait on.
#[cfg(not(feature = "raft"))]
fn minted_ids(_root: &Path) -> std::io::Result<HashSet<StorageId>> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "built without the Raft engine",
    ))
}

fn read_relaxed_crash(root: &Path) -> Result<Option<(StorageId, Vec<Rotated>)>> {
    let bytes = match crate::fs::read(root.join(RELAXED_CRASH_FILE_NAME)) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(StorageError::Io(err)),
    };
    let decoded = std::str::from_utf8(&bytes)
        .ok()
        .and_then(|text| text.strip_prefix(RELAXED_CRASH_HEADER))
        .and_then(|text| {
            let mut lines = text.lines();
            let head = StorageId::from_hex(lines.next()?)?;
            let sources = lines
                .map(|line| {
                    let (hex, restore) = match line.strip_suffix(RESTORE_TAG) {
                        Some(hex) => (hex, true),
                        None => (line, false),
                    };
                    Some(Rotated {
                        id: StorageId::from_hex(hex)?,
                        restore,
                    })
                })
                .collect::<Option<Vec<_>>>()?;
            Some((head, sources))
        });
    Ok(decoded)
}

/// The storage ids relaxed crashes and [`rotate_for_restore`] rotated away,
/// newest first, when the directory's id is still the one the last of them
/// gave it; empty otherwise. A copy minted under one of them was rotated by
/// a relaxed crash, which lost at most what a relaxed fsync mode lets a
/// crash lose, or by a restore the operator chose. Any other rotation after
/// them changes the id, which voids the record, and a file that does not
/// decode is no evidence.
pub fn reform_evidence(root: &Path) -> Result<Vec<Rotated>> {
    let current = storage_identity::load(root)?;
    Ok(match read_relaxed_crash(root)? {
        Some((head, sources)) if Some(head) == current => sources,
        _ => Vec::new(),
    })
}

/// Record, durably, that this directory ran under `id` until a crash rotated
/// it away and kept every ballot, so a set naming `id` names this directory's
/// own copy. Call before the new id registers, and only for a rotation that
/// [`record_lost_copy`] did not mark lost.
pub fn record_rotated_id(root: &Path, id: StorageId) -> Result<()> {
    let mut ids = rotated_ids(root)?;
    ids.retain(|kept| *kept != id);
    ids.insert(0, id);
    ids.truncate(ROTATED_IDS_KEPT);
    let mut body = String::from(ROTATED_IDS_HEADER);
    for id in &ids {
        body.push_str(&id.to_hex());
        body.push('\n');
    }
    write_atomically(root, ROTATED_IDS_FILE_NAME, body.as_bytes(), true)
}

/// The ids [`record_rotated_id`] recorded under `root`, newest first. Empty
/// without the file, or for one that does not decode, which claims no id as
/// this directory's own.
pub fn rotated_ids(root: &Path) -> Result<Vec<StorageId>> {
    let bytes = match crate::fs::read(root.join(ROTATED_IDS_FILE_NAME)) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(StorageError::Io(err)),
    };
    Ok(decode_rotated_ids(&bytes).unwrap_or_default())
}

/// The rotation record's name under the durable root: the id the last
/// rotation gave the directory, the one it had before, and the registration
/// the directory held then.
pub const ROTATION_FILE_NAME: &str = "last-rotation";
const ROTATION_HEADER: &str = "last_rotation\n";

/// The registered-at record's name under the durable root: the node's
/// registration time beside the incarnation it was read with.
pub const REGISTERED_AT_FILE_NAME: &str = "registered-at";
const REGISTERED_AT_HEADER: &str = "registered_at\n";

/// One registration of the node, as the control plane names it. Deleting and
/// adding the node again starts `incarnation` over under a new
/// `registered_at_millis`, so only the pair names a registration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Binding {
    pub registered_at_millis: u64,
    pub incarnation: u64,
}

impl Binding {
    fn encode(self) -> String {
        format!(
            "registered_at={}\nincarnation={}\n",
            self.registered_at_millis, self.incarnation
        )
    }

    /// The two lines [`Self::encode`] writes, and nothing after them.
    fn decode<'a>(mut lines: impl Iterator<Item = &'a str>) -> Option<Self> {
        let registered_at_millis = lines.next()?.strip_prefix("registered_at=")?.parse().ok()?;
        let incarnation = lines.next()?.strip_prefix("incarnation=")?.parse().ok()?;
        lines.next().is_none().then_some(Self {
            registered_at_millis,
            incarnation,
        })
    }
}

/// The directory's last rotation: [`rotation::rotate_storage_id`] gave it
/// `to` in place of `from` while the directory's registration was `bound`.
/// `None` when the directory held no registration it could name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rotation {
    pub to: StorageId,
    pub from: StorageId,
    pub bound: Option<Binding>,
}

/// Record, durably, that the directory is about to rotate from `from` to
/// `to`. Written before the new id, so a crash in between leaves a record
/// naming an id the directory never took.
pub(crate) fn record_rotation(root: &Path, rotation: Rotation) -> Result<()> {
    let body = format!(
        "{ROTATION_HEADER}{}\n{}\n{}",
        rotation.to.to_hex(),
        rotation.from.to_hex(),
        rotation.bound.map(Binding::encode).unwrap_or_default()
    );
    write_atomically(root, ROTATION_FILE_NAME, body.as_bytes(), true)
}

/// What [`record_rotation`] recorded under `root`. `None` without the file
/// or for one that does not decode.
pub fn last_rotation(root: &Path) -> Result<Option<Rotation>> {
    let Some(body) = read_text(root, ROTATION_FILE_NAME)? else {
        return Ok(None);
    };
    Ok(body.strip_prefix(ROTATION_HEADER).and_then(|body| {
        let mut lines = body.lines();
        let to = StorageId::from_hex(lines.next()?)?;
        let from = StorageId::from_hex(lines.next()?)?;
        let mut rest = lines.peekable();
        let bound = match rest.peek() {
            None => None,
            Some(_) => Some(Binding::decode(rest)?),
        };
        Some(Rotation { to, from, bound })
    }))
}

/// Remove the rotation record under `root`, durably.
pub fn forget_rotation(root: &Path) -> Result<()> {
    remove_record(root, ROTATION_FILE_NAME)
}

/// The mint record's name under the durable root: an id [`begin`] wrote new
/// and the registration it was bound to.
pub const MINT_FILE_NAME: &str = "minted-id";
const MINT_HEADER: &str = "minted_id\n";

/// An id [`begin`] wrote new, for a wiped directory or in place of a corrupt
/// id file. `bound` is `None` until the run that wrote it records a dated
/// registration ([`record_dated_registration`]); a start that did not write
/// it removes an unbound one, so a mint is never bound by a later run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mint {
    pub id: StorageId,
    pub bound: Option<Binding>,
}

/// Held across a registration's rebinding and a rotation, so a rebinding that
/// read the mint record before a rotation removed it cannot write it back
/// under the old id a crash may keep.
static ID_RECORDS: Mutex<()> = Mutex::new(());

pub(crate) fn record_mint(root: &Path, mint: Mint) -> Result<()> {
    let body = format!(
        "{MINT_HEADER}{}\n{}",
        mint.id.to_hex(),
        mint.bound.map(Binding::encode).unwrap_or_default()
    );
    write_atomically(root, MINT_FILE_NAME, body.as_bytes(), true)
}

/// What [`begin`] or [`record_dated_registration`] recorded of the id's mint
/// under `root`. `None` without the file or for one that does not decode.
pub fn last_mint(root: &Path) -> Result<Option<Mint>> {
    let Some(body) = read_text(root, MINT_FILE_NAME)? else {
        return Ok(None);
    };
    Ok(body.strip_prefix(MINT_HEADER).and_then(|body| {
        let mut lines = body.lines();
        let id = StorageId::from_hex(lines.next()?)?;
        let mut rest = lines.peekable();
        let bound = match rest.peek() {
            None => None,
            Some(_) => Some(Binding::decode(rest)?),
        };
        Some(Mint { id, bound })
    }))
}

/// Remove the mint record under `root`, durably.
pub fn forget_mint(root: &Path) -> Result<()> {
    remove_record(root, MINT_FILE_NAME)
}

/// [`record_registration`] for a registration the control plane dated, which
/// a rotation can then be bound to ([`registration_binding`]).
///
/// The rotation and mint records move first: one bound to the registration
/// just before this one, under the id the directory has now, is bound to this
/// one. An unbound mint record is bound to this one too: only the run that
/// minted the id keeps it unbound that long. A crash before the registration
/// record leaves the directory reading as older than its registration, which
/// rotates it again.
pub fn record_dated_registration(root: &Path, registration: Binding) -> Result<()> {
    let _rotation = lock_id_records();
    let current = storage_identity::load(root)?;
    let follows = |bound: Binding| {
        bound.registered_at_millis == registration.registered_at_millis
            && bound.incarnation.checked_add(1) == Some(registration.incarnation)
    };
    if let Some(rotation) = last_rotation(root)?
        && current == Some(rotation.to)
        && rotation.bound.is_some_and(follows)
    {
        record_rotation(
            root,
            Rotation {
                bound: Some(registration),
                ..rotation
            },
        )?;
    }
    if let Some(mint) = last_mint(root)?
        && current == Some(mint.id)
        && mint.bound.is_none_or(follows)
    {
        record_mint(
            root,
            Mint {
                bound: Some(registration),
                ..mint
            },
        )?;
    }
    let body = format!("{REGISTERED_AT_HEADER}{}", registration.encode());
    write_atomically(root, REGISTERED_AT_FILE_NAME, body.as_bytes(), true)?;
    record_registration(root, registration.incarnation)
}

/// The registration the directory under `root` last recorded, if the control
/// plane dated it. `None` when the registration record names another
/// incarnation than the registered-at record: a build or a control plane
/// that does not date registrations registered since.
pub fn registration_binding(root: &Path) -> Result<Option<Binding>> {
    let Some(body) = read_text(root, REGISTERED_AT_FILE_NAME)? else {
        return Ok(None);
    };
    let dated = body
        .strip_prefix(REGISTERED_AT_HEADER)
        .and_then(|body| Binding::decode(body.lines()));
    let recorded = read_registration(root)?;
    Ok(dated.filter(|dated| matches!(recorded, Recorded::At(at) if at == dated.incarnation)))
}

/// The record `name` under `root` as text. `None` without the file or for
/// one that is not UTF-8.
fn read_text(root: &Path, name: &str) -> Result<Option<String>> {
    match crate::fs::read(root.join(name)) {
        Ok(bytes) => Ok(String::from_utf8(bytes).ok()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(StorageError::Io(err)),
    }
}

pub(crate) fn decode_rotated_ids(bytes: &[u8]) -> Option<Vec<StorageId>> {
    let body = std::str::from_utf8(bytes)
        .ok()?
        .strip_prefix(ROTATED_IDS_HEADER)?;
    body.lines().map(StorageId::from_hex).collect()
}

/// The replaced-storage marker's raw bytes under `root`, or `None` without one.
pub fn read_replaced_bytes(root: &Path) -> Result<Option<Vec<u8>>> {
    match crate::fs::read(root.join(REPLACED_FILE_NAME)) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(StorageError::Io(err)),
    }
}

/// What the replaced-storage marker under `root` says, or `None` without one.
pub fn read_replaced(root: &Path) -> Result<Option<ReplacedMark>> {
    let bytes = match crate::fs::read(root.join(REPLACED_FILE_NAME)) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(StorageError::Io(err)),
    };
    Ok(Some(decode_replaced(&bytes)))
}

/// The replaced-storage marker's contents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplacedMark {
    /// Written by an older build, or unreadable: when it was written is
    /// unknown.
    Unknown,
    /// Written for `storage_id` when the control plane's record of the node
    /// was at incarnation `after`. A registration under `storage_id` since
    /// then has a higher incarnation.
    Under { storage_id: String, after: u64 },
}

pub(crate) fn decode_replaced(bytes: &[u8]) -> ReplacedMark {
    let Ok(text) = std::str::from_utf8(bytes) else {
        return ReplacedMark::Unknown;
    };
    let mut lines = text.lines();
    if lines.next() != Some("replaced") {
        return ReplacedMark::Unknown;
    }
    let storage_id = lines
        .next()
        .and_then(|line| line.strip_prefix("storage_id="));
    let after = lines
        .next()
        .and_then(|line| line.strip_prefix("after="))
        .and_then(|after| after.parse().ok());
    match (storage_id, after) {
        (Some(storage_id), Some(after)) => ReplacedMark::Under {
            storage_id: storage_id.to_owned(),
            after,
        },
        _ => ReplacedMark::Unknown,
    }
}

/// The node incarnation recorded under `root`.
pub fn read_registration(root: &Path) -> Result<Recorded> {
    let path = root.join(REGISTRATION_FILE_NAME);
    let bytes = match crate::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Recorded::Unrecorded),
        Err(err) => return Err(StorageError::Io(err)),
    };
    Ok(match decode_registration(&bytes) {
        Some(incarnation) => Recorded::At(incarnation),
        None => {
            tracing::warn!(
                path = %path.display(),
                "the registration record does not decode; taking this directory as older \
                 than any registration"
            );
            Recorded::Unreadable
        }
    })
}

pub(crate) fn encode_registration(incarnation: u64) -> [u8; REGISTRATION_LEN] {
    let mut out = [0u8; REGISTRATION_LEN];
    out[0..4].copy_from_slice(&REGISTRATION_MAGIC.to_be_bytes());
    out[4..6].copy_from_slice(&REGISTRATION_VERSION.to_be_bytes());
    out[6..14].copy_from_slice(&incarnation.to_be_bytes());
    let crc = crate::segment::format::crc32(&[&out[..14]]);
    out[14..].copy_from_slice(&crc.to_be_bytes());
    out
}

/// The incarnation, or `None` for anything this build did not write.
pub(crate) fn decode_registration(bytes: &[u8]) -> Option<u64> {
    if bytes.len() != REGISTRATION_LEN {
        return None;
    }
    let magic = u32::from_be_bytes(bytes[0..4].try_into().ok()?);
    let version = u16::from_be_bytes(bytes[4..6].try_into().ok()?);
    let crc = u32::from_be_bytes(bytes[14..].try_into().ok()?);
    if magic != REGISTRATION_MAGIC
        || version != REGISTRATION_VERSION
        || crate::segment::format::crc32(&[&bytes[..14]]) != crc
    {
        return None;
    }
    Some(u64::from_be_bytes(bytes[6..14].try_into().ok()?))
}

/// Record that the run under `id` stopped with everything it acknowledged
/// synced. Only once nothing will write to the directory again.
pub fn mark_clean(root: &Path, id: StorageId) -> Result<()> {
    // Take `REWRITE` before `DURABLE_CHANGES` to match `begin_with`; a failed
    // sync inside `durable_change` defers `forget_watched` until `_rewrite`
    // drops.
    let _rewrite = lock_rewrite();
    durable_change(root, FILE_NAME, || {
        replace_file(root, FILE_NAME, &encode(STOPPED, 0, id), true)
    })
}

/// Record that the run under way on `root` may have lost records it
/// acknowledged without a machine crash: a failed fsync may have dropped the
/// pages it could not write, or a stop could not flush them. A crash after
/// this rotates the id whatever the boot. A relaxed run's record loses its
/// boot, and an `OnCommit` run's, which names none, becomes a relaxed run
/// without one: the page cache keeps the unsynced marker on the same boot,
/// and a poisoned `OnCommit` log may hold bytes the failed flush never wrote.
/// A clean stop is left as it is.
///
/// Not synced. Only a crash of the process has to find it, and the page cache
/// keeps it for that; a crash of the machine rotates anyway. Syncing could
/// also fail on the very device that just failed a sync.
///
/// If the new record cannot be written, the record there is cut to nothing
/// in place, which reads as a relaxed crash in an unknown boot and rotates
/// too. That needs no new file, and on ext4 or XFS no free block, so it
/// still works on a full disk.
pub fn forget_boot(root: &Path) -> Result<()> {
    let _rewrite = lock_rewrite();
    let bytes = match crate::fs::read(path_in(root)) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(StorageError::Io(err)),
    };
    match decode(&bytes) {
        Some(Record {
            state: RUNNING,
            id,
            boot: Some(_),
            ..
        })
        | Some(Record {
            state: RUNNING,
            id,
            flags: 0,
            boot: None,
        }) => write(root, &encode(RUNNING, RELAXED, id), false).or_else(|err| {
            if cut_record(root).is_err() {
                return Err(err);
            }
            tracing::warn!(
                root = %root.display(),
                error = %err,
                "could not rewrite the run state; cut it to nothing, so the next start \
                 takes a new storage id"
            );
            Ok(())
        }),
        _ => Ok(()),
    }
}

/// Empty the run record in place: [`forget_boot`]'s way out when writing a
/// new one fails.
fn cut_record(root: &Path) -> std::io::Result<()> {
    #[cfg(test)]
    if tests::CUT_FAILS.with(std::cell::Cell::get) {
        return Err(std::io::Error::other("injected cut failure"));
    }
    crate::fs::OpenOptions::new()
        .write(true)
        .open(path_in(root))?
        .set_len(0)
}

/// Call [`forget_boot`] for `root` as soon as any log in this process is
/// poisoned, or now if one already is. Watching a root twice is the same as
/// once.
pub fn watch_poison(root: &Path) {
    {
        let mut watched = WATCHED.lock();
        if !watched.iter().any(|watched| watched == root) {
            watched.push(root.to_path_buf());
        }
    }
    if poisoned_in_process(root) {
        forget_watched(root);
    }
}

/// [`forget_boot`] on every directory [`watch_poison`] was given, after a
/// failure on `poisoned`, a path under one of them or anywhere else in the
/// process.
pub(crate) fn forget_watched(poisoned: &Path) {
    #[cfg(feature = "sim")]
    let broker = crate::fs::root_of(poisoned);
    #[cfg(feature = "sim")]
    if let Some(tree) = broker.as_deref().and_then(crate::fs::tree_at) {
        tree.note_poisoned();
    }
    #[cfg(not(feature = "sim"))]
    let (poisoned, watched) = (
        crate::disk_log::durable_mark::canonical_dir(poisoned),
        watched_canonical(),
    );
    let roots = WATCHED.lock().clone();
    for root in &roots {
        // A simulation runs many brokers in one process, one per root.
        #[cfg(feature = "sim")]
        if crate::fs::root_of(root) != broker {
            continue;
        }
        // Outside a simulation, only the root the poisoned path is under.
        #[cfg(not(feature = "sim"))]
        if !poison_reaches(root, &poisoned, &watched) {
            continue;
        }
        if let Err(err) = forget_boot(root) {
            tracing::error!(
                root = %root.display(),
                error = %err,
                "could not record that a poisoned log may have lost acknowledged records; \
                 a process crash now would keep the storage id"
            );
        }
    }
}

/// The watched roots, canonicalized.
#[cfg(not(feature = "sim"))]
fn watched_canonical() -> Vec<std::path::PathBuf> {
    let watched = WATCHED.lock().clone();
    watched
        .iter()
        .map(|root| crate::disk_log::durable_mark::canonical_dir(root))
        .collect()
}

/// Whether a poison at `poisoned` (canonical) reaches `root`: it lies under
/// the root, or under no watched root at all, so it cannot be told apart.
/// A production broker is alone in its process and keeps its logs under its
/// root, so there this is always true. A test binary runs many brokers, and
/// one's poison must not read as another's crash.
#[cfg(not(feature = "sim"))]
fn poison_reaches(root: &Path, poisoned: &Path, watched: &[std::path::PathBuf]) -> bool {
    let root = crate::disk_log::durable_mark::canonical_dir(root);
    poisoned.starts_with(&root) || !watched.iter().any(|w| poisoned.starts_with(w))
}

/// Whether a log of the process `root`'s broker runs in was poisoned. Under a
/// simulation that is the broker of `root`'s simulated root, since it last
/// booted.
fn poisoned_in_process(root: &Path) -> bool {
    #[cfg(feature = "sim")]
    if let Some(broker) = crate::fs::root_of(root) {
        return crate::fs::tree_at(&broker).is_some_and(|tree| tree.poisoned());
    }
    #[cfg(not(feature = "sim"))]
    {
        let watched = watched_canonical();
        crate::disk_log::any_log_poisoned()
            && crate::disk_log::poisoned_paths()
                .iter()
                .any(|path| poison_reaches(root, path, &watched))
    }
    #[cfg(feature = "sim")]
    crate::disk_log::any_log_poisoned()
}

/// What the record under `root` says, judged against the id now there.
pub fn read(root: &Path, id: StorageId) -> Result<LastRun> {
    let path = path_in(root);
    let bytes = match crate::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(LastRun::Unrecorded),
        Err(err) => return Err(StorageError::Io(err)),
    };
    Ok(match decode(&bytes) {
        Some(Record {
            state: STOPPED,
            id: recorded,
            ..
        }) if recorded == id => LastRun::Clean,
        Some(Record {
            state: RUNNING,
            flags,
            id: recorded,
            boot,
        }) if recorded == id => LastRun::Crashed {
            relaxed: flags & RELAXED != 0,
            boot,
        },
        _ => {
            tracing::warn!(
                path = %path.display(),
                "the run state does not decode or names another storage id; \
                 taking the last run as a crash"
            );
            LastRun::Crashed {
                relaxed: true,
                boot: None,
            }
        }
    })
}

/// A decoded record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Record {
    pub(crate) state: u8,
    pub(crate) flags: u8,
    pub(crate) id: StorageId,
    pub(crate) boot: Option<BootId>,
}

pub(crate) fn encode(state: u8, flags: u8, id: StorageId) -> [u8; ENCODED_LEN] {
    let mut out = [0u8; ENCODED_LEN];
    header(&mut out, VERSION, state, flags, id);
    let crc = crate::segment::format::crc32(&[&out[..24]]);
    out[24..].copy_from_slice(&crc.to_be_bytes());
    out
}

/// A relaxed run under way in `boot`.
pub(crate) fn encode_boot(id: StorageId, boot: BootId) -> [u8; ENCODED_LEN_BOOT] {
    let mut out = [0u8; ENCODED_LEN_BOOT];
    header(&mut out, VERSION_BOOT, RUNNING, RELAXED, id);
    out[24..40].copy_from_slice(&boot.to_bytes());
    let crc = crate::segment::format::crc32(&[&out[..40]]);
    out[40..].copy_from_slice(&crc.to_be_bytes());
    out
}

fn header(out: &mut [u8], version: u16, state: u8, flags: u8, id: StorageId) {
    out[0..4].copy_from_slice(&MAGIC.to_be_bytes());
    out[4..6].copy_from_slice(&version.to_be_bytes());
    out[6] = state;
    out[7] = flags;
    out[8..24].copy_from_slice(&id.to_bytes());
}

/// The record, or `None` for anything this build did not write.
pub(crate) fn decode(bytes: &[u8]) -> Option<Record> {
    let (version, body_len) = match bytes.len() {
        ENCODED_LEN => (VERSION, 24),
        ENCODED_LEN_BOOT => (VERSION_BOOT, 40),
        _ => return None,
    };
    let magic = u32::from_be_bytes(bytes[0..4].try_into().ok()?);
    let crc = u32::from_be_bytes(bytes[body_len..].try_into().ok()?);
    let (state, flags) = (bytes[6], bytes[7]);
    if magic != MAGIC
        || u16::from_be_bytes(bytes[4..6].try_into().ok()?) != version
        || !matches!(state, RUNNING | STOPPED)
        || flags & !RELAXED != 0
        || crate::segment::format::crc32(&[&bytes[..body_len]]) != crc
    {
        return None;
    }
    // Only a relaxed run under way names its boot.
    if version == VERSION_BOOT && (state, flags) != (RUNNING, RELAXED) {
        return None;
    }
    let boot = if version == VERSION_BOOT {
        Some(BootId::from_bytes(bytes[24..40].try_into().ok()?))
    } else {
        None
    };
    Some(Record {
        state,
        flags,
        id: StorageId::from_bytes(bytes[8..24].try_into().ok()?),
        boot,
    })
}

fn write(root: &Path, record: &[u8], durable: bool) -> Result<()> {
    write_atomically(root, FILE_NAME, record, durable)
}

/// The root files the retired hybrid engine kept: `copy-trust`, which named
/// the copies a leader had vouched for, and `copy-trust-kept`, with their
/// temporaries. Nothing reads them; a start removes them unread.
const RETIRED_FILE_NAMES: &[&str] = &[
    "copy-trust",
    "copy-trust.tmp",
    "copy-trust-kept",
    "copy-trust-kept.tmp",
];

/// Remove the [`RETIRED_FILE_NAMES`] under `root`, synced with the
/// directory when one was there.
///
/// Not on a root that still holds hybrid shard data in any store: a rollback
/// to 0.7 would read a missing `copy-trust` as a fresh one and forget which
/// copies it doubted. The broker refuses such a root before it gets here; this
/// covers any caller that does not. The scan of every shard directory runs
/// only when a retired file is there to remove.
fn remove_retired(root: &Path) -> Result<()> {
    let mut any = false;
    for name in RETIRED_FILE_NAMES {
        any |= crate::fs::try_exists(root.join(name)).map_err(StorageError::Io)?;
    }
    if !any {
        return Ok(());
    }
    #[cfg(feature = "raft")]
    if crate::raft_copy::hybrid_data_under(root)?.is_some() {
        return Ok(());
    }
    let mut removed = false;
    for name in RETIRED_FILE_NAMES {
        match crate::fs::remove_file(root.join(name)) {
            Ok(()) => removed = true,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(StorageError::Io(err)),
        }
    }
    if removed {
        crate::io::sync_dir(root).map_err(StorageError::Io)?;
    }
    Ok(())
}

/// A crash leaves the old record or the new one, never a mix. With `durable`
/// the record and the rename are synced.
///
/// A failed sync stops every durable write under `root` for the rest of the
/// process, and is a [`StorageError::SyncFailed`]. After a failed directory
/// sync the kernel may have dropped the directory's dirty pages, and a later
/// sync could then succeed without making any rename durable. See
/// [`failed_records`].
pub(crate) fn write_atomically(root: &Path, name: &str, bytes: &[u8], durable: bool) -> Result<()> {
    if !durable {
        return replace_file(root, name, bytes, false);
    }
    // Ahead of the lock, so a delayed root holds up no other root's records.
    #[cfg(any(debug_assertions, test, feature = "fault-injection"))]
    crate::fault::hold_record(root);
    durable_change(root, name, || replace_file(root, name, bytes, true))
}

/// Run `change`, a durable change to `name` in `dir`, under the stop of
/// [`write_atomically`]: refused once a sync in `dir` has failed, and a
/// failed sync of its own stops `dir`.
///
/// Changes run one at a time. Two writers syncing one directory share its
/// writeback error, so without this a sync could report success after
/// another writer's failed sync dropped its entry but before that failure
/// was recorded.
pub(crate) fn durable_change<T>(
    dir: &Path,
    name: &str,
    change: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let (result, stopped) = {
        let _one_at_a_time = DURABLE_CHANGES.lock();
        if let Some(first) = stopped_by(dir) {
            return Err(refused(name, &first));
        }
        let result = change();
        let stopped = match &result {
            Err(err) if err.is_sync_failure() => stop_records(dir, name, err),
            _ => false,
        };
        (result, stopped)
    };
    if stopped && !StopDeferral::defer(dir) {
        // What this broker vouched for may now be lost like a poisoned log's
        // acknowledged records, so it is treated as one.
        crate::disk_log::note_lost_durability(dir);
        forget_watched(dir);
    }
    result
}

static DURABLE_CHANGES: Mutex<()> = Mutex::new(());

/// Remove the record `name` under `root` durably, under the same stop as
/// [`write_atomically`].
pub(crate) fn remove_record(root: &Path, name: &str) -> Result<()> {
    durable_change(root, name, || {
        match crate::fs::remove_file(root.join(name)) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
        sync_dir(root).map_err(StorageError::from)
    })
}

fn refused(name: &str, first: &FailedRecord) -> StorageError {
    StorageError::SyncFailed(format!(
        "{name} was not changed: a sync of {} in this directory failed earlier",
        first.record
    ))
}

/// [`write_atomically`] without the stop: for a log's own state files, which
/// the log's poison marker covers instead.
pub(crate) fn replace_file(root: &Path, name: &str, bytes: &[u8], durable: bool) -> Result<()> {
    use std::io::Write;

    let path = root.join(name);
    let temporary = path.with_extension("tmp");
    {
        let mut file = crate::fs::File::create(&temporary).map_err(StorageError::Io)?;
        file.write_all(bytes).map_err(StorageError::Io)?;
        if durable {
            crate::io::sync_all(&file)?;
        }
    }
    crate::fs::rename(&temporary, &path).map_err(StorageError::Io)?;
    if durable {
        sync_dir(root)?;
    }
    Ok(())
}

/// A node record whose sync failed, for a readiness probe to report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedRecord {
    /// The file's name under the durable root.
    pub record: String,
    pub reason: String,
}

/// Each directory a failed sync stopped, with its first failure. Never
/// cleared: only a restart after a reboot is known to read back just what
/// reached the disk.
static STOPPED_DIRS: Mutex<Vec<(PathBuf, FailedRecord)>> = Mutex::new(Vec::new());

/// The node records whose sync failed in this process, the first per
/// directory. Each stopped every later durable write in its directory.
pub fn failed_records() -> Vec<FailedRecord> {
    STOPPED_DIRS
        .lock()
        .iter()
        .map(|(_, record)| record.clone())
        .collect()
}

pub(crate) fn stopped_by(root: &Path) -> Option<FailedRecord> {
    STOPPED_DIRS
        .lock()
        .iter()
        .find(|(dir, _)| dir == root)
        .map(|(_, record)| record.clone())
}

/// Record the stop of `root`. Returns whether this was its first.
fn stop_records(root: &Path, name: &str, err: &StorageError) -> bool {
    let mut stopped = STOPPED_DIRS.lock();
    if stopped.iter().any(|(dir, _)| dir == root) {
        return false;
    }
    tracing::error!(
        root = %root.display(),
        record = name,
        error = %err,
        "a sync of a node record failed; no durable record is written in this directory \
         until the broker restarts, after a reboot"
    );
    stopped.push((
        root.to_path_buf(),
        FailedRecord {
            record: name.to_string(),
            reason: err.to_string(),
        },
    ));
    true
}

fn path_in(root: &Path) -> PathBuf {
    root.join(FILE_NAME)
}

#[cfg(test)]
mod tests;
