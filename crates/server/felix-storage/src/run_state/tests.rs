//! A machine crash under a relaxed fsync mode rotates the storage id; a
//! process crash in the same boot, a clean stop, a crash under `OnCommit` and
//! an upgrade without a sign of a crash keep it.
use super::*;

fn counter(start: u8) -> impl FnMut() -> [u8; 16] {
    let mut next = start;
    move || {
        next += 1;
        [next; 16]
    }
}

/// The ids of [`reform_evidence`].
fn relaxed_crash_sources(root: &Path) -> Result<Vec<StorageId>> {
    Ok(reform_evidence(root)?
        .into_iter()
        .map(|rotated| rotated.id)
        .collect())
}

const PERIODIC: bool = true;
const ON_COMMIT: bool = false;

thread_local! {
    /// Filesystem syncs `begin` asked for on this thread.
    pub(super) static SYNCS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    /// Make those syncs fail.
    pub(super) static SYNC_FAILS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Make `forget_boot`'s in-place cut fail.
    pub(super) static CUT_FAILS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The point in `begin`'s rotation where an injected crash stops it.
    static CRASH_AT: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}

/// Stop `begin` as a crash at `point` would.
pub(super) fn crash_point(point: u8) -> Result<()> {
    if CRASH_AT.with(std::cell::Cell::get) == point {
        return Err(StorageError::Io(std::io::Error::other("injected crash")));
    }
    Ok(())
}

fn syncs() -> u32 {
    SYNCS.with(std::cell::Cell::get)
}

const BOOT: Option<BootId> = Some(BootId::from_bytes([1; 16]));
const REBOOTED: Option<BootId> = Some(BootId::from_bytes([2; 16]));

fn no_repair() -> bool {
    false
}

fn begin_on(root: &Path, relaxed: bool, fresh: &mut impl FnMut() -> [u8; 16]) -> Begun {
    begin_in(root, relaxed, BOOT, fresh)
}

fn begin_in(
    root: &Path,
    relaxed: bool,
    boot: Option<BootId>,
    fresh: &mut impl FnMut() -> [u8; 16],
) -> Begun {
    begin(root, relaxed, None, boot, no_repair, fresh).expect("begin")
}

fn relaxed_crash(boot: Option<BootId>) -> LastRun {
    LastRun::Crashed {
        relaxed: true,
        boot,
    }
}

#[test]
fn a_new_directory_starts_unrecorded_and_running() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let begun = begin_on(dir.path(), PERIODIC, &mut fresh);
    assert_eq!(begun.origin, Origin::Created);
    assert_eq!(begun.last_run, LastRun::Unrecorded);
    assert!(!begun.rotated);
    assert_eq!(
        read(dir.path(), begun.id).expect("read"),
        relaxed_crash(BOOT),
        "a run under way reads as a crash until it stops cleanly"
    );
}

/// **A machine crash under `Periodic` or `None` gives the directory a new id
/// (#1284).** The unsynced tail may be gone, so peers must not keep counting
/// it.
#[test]
fn a_crash_in_another_boot_rotates_the_id() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    // No `mark_clean`: the machine went down.
    let second = begin_in(dir.path(), PERIODIC, REBOOTED, &mut fresh);
    assert_eq!(second.last_run, relaxed_crash(BOOT));
    assert!(second.rotated);
    assert_ne!(second.id, first.id);
    assert_eq!(
        storage_identity::load_or_create(dir.path(), &mut fresh).expect("load"),
        (second.id, Origin::Loaded),
        "the rotation is on disk"
    );
}

/// **A process crash keeps the id (#1367).** The machine is in the boot the
/// crashed run recorded, so its page cache kept every write that run made.
#[test]
fn a_crash_in_the_same_boot_keeps_the_id() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    let second = begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    assert_eq!(second.last_run, relaxed_crash(BOOT));
    assert!(!second.rotated);
    assert_eq!(second.id, first.id);
}

/// **A kept id is synced first.** The crashed run's dirty pages, a retired
/// segment it never sealed among them, are on the device before the id is
/// announced, so a later clean stop vouches only for what is there. Nothing
/// else syncs.
#[test]
fn keeping_the_id_after_a_crash_syncs_the_filesystem_first() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    let before = syncs();
    let kept = begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    assert_eq!(kept.id, first.id);
    assert_eq!(syncs(), before + 1, "the keep path syncs once");
    mark_clean(dir.path(), kept.id).expect("mark clean");
    begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    begin_in(dir.path(), PERIODIC, REBOOTED, &mut fresh);
    assert_eq!(syncs(), before + 1, "a clean stop or a rotation does not");
}

/// **A failed sync rotates.** It may be a writeback error the crashed run
/// never saw, so the page cache no longer vouches for it.
#[test]
fn a_failed_sync_after_a_crash_rotates_the_id() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    SYNC_FAILS.with(|fails| fails.set(true));
    let second = begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    SYNC_FAILS.with(|fails| fails.set(false));
    assert!(second.rotated);
    assert_ne!(second.id, first.id);
}

/// The real sync works on Linux, and anywhere else a crash cannot keep the
/// id: macOS's `sync` only queues the writes.
#[test]
fn the_filesystem_sync_runs_only_where_it_reaches_the_device() {
    let dir = tempfile::tempdir().expect("tempdir");
    let synced = crate::io::sync_filesystems(dir.path());
    assert_eq!(synced.is_ok(), cfg!(target_os = "linux"), "{synced:?}");
}

/// One device per filesystem: a tree on one mount syncs once, and a nested
/// directory or a symlink to one is found without walking it twice.
#[cfg(unix)]
#[test]
fn a_tree_on_one_filesystem_is_one_device() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir_all(dir.path().join("caches/shard-a")).expect("mkdir");
    std::fs::create_dir_all(dir.path().join("shard-b")).expect("mkdir");
    std::os::unix::fs::symlink(dir.path().join("shard-b"), dir.path().join("linked"))
        .expect("symlink");
    let devices = crate::io::devices_under(dir.path()).expect("walk");
    assert_eq!(devices.len(), 1);
    assert_eq!(devices.values().next(), Some(&dir.path().to_path_buf()));
}

/// An unreadable subdirectory, such as a root-owned `lost+found`, is
/// skipped rather than failing the sync.
#[cfg(unix)]
#[test]
fn an_unreadable_subdirectory_does_not_fail_the_walk() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().expect("tempdir");
    let locked = dir.path().join("lost+found");
    std::fs::create_dir(&locked).expect("mkdir");
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).expect("chmod");
    let walked = crate::io::devices_under(dir.path());
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).expect("chmod");
    assert_eq!(walked.expect("walk").len(), 1);
}

/// **An unknown boot on either side rotates.** Silence never vouches for a
/// crash: not a platform without a boot id, and not a record from a build
/// that wrote none.
#[test]
fn a_crash_with_an_unknown_boot_rotates_the_id() {
    for (recorded, now) in [(None, BOOT), (BOOT, None), (None, None)] {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut fresh = counter(0);
        let first = begin_in(dir.path(), PERIODIC, recorded, &mut fresh);
        let second = begin_in(dir.path(), PERIODIC, now, &mut fresh);
        assert_eq!(second.last_run, relaxed_crash(recorded));
        assert!(second.rotated, "recorded {recorded:?}, now {now:?}");
        assert_ne!(second.id, first.id);
    }
}

/// **A failed fsync rotates even in the same boot.** The kernel may have
/// dropped the pages it could not write, so the page cache no longer vouches
/// for the run.
#[test]
fn a_crash_after_the_boot_is_forgotten_rotates_the_id() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    forget_boot(dir.path()).expect("forget");
    let second = begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    assert_eq!(second.last_run, relaxed_crash(None));
    assert!(second.rotated);
    assert_ne!(second.id, first.id);
}

/// A failed flush whose poison marker was not written either relies on the
/// forgotten boot alone. When the new record cannot be written, as on a full
/// disk, the record is cut instead, and a process crash still rotates.
#[test]
fn a_boot_forgotten_without_a_new_record_still_rotates_the_id() {
    for relaxed in [PERIODIC, ON_COMMIT] {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut fresh = counter(0);
        let first = begin_in(dir.path(), relaxed, BOOT, &mut fresh);
        // The temporary file the rewrite needs cannot be created.
        let blocker = dir.path().join(FILE_NAME).with_extension("tmp");
        std::fs::create_dir(&blocker).expect("block");
        forget_boot(dir.path()).expect("forget");
        std::fs::remove_dir(&blocker).expect("unblock");
        let second = begin_in(dir.path(), relaxed, BOOT, &mut fresh);
        assert_eq!(second.last_run, relaxed_crash(None));
        assert!(second.rotated);
        assert_ne!(second.id, first.id);
    }
}

/// With the cut failing too, the failure is reported.
#[test]
fn a_boot_that_cannot_be_forgotten_is_an_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    std::fs::create_dir(dir.path().join(FILE_NAME).with_extension("tmp")).expect("block");
    CUT_FAILS.with(|fails| fails.set(true));
    let forgot = forget_boot(dir.path());
    CUT_FAILS.with(|fails| fails.set(false));
    forgot.expect_err("neither write landed");
}

/// A poisoned log forgets the boot of every directory being watched.
#[test]
fn a_watched_directory_forgets_its_boot_on_poison() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    watch_poison(dir.path());
    forget_watched(dir.path());
    assert_eq!(
        read(dir.path(), first.id).expect("read"),
        relaxed_crash(None)
    );
}

/// A test binary runs many brokers in one process. A poison reaches the root
/// it is under, and every root only when it is under none of them.
#[cfg(not(feature = "sim"))]
#[test]
fn a_poison_reaches_only_the_roots_it_is_under() {
    use std::path::PathBuf;
    let (one, two) = (PathBuf::from("/b/one"), PathBuf::from("/b/two"));
    let watched = [one.clone(), two.clone()];
    let shard = one.join("shards/s0");
    assert!(poison_reaches(&one, &shard, &watched));
    assert!(!poison_reaches(&two, &shard, &watched));
    let elsewhere = PathBuf::from("/b/elsewhere/s0");
    assert!(poison_reaches(&one, &elsewhere, &watched));
    assert!(poison_reaches(&two, &elsewhere, &watched));
}

/// A poison under a watched root forgets that root's boot.
#[cfg(not(feature = "sim"))]
#[test]
fn a_poison_under_a_root_forgets_its_boot() {
    let root = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let id = begin_in(root.path(), ON_COMMIT, BOOT, &mut fresh).id;
    watch_poison(root.path());
    let shard = root.path().join("shards/s0");
    crate::disk_log::note_lost_durability(&shard);
    forget_watched(&shard);
    assert_eq!(read(root.path(), id).expect("read"), relaxed_crash(None));
}

/// The brokers of a simulation share one process, so a poisoned log forgets
/// the boot of its own broker's root only. Another broker's strict run, then
/// or later, still keeps its id after a crash, until its own log is poisoned.
#[cfg(feature = "sim")]
#[test]
fn a_simulated_broker_forgets_only_its_own_boot_on_poison() {
    let base = std::env::temp_dir().join(format!("felix-run-state-poison-{}", std::process::id()));
    let (poisoned, other, later) = (base.join("b1"), base.join("b2"), base.join("b3"));
    let mut fresh = counter(0);
    let mut started = Vec::new();
    for root in [&poisoned, &other] {
        crate::sim_fs::register_root(root);
        started.push(begin_in(root, ON_COMMIT, BOOT, &mut fresh).id);
        watch_poison(root);
    }
    forget_watched(&poisoned.join("shards/s0"));
    crate::sim_fs::register_root(&later);
    let late = begin_in(&later, ON_COMMIT, BOOT, &mut fresh).id;
    watch_poison(&later);
    let strict = LastRun::Crashed {
        relaxed: false,
        boot: None,
    };
    let found = (
        read(&poisoned, started[0]).expect("read"),
        read(&other, started[1]).expect("read"),
        read(&later, late).expect("read"),
    );
    for root in [&poisoned, &other, &later] {
        crate::sim_fs::unregister_root(root);
    }
    assert_eq!(found, (relaxed_crash(None), strict, strict));
}

/// A poisoned `OnCommit` run names no boot, but its page cache is as
/// suspect as a relaxed run's, so forgetting rewrites it to rotate the id on
/// the next start. Forgetting twice changes nothing more.
#[test]
fn forgetting_the_boot_of_an_on_commit_run_rotates_the_id() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_in(dir.path(), ON_COMMIT, BOOT, &mut fresh);
    forget_boot(dir.path()).expect("forget");
    forget_boot(dir.path()).expect("forget again");
    assert_eq!(
        read(dir.path(), first.id).expect("read"),
        relaxed_crash(None)
    );
    let second = begin_in(dir.path(), ON_COMMIT, BOOT, &mut fresh);
    assert!(second.rotated);
    assert_ne!(second.id, first.id);
}

/// Forgetting the boot leaves a clean stop as it was: it does not depend on
/// the page cache.
#[test]
fn forgetting_the_boot_leaves_a_clean_stop_alone() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_in(dir.path(), ON_COMMIT, BOOT, &mut fresh);
    mark_clean(dir.path(), first.id).expect("mark clean");
    forget_boot(dir.path()).expect("forget");
    assert_eq!(read(dir.path(), first.id).expect("read"), LastRun::Clean);
}

/// **A downgrade after a clean stop keeps the id.** Only a relaxed run under
/// way names its boot; a clean stop and every other record keep the layout
/// older builds decode.
#[test]
fn only_a_relaxed_run_under_way_uses_the_newer_layout() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(FILE_NAME);
    let mut fresh = counter(0);
    let first = begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    assert_eq!(std::fs::read(&path).expect("read").len(), ENCODED_LEN_BOOT);
    mark_clean(dir.path(), first.id).expect("mark clean");
    assert_eq!(
        std::fs::read(&path).expect("read"),
        encode(STOPPED, 0, first.id),
        "a clean stop is the record older builds read"
    );
    for (relaxed, boot) in [(ON_COMMIT, BOOT), (PERIODIC, None)] {
        begin_in(dir.path(), relaxed, boot, &mut fresh);
        assert_eq!(std::fs::read(&path).expect("read").len(), ENCODED_LEN);
    }
}

#[test]
fn a_clean_stop_keeps_the_id_under_every_fsync_mode() {
    for relaxed in [PERIODIC, ON_COMMIT] {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut fresh = counter(0);
        let first = begin_on(dir.path(), relaxed, &mut fresh);
        mark_clean(dir.path(), first.id).expect("mark clean");
        let second = begin_on(dir.path(), relaxed, &mut fresh);
        assert_eq!(second.last_run, LastRun::Clean);
        assert!(!second.rotated);
        assert_eq!(second.id, first.id, "relaxed: {relaxed}");
    }
}

/// A Raft copy that told a leader it had written a record before syncing it
/// is counted for that record, so a machine crash rotates the id under
/// `OnCommit` too (#2423). The run it first vouched in names its boot once
/// the marker is synced, so a process crash of it keeps the id as a later
/// run's does. The marker outlives the rotation.
#[test]
fn a_crash_after_vouching_for_an_unsynced_record_rotates_under_on_commit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_on(dir.path(), ON_COMMIT, &mut fresh);
    assert!(!vouched_unsynced(dir.path()).expect("read"));
    let kept = begin_on(dir.path(), ON_COMMIT, &mut fresh);
    assert!(!kept.rotated, "nothing was vouched for");
    assert_eq!(kept.id, first.id);

    record_vouched_unsynced(dir.path()).expect("record");
    assert_eq!(
        read(dir.path(), first.id).expect("read"),
        relaxed_crash(BOOT),
        "the run that vouched is relaxed from then on, in its boot"
    );
    let synced = syncs();
    let same_boot = begin_on(dir.path(), ON_COMMIT, &mut fresh);
    assert!(!same_boot.rotated, "a process crash of the vouching run");
    assert_eq!(same_boot.id, first.id);
    assert_eq!(
        syncs(),
        synced + 1,
        "the page cache was pushed to the device"
    );

    let second = begin_in(dir.path(), ON_COMMIT, REBOOTED, &mut fresh);
    assert_eq!(second.last_run, relaxed_crash(BOOT));
    assert!(second.rotated);
    assert_ne!(second.id, first.id);
    assert!(vouched_unsynced(dir.path()).expect("read"));
    assert_eq!(
        read(dir.path(), second.id).expect("read"),
        relaxed_crash(REBOOTED),
        "a run on a directory that vouched is recorded as relaxed"
    );

    let elsewhere = begin_on(dir.path(), ON_COMMIT, &mut fresh);
    assert!(elsewhere.rotated, "a crash in another boot");
    mark_clean(dir.path(), elsewhere.id).expect("clean stop");
    let clean = begin_on(dir.path(), ON_COMMIT, &mut fresh);
    assert!(!clean.rotated, "a clean stop keeps the id");
}

/// The vouching run's record keeps the id only through a process crash that
/// nothing else made unsafe. A crash between the marker and the record, a
/// run whose boot is unknown, and a poisoned log on either side of the
/// marker all rotate.
#[test]
fn a_vouching_run_names_its_boot_only_while_that_is_safe() {
    let rotates = |vouch: &dyn Fn(&Path), boot: Option<BootId>| {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut fresh = counter(0);
        let first = begin_in(dir.path(), ON_COMMIT, boot, &mut fresh);
        vouch(dir.path());
        let next = begin_in(dir.path(), ON_COMMIT, boot, &mut fresh);
        assert_eq!(next.rotated, next.id != first.id);
        next.rotated
    };
    let record = |root: &Path| record_vouched_unsynced(root).expect("record");
    let forget = |root: &Path| forget_boot(root).expect("forget");
    assert!(!rotates(&record, BOOT));
    assert!(rotates(&record, None), "no boot to name");
    let marker_only = |root: &Path| {
        write_atomically(root, VOUCHED_UNSYNCED_FILE_NAME, b"written\n", true).expect("marker");
    };
    assert!(rotates(&marker_only, BOOT), "a crash before the record");
    assert!(
        rotates(
            &|root| {
                forget(root);
                record(root);
            },
            BOOT
        ),
        "a log was poisoned before the marker"
    );
    assert!(
        rotates(
            &|root| {
                record(root);
                forget(root);
            },
            BOOT
        ),
        "a log was poisoned after the marker"
    );
}

/// Under `OnCommit` nothing acknowledged was unsynced, so a crash loses
/// nothing peers counted.
#[test]
fn a_crash_under_on_commit_keeps_the_id() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_on(dir.path(), ON_COMMIT, &mut fresh);
    let second = begin_on(dir.path(), PERIODIC, &mut fresh);
    assert_eq!(
        second.last_run,
        LastRun::Crashed {
            relaxed: false,
            boot: None
        }
    );
    assert_eq!(second.id, first.id);
}

/// The record names the mode of the run that crashed, not the next one's.
#[test]
fn a_periodic_crash_rotates_even_when_the_next_run_is_on_commit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    let second = begin_in(dir.path(), ON_COMMIT, REBOOTED, &mut fresh);
    assert!(second.rotated);
    assert_ne!(second.id, first.id);
}

/// **A broker moved from `periodic` to `on_commit` after a crash rotates,
/// and its Raft logs fsync on commit again.** A copy of the relaxed run
/// counted entries before their fsync; the new id takes its votes away, and
/// the strict run no longer lets a log count before the fsync.
#[test]
fn a_relaxed_crash_restarted_on_commit_rotates_and_stops_written_commits() {
    let dir = tempfile::tempdir().expect("tempdir");
    let shard = dir.path().join("t/ns/orders/0");
    let mut fresh = counter(0);
    let first = begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    assert!(rotates_on_crash(&shard));
    let second = begin_in(dir.path(), ON_COMMIT, REBOOTED, &mut fresh);
    assert!(second.rotated);
    assert_ne!(second.id, first.id);
    assert!(
        !rotates_on_crash(&shard),
        "a strict run vouches for no written commit"
    );
}

/// Starting a run takes the clean record away, so a crash after it is seen.
#[test]
fn a_crash_after_a_clean_restart_is_still_seen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_on(dir.path(), PERIODIC, &mut fresh);
    mark_clean(dir.path(), first.id).expect("mark clean");
    let second = begin_on(dir.path(), PERIODIC, &mut fresh);
    assert_eq!(second.id, first.id);
    let third = begin_in(dir.path(), PERIODIC, REBOOTED, &mut fresh);
    assert!(third.rotated);
    assert_ne!(third.id, first.id);
}

/// The first start after an upgrade has an id and no record. It rotates only
/// when startup has something to repair, so a rolling upgrade does not make
/// every leader copy every follower again.
#[test]
fn an_upgrade_rotates_only_on_a_pending_repair() {
    for (pending, rotates) in [(false, false), (true, true)] {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut fresh = counter(0);
        let (old, _) = storage_identity::load_or_create(dir.path(), &mut fresh).expect("create");
        let begun = begin(dir.path(), PERIODIC, None, BOOT, || pending, &mut fresh).expect("begin");
        assert_eq!(begun.last_run, LastRun::Unrecorded);
        assert_eq!(begun.rotated, rotates, "pending: {pending}");
        assert_eq!(begun.id != old, rotates);
    }
}

/// A new id needs no second one, and the repair check is not worth its reads.
#[test]
fn a_created_id_is_never_rotated() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let begun = begin(
        dir.path(),
        PERIODIC,
        None,
        BOOT,
        || panic!("asked about repairs for a new directory"),
        &mut fresh,
    )
    .expect("begin");
    assert!(!begun.rotated);
}

#[test]
fn a_damaged_or_foreign_record_reads_as_a_relaxed_crash() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let begun = begin_on(dir.path(), ON_COMMIT, &mut fresh);
    mark_clean(dir.path(), begun.id).expect("mark clean");
    let path = dir.path().join(FILE_NAME);
    let good = std::fs::read(&path).expect("read");
    let mut flipped = good.clone();
    flipped[10] ^= 0xff;
    let mut unknown_state = good.clone();
    unknown_state[6] = 9;
    for damaged in [flipped, unknown_state, good[..20].to_vec(), Vec::new()] {
        std::fs::write(&path, &damaged).expect("damage");
        assert_eq!(
            read(dir.path(), begun.id).expect("read"),
            relaxed_crash(None)
        );
    }
    std::fs::write(&path, &good).expect("restore");
    assert_eq!(read(dir.path(), begun.id).expect("read"), LastRun::Clean);
    assert_eq!(
        read(dir.path(), StorageId::from_bytes([0xee; 16])).expect("read"),
        relaxed_crash(None),
        "a clean stop under another id says nothing about this one"
    );
}

#[test]
fn records_round_trip() {
    let id = StorageId::from_bytes([7; 16]);
    for (state, flags) in [(RUNNING, 0), (RUNNING, RELAXED), (STOPPED, 0)] {
        assert_eq!(
            decode(&encode(state, flags, id)),
            Some(Record {
                state,
                flags,
                id,
                boot: None
            })
        );
    }
    let boot = BootId::from_bytes([9; 16]);
    assert_eq!(
        decode(&encode_boot(id, boot)),
        Some(Record {
            state: RUNNING,
            flags: RELAXED,
            id,
            boot: Some(boot)
        })
    );
}

/// The newer layout names a boot only for a relaxed run under way, and its
/// checksum covers the boot.
#[test]
fn a_damaged_boot_record_does_not_decode() {
    let good = encode_boot(StorageId::from_bytes([7; 16]), BootId::from_bytes([9; 16]));
    let mut boot_flipped = good;
    boot_flipped[30] ^= 1;
    let mut stopped = good;
    stopped[6] = STOPPED;
    let crc = crate::segment::format::crc32(&[&stopped[..40]]);
    stopped[40..].copy_from_slice(&crc.to_be_bytes());
    let mut short_version = good;
    short_version[4..6].copy_from_slice(&VERSION.to_be_bytes());
    for damaged in [boot_flipped, stopped, short_version] {
        assert_eq!(decode(&damaged), None);
    }
}

#[test]
fn boot_ids_parse_from_the_kernels_text() {
    let parsed = BootId::parse("cf0068e9-9781-4491-a349-ad1a7355a83c\n").expect("parse");
    assert_eq!(
        Some(parsed),
        BootId::parse("CF0068E997814491A349AD1A7355A83C")
    );
    for bad in ["", "cf0068e9", "zz0068e9-9781-4491-a349-ad1a7355a83c"] {
        assert_eq!(BootId::parse(bad), None, "{bad:?}");
    }
}

/// Where the platform has one, the boot id reads and stays put.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn this_machine_has_a_boot_id() {
    let boot = this_boot().expect("a boot id");
    assert_eq!(this_boot(), Some(boot));
}

fn begin_registered(
    root: &Path,
    registered: Option<u64>,
    fresh: &mut impl FnMut() -> [u8; 16],
) -> Begun {
    begin(root, ON_COMMIT, registered, BOOT, no_repair, fresh).expect("begin")
}

/// **A directory older than the node's last registration gets a new id
/// (#1334).** A volume snapshot recorded the incarnation of the run it was
/// taken in; the node registered again after it, so the control plane is
/// ahead. Under `OnCommit` and after a clean stop alike.
#[test]
fn a_restored_directory_rotates_the_id() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_registered(dir.path(), None, &mut fresh);
    record_registration(dir.path(), 4).expect("record");
    mark_clean(dir.path(), first.id).expect("mark clean");
    // The live directory went on to record 5 and 6; this one is the snapshot.
    let restored = begin_registered(dir.path(), Some(6), &mut fresh);
    assert_eq!(restored.recorded, Recorded::At(4));
    assert_eq!(restored.last_run, LastRun::Clean);
    assert!(restored.rotated);
    assert_ne!(restored.id, first.id);
    assert_eq!(
        storage_identity::load_or_create(dir.path(), &mut fresh).expect("load"),
        (restored.id, Origin::Loaded),
        "the rotation is on disk"
    );
    assert_eq!(
        read(dir.path(), restored.id).expect("read"),
        LastRun::Crashed {
            relaxed: false,
            boot: None
        },
        "the run record names the new id"
    );
}

/// An ordinary restart finds the control plane where it left it.
#[test]
fn the_same_incarnation_keeps_the_id() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_registered(dir.path(), None, &mut fresh);
    record_registration(dir.path(), 3).expect("record");
    record_registration(dir.path(), 4).expect("a second registration in one run");
    // An `OnCommit` crash: nothing it acknowledged was unsynced.
    let second = begin_registered(dir.path(), Some(4), &mut fresh);
    assert_eq!(second.recorded, Recorded::At(4));
    assert!(!second.rotated);
    assert_eq!(second.id, first.id);
}

/// Without a record, or without an answer, there is no evidence. A control
/// plane behind the record was itself restored or forgot the node, which says
/// nothing about this directory.
#[test]
fn no_record_or_no_answer_or_a_control_plane_behind_keeps_the_id() {
    let cases = [(None, Some(9)), (Some(4), None), (Some(4), Some(2))];
    for (recorded, registered) in cases {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut fresh = counter(0);
        let first = begin_registered(dir.path(), None, &mut fresh);
        if let Some(incarnation) = recorded {
            record_registration(dir.path(), incarnation).expect("record");
        }
        mark_clean(dir.path(), first.id).expect("mark clean");
        let second = begin_registered(dir.path(), registered, &mut fresh);
        assert!(!second.rotated, "{recorded:?} vs {registered:?}");
        assert_eq!(second.id, first.id, "{recorded:?} vs {registered:?}");
    }
}

/// A wiped directory has a new id already and needs no second.
#[test]
fn a_created_id_is_not_rotated_for_a_registration() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let begun = begin_registered(dir.path(), Some(9), &mut fresh);
    assert_eq!(begun.origin, Origin::Created);
    assert!(!begun.rotated);
}

#[test]
fn a_damaged_registration_record_is_behind_any_registration() {
    let dir = tempfile::tempdir().expect("tempdir");
    record_registration(dir.path(), 4).expect("record");
    let path = dir.path().join(REGISTRATION_FILE_NAME);
    let good = std::fs::read(&path).expect("read");
    let mut flipped = good.clone();
    flipped[8] ^= 0xff;
    for damaged in [flipped, good[..10].to_vec(), Vec::new()] {
        std::fs::write(&path, &damaged).expect("damage");
        let recorded = read_registration(dir.path()).expect("read");
        assert_eq!(recorded, Recorded::Unreadable);
        assert!(recorded.behind(Some(0)));
        assert!(!recorded.behind(None));
    }
}

#[test]
fn registration_records_round_trip() {
    for incarnation in [0, 1, u64::MAX] {
        assert_eq!(
            decode_registration(&encode_registration(incarnation)),
            Some(incarnation)
        );
    }
}

/// **Any reason to rotate wins.** A process crash in the same boot keeps the
/// id, but not when the directory is also older than the node's last
/// registration; the filesystem is then not synced for nothing.
#[test]
fn a_restored_directory_rotates_even_after_a_same_boot_crash() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin(dir.path(), PERIODIC, None, BOOT, no_repair, &mut fresh).expect("begin");
    record_registration(dir.path(), 3).expect("record");
    let before = syncs();
    let second = begin(dir.path(), PERIODIC, Some(5), BOOT, no_repair, &mut fresh).expect("begin");
    assert!(second.rotated);
    assert_ne!(second.id, first.id);
    assert_eq!(syncs(), before, "a rotation needs no sync");
}

/// The record-headers marker survives being recorded twice and is all a later
/// start needs to read.
#[test]
fn the_record_headers_marker_is_kept_once_recorded() {
    let dir = tempfile::tempdir().expect("tempdir");
    assert!(!has_record_headers(dir.path()).expect("read"));
    record_headers_stored(dir.path()).expect("record");
    record_headers_stored(dir.path()).expect("record again");
    assert!(has_record_headers(dir.path()).expect("read"));
    assert!(!head_trimmed(dir.path()).expect("read"));
    assert!(!dir.path().join("record-headers.tmp").exists());
}

/// The encrypted-storage marker survives being recorded twice, and no other
/// marker reads it.
#[test]
fn the_encrypted_storage_marker_is_kept_once_recorded() {
    let dir = tempfile::tempdir().expect("tempdir");
    assert!(!has_encrypted_storage(dir.path()).expect("read"));
    record_encrypted_storage(dir.path()).expect("record");
    record_encrypted_storage(dir.path()).expect("record again");
    assert!(has_encrypted_storage(dir.path()).expect("read"));
    assert!(!has_record_headers(dir.path()).expect("read"));
    assert!(!head_trimmed(dir.path()).expect("read"));
    assert!(!dir.path().join("encrypted-storage.tmp").exists());
}

/// The head-trim marker survives being recorded twice and is all a later
/// start needs to read.
#[test]
fn the_head_trim_marker_is_kept_once_recorded() {
    let dir = tempfile::tempdir().expect("tempdir");
    assert!(!head_trimmed(dir.path()).expect("read"));
    record_head_trimmed(dir.path()).expect("record");
    record_head_trimmed(dir.path()).expect("record again");
    assert!(head_trimmed(dir.path()).expect("read"));
    assert!(!dir.path().join("head-trimmed.tmp").exists());
}

#[test]
fn the_replaced_marker_names_the_id_and_incarnation_it_was_written_for() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(read_replaced(dir.path()).unwrap(), None);
    record_replaced(dir.path(), StorageId::from_bytes([7; 16]), 41).unwrap();
    assert!(replaced(dir.path()).unwrap());
    assert_eq!(
        read_replaced(dir.path()).unwrap(),
        Some(ReplacedMark::Under {
            storage_id: "07".repeat(16),
            after: 41,
        })
    );
    // What an older build wrote says nothing about when.
    std::fs::write(dir.path().join(REPLACED_FILE_NAME), b"replaced\n").unwrap();
    assert_eq!(
        read_replaced(dir.path()).unwrap(),
        Some(ReplacedMark::Unknown)
    );
}

/// A view written before the replacement goes with it, whatever its
/// incarnation: one above `after` may come from before a node delete reset
/// the control plane's count.
#[test]
fn recording_a_replacement_removes_the_view_written_before_it() {
    let dir = tempfile::tempdir().unwrap();
    crate::controlplane_view::record(dir.path(), b"{\"incarnation\":9}").unwrap();
    record_replaced(dir.path(), StorageId::from_bytes([7; 16]), 1).unwrap();
    assert_eq!(crate::controlplane_view::read(dir.path()), None);
}

#[test]
fn rotated_ids_are_kept_newest_first_and_bounded() {
    let dir = tempfile::tempdir().expect("tempdir");
    assert!(rotated_ids(dir.path()).expect("read").is_empty());
    let id = |n: u8| StorageId::from_bytes([n; 16]);
    for n in 0..20 {
        record_rotated_id(dir.path(), id(n)).expect("record");
    }
    record_rotated_id(dir.path(), id(15)).expect("record again");
    let ids = rotated_ids(dir.path()).expect("read");
    assert_eq!(ids.len(), ROTATED_IDS_KEPT);
    assert_eq!(ids[0], id(15));
    assert_eq!(ids[1], id(19));
    assert!(!ids.contains(&id(3)), "the oldest are dropped");
}

#[test]
fn an_unreadable_rotated_ids_record_claims_no_id() {
    let dir = tempfile::tempdir().expect("tempdir");
    for body in [
        &b"rotated_ids\nnot-an-id\n"[..],
        b"something else\n",
        b"\xff",
    ] {
        std::fs::write(dir.path().join(ROTATED_IDS_FILE_NAME), body).expect("write");
        assert!(
            rotated_ids(dir.path()).expect("read").is_empty(),
            "{body:?}"
        );
    }
}

/// **A deleted `storage-id` starts the Raft mark log over.** Kept, the marks'
/// sequence would have no copy outside the root under the new id, and the
/// Raft restore gate would hold the root after the next reboot. A start that
/// keeps its id keeps the marks.
#[test]
fn a_deleted_storage_id_starts_the_raft_marks_over() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let marks = dir.path().join(rotation::RAFT_MARKS);
    begin_on(dir.path(), ON_COMMIT, &mut fresh);
    std::fs::write(&marks, b"marks").expect("marks");
    mark_clean(
        dir.path(),
        storage_identity::load(dir.path())
            .expect("id")
            .expect("an id"),
    )
    .expect("clean");
    begin_on(dir.path(), ON_COMMIT, &mut fresh);
    assert!(marks.exists(), "a start that kept its id dropped the marks");

    std::fs::remove_file(dir.path().join(storage_identity::FILE_NAME)).expect("delete id");
    let begun = begin_on(dir.path(), ON_COMMIT, &mut fresh);
    assert_eq!(begun.origin, Origin::Created);
    assert!(!marks.exists());
}

/// Lets a test hold [`name_boot`] between its read and its rewrite.
static NAME_BOOT_PAUSE: Mutex<Option<(PathBuf, std::sync::mpsc::SyncSender<()>)>> =
    Mutex::new(None);

pub(super) fn name_boot_read(root: &Path) {
    let paused = NAME_BOOT_PAUSE.lock().take_if(|(dir, _)| dir == root);
    if let Some((_, read)) = paused {
        read.send(()).expect("test waits");
        // Long enough for an unlocked `mark_clean` to land in between.
        std::thread::sleep(std::time::Duration::from_millis(300));
    }
}

/// A clean stop while a detached vouch names the boot stays a clean stop.
#[test]
fn a_clean_stop_is_not_undone_by_a_late_boot() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let mut fresh = counter(0);
    let first = begin_on(&root, ON_COMMIT, &mut fresh);
    let (paused, reached) = std::sync::mpsc::sync_channel(1);
    *NAME_BOOT_PAUSE.lock() = Some((root.clone(), paused));
    let vouch = {
        let root = root.clone();
        std::thread::spawn(move || record_vouched_unsynced(&root).expect("record"))
    };
    reached.recv().expect("name_boot read the record");
    mark_clean(&root, first.id).expect("mark clean");
    vouch.join().expect("vouch");
    assert_eq!(read(&root, first.id).expect("read"), LastRun::Clean);
    let next = begin_on(&root, ON_COMMIT, &mut fresh);
    assert!(!next.rotated);
    assert_eq!(next.id, first.id);
}

fn dated(registered_at_millis: u64, incarnation: u64) -> Binding {
    Binding {
        registered_at_millis,
        incarnation,
    }
}

fn rotate(root: &Path, fresh: u8) -> StorageId {
    rotation::rotate_storage_id(root, [fresh; 16]).expect("rotate")
}

/// **A rotation is bound to the registration the directory held then, and a
/// directory with none it can name records it unbound.** The pair is read
/// only while the registration record names the same incarnation: a build
/// that does not date registrations moves that record alone.
#[test]
fn a_rotation_is_bound_to_the_directorys_registration() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    let first = storage_identity::load_or_create(root, || [1; 16])
        .expect("id")
        .0;

    let second = rotate(root, 2);
    let unbound = Rotation {
        to: second,
        from: first,
        bound: None,
    };
    assert_eq!(last_rotation(root).expect("read"), Some(unbound));

    record_dated_registration(root, dated(70, 4)).expect("register");
    let third = rotate(root, 3);
    let bound = Rotation {
        to: third,
        from: second,
        bound: Some(dated(70, 4)),
    };
    assert_eq!(last_rotation(root).expect("read"), Some(bound));

    record_registration(root, 5).expect("an undated registration");
    assert_eq!(registration_binding(root).expect("read"), None);
    rotate(root, 4);
    assert_eq!(
        last_rotation(root).expect("read").expect("record").bound,
        None
    );
}

/// **Only the registration right after the bound one moves the binding.**
/// One further on means some registration was not recorded here, as one
/// from an older release is; another registration time is another node
/// record; a record under another id is not this directory's rotation.
#[test]
fn only_the_next_registration_rebinds_a_rotation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    storage_identity::load_or_create(root, || [1; 16]).expect("id");
    record_dated_registration(root, dated(70, 4)).expect("register");
    rotate(root, 2);
    let bound = || last_rotation(root).expect("read").expect("record").bound;

    record_dated_registration(root, dated(70, 5)).expect("the next one");
    assert_eq!(bound(), Some(dated(70, 5)));
    record_dated_registration(root, dated(70, 7)).expect("skips one");
    assert_eq!(bound(), Some(dated(70, 5)));
    record_dated_registration(root, dated(71, 6)).expect("another node record");
    assert_eq!(bound(), Some(dated(70, 5)));

    // The id moved without a record, as a crash between the two leaves it.
    storage_identity::replace(root, [9; 16]).expect("replace");
    record_dated_registration(root, dated(70, 6)).expect("under another id");
    assert_eq!(bound(), Some(dated(70, 5)));
}

/// **A rotation record that does not decode reads as none**, whichever part
/// is damaged, so nothing is credited from it.
#[test]
fn an_undecodable_rotation_record_reads_as_none() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    let (to, from) = (
        StorageId::from_bytes([2; 16]),
        StorageId::from_bytes([1; 16]),
    );
    let ids = format!("last_rotation\n{}\n{}\n", to.to_hex(), from.to_hex());
    let read = |body: &str| {
        std::fs::write(root.join(ROTATION_FILE_NAME), body).expect("write");
        last_rotation(root).expect("read")
    };

    let whole = format!("{ids}registered_at=70\nincarnation=4\n");
    let bound = Some(dated(70, 4));
    assert_eq!(read(&whole), Some(Rotation { to, from, bound }));
    assert_eq!(read(&ids).expect("from before bindings").bound, None);
    for damaged in [
        String::new(),
        "last_rotation\n".to_owned(),
        format!("last_rotation\n{}\n", to.to_hex()),
        format!("{ids}registered_at=70\n"),
        format!("{ids}registered_at=70\nincarnation=x\n"),
        format!("{whole}more\n"),
        whole.replacen("last_rotation", "rotation", 1),
    ] {
        assert_eq!(read(&damaged), None, "{damaged:?}");
    }
    std::fs::write(root.join(ROTATION_FILE_NAME), [0xff, 0xfe]).expect("write");
    assert_eq!(last_rotation(root).expect("read"), None);
}

/// **A start that writes the id new records the mint unbound, and the
/// registrations after it bind it** (#2552): the first dated one binds it,
/// and from then on only the next one rebinds it, as for a rotation. A start
/// that loads the id writes no record, and a rotation removes it.
#[test]
fn a_new_id_records_a_mint_that_its_registrations_bind() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    let begun = begin(root, ON_COMMIT, None, None, || false, counter(0)).expect("begin");
    assert_eq!(begun.origin, Origin::Created);
    let mint = || last_mint(root).expect("read");
    assert_eq!(
        mint(),
        Some(Mint {
            id: begun.id,
            bound: None
        })
    );

    record_registration(root, 3).expect("an undated registration");
    assert_eq!(mint().expect("record").bound, None);
    record_dated_registration(root, dated(70, 4)).expect("register");
    assert_eq!(mint().expect("record").bound, Some(dated(70, 4)));
    record_dated_registration(root, dated(70, 6)).expect("skips one");
    assert_eq!(mint().expect("record").bound, Some(dated(70, 4)));
    record_dated_registration(root, dated(70, 5)).expect("the next one");
    assert_eq!(mint().expect("record").bound, Some(dated(70, 5)));

    mark_clean(root, begun.id).expect("stop");
    let loaded = begin(root, ON_COMMIT, Some(5), None, || false, counter(20)).expect("loaded");
    assert_eq!(loaded.id, begun.id);
    assert_eq!(
        mint().expect("record").bound,
        Some(dated(70, 5)),
        "a loaded id writes none"
    );

    // A rotation ends the mint's credit, and the record goes before the new id.
    rotate(root, 9);
    assert_eq!(mint(), None);
}

/// **A corrupt id file replaced is a mint too**, and its record replaces
/// one an earlier mint left.
#[test]
fn a_replaced_corrupt_id_records_a_mint() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    let first = begin(root, ON_COMMIT, None, None, || false, counter(0)).expect("begin");
    record_dated_registration(root, dated(70, 1)).expect("register");
    std::fs::write(root.join(storage_identity::FILE_NAME), b"garbage").expect("damage");
    let second = begin(root, ON_COMMIT, Some(1), None, || false, counter(10)).expect("begin");
    assert_eq!(second.origin, Origin::ReplacedCorrupt);
    assert_ne!(second.id, first.id);
    assert_eq!(
        last_mint(root).expect("read"),
        Some(Mint {
            id: second.id,
            bound: None
        })
    );
}

/// **A mint record that does not decode reads as none.**
#[test]
fn an_undecodable_mint_record_reads_as_none() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    let id = StorageId::from_bytes([3; 16]);
    let read = |body: &str| {
        std::fs::write(root.join(MINT_FILE_NAME), body).expect("write");
        last_mint(root).expect("read")
    };
    let whole = format!(
        "minted_id\n{}\nregistered_at=70\nincarnation=4\n",
        id.to_hex()
    );
    assert_eq!(
        read(&whole),
        Some(Mint {
            id,
            bound: Some(dated(70, 4))
        })
    );
    for damaged in [
        "minted_id\n".to_owned(),
        format!("minted_id\n{}\nregistered_at=70\n", id.to_hex()),
        format!("{whole}more\n"),
        whole.replacen("minted_id", "minted", 1),
    ] {
        assert_eq!(read(&damaged), None, "{damaged:?}");
    }
}

/// A relaxed machine crash leaves the evidence a standalone broker re-forms
/// on: the id it rotated away.
#[test]
fn a_relaxed_crash_records_the_id_it_rotated_away() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_on(dir.path(), PERIODIC, &mut fresh);
    assert!(relaxed_crash_sources(dir.path()).expect("read").is_empty());
    let second = begin_in(dir.path(), PERIODIC, REBOOTED, &mut fresh);
    assert!(second.rotated);
    assert_eq!(
        relaxed_crash_sources(dir.path()).expect("read"),
        vec![first.id]
    );
}

/// Crashes in a row chain, so a shard not opened in between still counts.
#[test]
fn crashes_in_a_row_chain_their_ids() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_on(dir.path(), PERIODIC, &mut fresh);
    let second = begin_in(dir.path(), PERIODIC, REBOOTED, &mut fresh);
    let third = begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    assert!(third.rotated);
    assert_eq!(
        relaxed_crash_sources(dir.path()).expect("read"),
        vec![second.id, first.id]
    );
}

/// A Raft copy in `dir` minted under `minted`.
#[cfg(feature = "raft")]
fn copy_minted_under(dir: &Path, minted: StorageId) {
    crate::fs::create_dir_all(dir).expect("shard dir");
    let copy = crate::raft_copy::copy_file::CopyFile { copy: 1, minted };
    crate::raft_copy::copy_file::store(dir, &copy).expect("copy file");
}

/// However many crashes follow, the record keeps an id a copy on disk was
/// minted under, in a shard directory or kept beside one. An id no copy
/// names goes once it is older than the newest few, so the record is bounded
/// by the copies on disk (#3119).
#[test]
#[cfg(feature = "raft")]
fn a_long_crash_loop_keeps_the_ids_copies_were_minted_under() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_on(dir.path(), PERIODIC, &mut fresh);
    copy_minted_under(&dir.path().join("shards").join("0"), first.id);
    let second = begin_in(dir.path(), PERIODIC, REBOOTED, &mut fresh);
    let third = begin_in(dir.path(), PERIODIC, BOOT, &mut fresh);
    copy_minted_under(&dir.path().join(".kept").join("1.7"), third.id);
    let mut ids = vec![first.id, second.id, third.id];
    for n in 0..3 * RELAXED_CRASHES_KEPT {
        let boot = if n % 2 == 0 { REBOOTED } else { BOOT };
        ids.push(begin_in(dir.path(), PERIODIC, boot, &mut fresh).id);
    }
    let sources = relaxed_crash_sources(dir.path()).expect("read");
    assert!(sources.contains(&first.id), "{sources:?}");
    assert!(sources.contains(&third.id), "{sources:?}");
    assert!(!sources.contains(&second.id), "{sources:?}");
    // The newest ids rotated away, newest first, then the two still named.
    let newest: Vec<_> = ids
        .iter()
        .rev()
        .skip(1)
        .take(RELAXED_CRASHES_KEPT)
        .collect();
    assert_eq!(
        sources
            .iter()
            .take(RELAXED_CRASHES_KEPT)
            .collect::<Vec<_>>(),
        newest
    );
    assert_eq!(sources.len(), RELAXED_CRASHES_KEPT + 2);
}

/// A copy file that cannot be read keeps the whole record: which ids are
/// still named is unknown, and dropping one could hold a shard.
#[test]
#[cfg(feature = "raft")]
fn an_unreadable_copy_keeps_every_id() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    begin_on(dir.path(), PERIODIC, &mut fresh);
    let shard = dir.path().join("shards").join("0");
    crate::fs::create_dir_all(&shard).expect("shard dir");
    std::fs::write(
        shard.join(crate::raft_copy::copy_file::FILE_NAME),
        b"damaged",
    )
    .expect("write");
    let crashes = 2 * RELAXED_CRASHES_KEPT;
    for n in 0..crashes {
        let boot = if n % 2 == 0 { REBOOTED } else { BOOT };
        begin_in(dir.path(), PERIODIC, boot, &mut fresh);
    }
    assert_eq!(
        relaxed_crash_sources(dir.path()).expect("read").len(),
        crashes
    );
}

/// A clean stop and an `OnCommit` crash keep the id, so neither leaves
/// evidence.
#[test]
fn a_clean_stop_and_an_on_commit_crash_leave_no_evidence() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_on(dir.path(), ON_COMMIT, &mut fresh);
    let second = begin_in(dir.path(), ON_COMMIT, REBOOTED, &mut fresh);
    assert!(!second.rotated);
    assert!(relaxed_crash_sources(dir.path()).expect("read").is_empty());
    mark_clean(dir.path(), first.id).expect("mark clean");
    begin_on(dir.path(), PERIODIC, &mut fresh);
    assert!(relaxed_crash_sources(dir.path()).expect("read").is_empty());
}

/// A restore or an operator rotation after the crash changes the id, which
/// voids the record, and a crash after it starts the chain over.
#[test]
fn a_later_rotation_voids_the_evidence() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    begin_on(dir.path(), PERIODIC, &mut fresh);
    begin_in(dir.path(), PERIODIC, REBOOTED, &mut fresh);
    let operator = rotation::rotate_storage_id(dir.path(), [200; 16]).expect("rotate");
    assert!(relaxed_crash_sources(dir.path()).expect("read").is_empty());
    begin_on(dir.path(), PERIODIC, &mut fresh);
    assert_eq!(
        relaxed_crash_sources(dir.path()).expect("read"),
        vec![operator]
    );
}

/// A clean restart after the crash keeps the id and the evidence, so a
/// re-form the first start did not finish is still owed.
#[test]
fn a_clean_restart_keeps_the_evidence() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_on(dir.path(), PERIODIC, &mut fresh);
    let crashed = begin_in(dir.path(), PERIODIC, REBOOTED, &mut fresh);
    mark_clean(dir.path(), crashed.id).expect("mark clean");
    let again = begin_on(dir.path(), PERIODIC, &mut fresh);
    assert_eq!(again.id, crashed.id);
    assert_eq!(
        relaxed_crash_sources(dir.path()).expect("read"),
        vec![first.id]
    );
}

/// A crash on either side of a relaxed crash's rotation leaves the evidence
/// whole, so the next start still names every id the crashes rotated away.
#[test]
fn a_crash_during_the_rotation_keeps_the_evidence() {
    for point in [1, 2] {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut fresh = counter(0);
        let first = begin_on(dir.path(), PERIODIC, &mut fresh);
        let second = begin_in(dir.path(), PERIODIC, REBOOTED, &mut fresh);
        CRASH_AT.with(|at| at.set(point));
        let cut = begin(dir.path(), PERIODIC, None, BOOT, no_repair, &mut fresh);
        CRASH_AT.with(|at| at.set(0));
        assert!(cut.is_err(), "point {point}");
        let again = Some(BootId::from_bytes([3; 16]));
        let third = begin_in(dir.path(), PERIODIC, again, &mut fresh);
        assert!(third.rotated, "point {point}");
        let sources = relaxed_crash_sources(dir.path()).expect("read");
        assert!(sources.contains(&second.id), "point {point}: {sources:?}");
        assert!(sources.contains(&first.id), "point {point}: {sources:?}");
    }
}

/// A restore through the tools leaves the evidence a standalone broker
/// re-forms on, marked as a restore, and a start's rotation after it keeps
/// the chain.
#[test]
fn a_restore_records_the_id_it_rotated_away() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_on(dir.path(), ON_COMMIT, &mut fresh);
    mark_clean(dir.path(), first.id).expect("clean");
    let restored = rotate_for_restore(dir.path(), fresh()).expect("restore");
    assert!(!dir.path().join(RESTORE_PENDING_FILE_NAME).exists());
    assert_eq!(
        reform_evidence(dir.path()).expect("read"),
        vec![Rotated {
            id: first.id,
            restore: true
        }]
    );
    // The run record names the old id, so the start rotates once more.
    let next = begin_on(dir.path(), ON_COMMIT, &mut fresh);
    assert!(next.rotated);
    assert_eq!(
        reform_evidence(dir.path()).expect("read"),
        vec![
            Rotated {
                id: restored,
                restore: false
            },
            Rotated {
                id: first.id,
                restore: true
            },
        ]
    );
}

/// **A crash part way through a restore's rotation refuses every start**
/// until the tool is run again, which keeps the evidence of the first run:
/// before the evidence, before the rotation, and before the marker goes.
#[test]
fn a_crash_during_a_restore_refuses_the_start_until_it_is_run_again() {
    for point in [3, 4, 5] {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut fresh = counter(0);
        let first = begin_on(dir.path(), PERIODIC, &mut fresh);
        mark_clean(dir.path(), first.id).expect("clean");
        CRASH_AT.with(|at| at.set(point));
        let cut = rotate_for_restore(dir.path(), fresh());
        CRASH_AT.with(|at| at.set(0));
        assert!(cut.is_err(), "point {point}");

        let refused = begin(dir.path(), PERIODIC, None, BOOT, no_repair, &mut fresh)
            .expect_err("a start while the restore is unfinished");
        assert!(
            refused.to_string().contains("rotate-storage-id"),
            "point {point}: {refused}"
        );

        rotate_for_restore(dir.path(), fresh()).expect("run again");
        begin_on(dir.path(), PERIODIC, &mut fresh);
        let evidence = reform_evidence(dir.path()).expect("read");
        assert!(
            evidence.contains(&Rotated {
                id: first.id,
                restore: true
            }),
            "point {point}: {evidence:?}"
        );
    }
}

/// A directory older than its registration is a restore even when its last
/// run was a relaxed crash, so the evidence a standalone broker re-forms on
/// says so, and a re-form starts above every offset the backup could miss.
#[test]
fn a_restored_directory_whose_last_run_crashed_relaxed_is_recorded_as_a_restore() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let first = begin_on(dir.path(), PERIODIC, &mut fresh);
    record_registration(dir.path(), 1).expect("registration");
    // The run crashes, and the directory comes back from before the node
    // registered again.
    let next = begin(
        dir.path(),
        PERIODIC,
        Some(2),
        REBOOTED,
        no_repair,
        &mut fresh,
    )
    .expect("begin");
    assert!(next.rotated);
    assert_eq!(
        reform_evidence(dir.path()).expect("read"),
        vec![Rotated {
            id: first.id,
            restore: true
        }]
    );
}

/// **A data directory with the hybrid's `copy-trust` files starts**, and the
/// start removes them without reading them.
#[test]
fn a_start_removes_the_retired_copy_trust_files_unread() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut fresh = counter(0);
    let begun = begin_on(dir.path(), PERIODIC, &mut fresh);
    mark_clean(dir.path(), begun.id).expect("stop");
    for name in RETIRED_FILE_NAMES {
        std::fs::write(dir.path().join(name), b"\xffnot a copy-trust record").expect("write");
    }
    let again = begin_on(dir.path(), PERIODIC, &mut fresh);
    assert_eq!(again.id, begun.id, "a clean stop keeps the id");
    for name in RETIRED_FILE_NAMES {
        assert!(!dir.path().join(name).exists(), "{name} was kept");
    }
}

/// **A start on a root that still holds hybrid shard data, in any store,
/// leaves its `copy-trust` files as they are**: the broker refuses that root,
/// and a rollback to 0.7 needs the marks in them.
#[cfg(feature = "raft")]
#[test]
fn a_start_on_a_hybrid_root_keeps_the_copy_trust_files() {
    for store in ["", "caches", "counters"] {
        let dir = tempfile::tempdir().expect("tempdir");
        let shard = dir.path().join(store).join("t_ns_s_0");
        std::fs::create_dir_all(&shard).expect("shard");
        std::fs::write(shard.join("00000000000000000000.log"), b"x").expect("segment");
        let mut fresh = counter(0);
        let begun = begin_on(dir.path(), PERIODIC, &mut fresh);
        mark_clean(dir.path(), begun.id).expect("stop");
        let record = b"copy_trust\nunkept all\n";
        for name in RETIRED_FILE_NAMES {
            std::fs::write(dir.path().join(name), record).expect("write");
        }
        begin_on(dir.path(), PERIODIC, &mut fresh);
        for name in RETIRED_FILE_NAMES {
            let kept = std::fs::read(dir.path().join(name)).expect("kept");
            assert_eq!(kept, record, "{store:?}: {name}");
        }
    }
}

/// A start waits for a detached rewrite of the previous run's record. They
/// share one temporary file, so an unlocked start could lose its rename
/// (#3647).
#[test]
fn a_start_waits_for_a_detached_rewrite_of_the_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let mut fresh = counter(0);
    begin_on(&root, ON_COMMIT, &mut fresh);
    let (paused, reached) = std::sync::mpsc::sync_channel(1);
    *NAME_BOOT_PAUSE.lock() = Some((root.clone(), paused));
    let vouch = {
        let root = root.clone();
        std::thread::spawn(move || record_vouched_unsynced(&root).expect("record"))
    };
    reached.recv().expect("name_boot read the record");
    let next = begin_on(&root, ON_COMMIT, &mut fresh);
    vouch.join().expect("vouch");
    // Unlocked, the detached rewrite lands after the start and puts the old
    // id's record over the new one.
    assert_eq!(
        read(&root, next.id).expect("read"),
        relaxed_crash(BOOT),
        "the start's record was overwritten by a detached rewrite"
    );
}

/// Lets a test hold [`begin_with`] between reading the last run's record and
/// writing the new run's record (#3672).
static BEGIN_PAUSE: Mutex<Option<(PathBuf, std::sync::mpsc::SyncSender<()>)>> = Mutex::new(None);

pub(super) fn begin_read(root: &Path) {
    let paused = BEGIN_PAUSE.lock().take_if(|(dir, _)| dir == root);
    if let Some((_, read)) = paused {
        read.send(()).expect("test waits");
        // Long enough for an unlocked `forget_boot` to land in between.
        std::thread::sleep(std::time::Duration::from_millis(300));
    }
}

/// **A detached `forget_boot` cannot land between `begin_with`'s read and its
/// write (#3672).** Holding `REWRITE` across the whole read, decision, and
/// write ensures `forget_boot` either runs before `begin_with` (so `begin_with`
/// rotates) or runs after `begin_with` finishes (demoting the new record rather
/// than having its demotion overwritten).
#[test]
fn a_late_forget_boot_cannot_land_between_begins_read_and_write() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let mut fresh = counter(0);
    let first = begin_on(&root, PERIODIC, &mut fresh);
    assert_eq!(read(&root, first.id).expect("read"), relaxed_crash(BOOT));

    let (paused, reached) = std::sync::mpsc::sync_channel(1);
    *BEGIN_PAUSE.lock() = Some((root.clone(), paused));
    let start = {
        let root = root.clone();
        std::thread::spawn(move || {
            let mut fresh = counter(10);
            begin_on(&root, PERIODIC, &mut fresh)
        })
    };
    reached.recv().expect("begin_with read the record");
    // Spawned while `begin_with` is paused between read and write: with
    // `REWRITE` held across `begin_with`, this waits until `begin_with` has
    // written its record and then demotes it instead of getting overwritten.
    forget_boot(&root).expect("forget boot");
    let second = start.join().expect("start");
    assert_eq!(second.id, first.id);
    assert_eq!(
        read(&root, second.id).expect("read after forget"),
        relaxed_crash(None),
        "begin_with overwrote forget_boot's demotion"
    );

    // Because the demotion survived, the next start in the same boot rotates.
    let third = begin_on(&root, PERIODIC, &mut fresh);
    assert!(third.rotated);
    assert_ne!(third.id, second.id);
}

/// **A failed sync inside `durable_change` while `REWRITE` or `ID_RECORDS` is
/// held does not deadlock (#3672)** and still runs `forget_watched` to demote
/// the watched root's run-state once the outer lock drops.
#[test]
fn a_failed_sync_under_rewrite_or_id_records_does_not_deadlock() {
    let dir_a = tempfile::tempdir().expect("tempdir a");
    let root_a = dir_a.path().to_path_buf();
    let mut fresh = counter(0);
    let first_a = begin_on(&root_a, PERIODIC, &mut fresh);
    assert_eq!(
        read(&root_a, first_a.id).expect("read a"),
        relaxed_crash(BOOT)
    );

    // Nested `REWRITE` -> `ID_RECORDS` -> `durable_change` sync failure
    // (the lock path inside `begin_with` -> `rotate_storage_id`).
    // Register directly in `WATCHED` under the held lock so an unrelated
    // test's earlier poison in this binary cannot demote `root_a` up front.
    {
        let _rewrite = lock_rewrite();
        let _id = lock_id_records();
        WATCHED.lock().push(root_a.clone());
        let err = durable_change(&root_a, "test-record", || {
            Err::<(), _>(StorageError::SyncFailed("injected sync failure".into()))
        })
        .expect_err("sync failed");
        assert!(err.is_sync_failure(), "{err}");
        assert_eq!(
            read(&root_a, first_a.id).expect("still intact while REWRITE held"),
            relaxed_crash(BOOT)
        );
    }
    WATCHED.lock().retain(|p| p != &root_a);
    assert_eq!(
        read(&root_a, first_a.id).expect("demoted a"),
        relaxed_crash(None),
        "deferred forget_watched must demote run-state after REWRITE drops"
    );

    // `ID_RECORDS` -> `durable_change` sync failure (the lock path inside
    // `record_dated_registration`).
    let dir_b = tempfile::tempdir().expect("tempdir b");
    let root_b = dir_b.path().to_path_buf();
    let first_b = begin_on(&root_b, PERIODIC, &mut fresh);
    assert_eq!(
        read(&root_b, first_b.id).expect("read b"),
        relaxed_crash(BOOT)
    );
    {
        let _id = lock_id_records();
        WATCHED.lock().push(root_b.clone());
        let err = durable_change(&root_b, "test-record-b", || {
            Err::<(), _>(StorageError::SyncFailed("injected sync failure".into()))
        })
        .expect_err("sync failed b");
        assert!(err.is_sync_failure(), "{err}");
    }
    WATCHED.lock().retain(|p| p != &root_b);
    assert_eq!(
        read(&root_b, first_b.id).expect("demoted b"),
        relaxed_crash(None),
        "deferred forget_watched must demote run-state after ID_RECORDS drops"
    );
}
