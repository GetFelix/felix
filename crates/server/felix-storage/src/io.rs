//! Platform I/O primitives the storage layer is built on.
//!
//! Three techniques, each borrowed from log-structured storage engines that have
//! already paid for the lesson:
//!
//! 1. **Positioned reads** (`pread`). A `seek` + `read` pair mutates the file
//!    cursor, so a shared descriptor cannot serve two readers at once and every
//!    read costs an extra syscall. `pread` takes the offset as an argument, which
//!    means one descriptor per segment serves any number of concurrent readers
//!    with no lock and no seek. This is why Kafka, RocksDB and LevelDB all use
//!    positioned reads on their immutable files.
//!
//! 2. **Preallocation**. Appending past the end of a file forces the filesystem
//!    to allocate blocks and update the inode's block map on the write path, and
//!    it invites fragmentation as segments from different shards interleave.
//!    Reserving the whole segment up front moves that work off the append path.
//!    Both `fallocate` and `F_PREALLOCATE` reserve blocks *without* changing the
//!    file's logical length, so recovery's "valid bytes end at EOF" reasoning
//!    still holds.
//!
//! 3. **`fdatasync` over `fsync`**. An append changes file data and the file
//!    size, but not the owner, mode, or times that a full `fsync` also flushes.
//!    `fdatasync` skips that second metadata round trip. On a spinning disk or a
//!    network volume that is a whole extra I/O per commit.
//!
//! Every platform-specific call degrades to a correct no-op or to the portable
//! equivalent, so an unsupported target loses performance and never correctness.
//!
//! A log's appends and flushes each run on a thread of its own
//! (`log_thread`), and on Linux the flushes can be submitted to `io_uring`
//! instead (`uring_fsync`).

pub(crate) mod dir_syncs;
pub(crate) use dir_syncs::TrackedDir;
pub(crate) mod log_thread;
#[cfg(all(
    target_os = "linux",
    any(test, debug_assertions, feature = "fault-injection")
))]
pub(crate) mod power_loss;
#[cfg(target_os = "linux")]
pub(crate) mod uring_fsync;
#[cfg(any(
    test,
    feature = "sim",
    all(
        target_os = "linux",
        any(debug_assertions, feature = "fault-injection")
    )
))]
pub(crate) mod writeback;

use std::io::{self, Write};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;

use crate::fs::File;

/// Runs where a ring flush's failure is reaped, before anyone is told.
///
/// The caller may have stopped waiting by then, and a failed sync must still
/// stop its log: the kernel may have dropped the pages, and the next fsync
/// would report success having written nothing. A log also hands its flush
/// gate in with it, so the hook is dropped only once the ring has answered.
///
/// Once [`submitted`](Self::submitted), a hook dropped without an answer (the
/// ring's thread panicked, a channel closed) runs as a failure: nobody can
/// say whether that fsync failed and used up the kernel's error, so its log
/// must stop before the gate goes.
pub(crate) struct OnFailure {
    hook: Option<Hook>,
    submitted: bool,
}

#[cfg_attr(
    not(any(target_os = "linux", test)),
    allow(dead_code, reason = "only the Linux ring answers a hook")
)]
impl OnFailure {
    pub(crate) fn new(hook: impl FnOnce(&io::Error) + Send + 'static) -> Self {
        Self {
            hook: Some(Box::new(hook)),
            submitted: false,
        }
    }

    /// The fsync is being handed to the ring: from here, dropping the hook
    /// unanswered counts as a failure.
    pub(crate) fn submitted(&mut self) {
        self.submitted = true;
    }

    /// The ring never took the fsync, so there is nothing to answer for.
    pub(crate) fn withdraw(mut self) {
        self.submitted = false;
    }

    /// The ring's answer: runs the hook on a failure, drops it on success.
    pub(crate) fn answer(mut self, outcome: &io::Result<()>) {
        let hook = self.hook.take();
        if let (Err(err), Some(hook)) = (outcome, hook) {
            hook(err);
        }
    }
}

type Hook = Box<dyn FnOnce(&io::Error) + Send>;

impl Drop for OnFailure {
    fn drop(&mut self) {
        if let Some(hook) = self.hook.take()
            && self.submitted
        {
            hook(&io::Error::other(
                "the io_uring flusher dropped an fsync without answering it",
            ));
        }
    }
}

/// Read into `buf` starting at `offset` without touching the file cursor.
///
/// Returns the number of bytes read, which is short only at end of file.
pub(crate) fn read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    #[cfg(feature = "sim")]
    if let Some(mem) = file.as_mem() {
        return mem.read_at(buf, offset);
    }
    let file = os(file);
    #[cfg(unix)]
    {
        let mut filled = 0;
        while filled < buf.len() {
            match file.read_at(&mut buf[filled..], offset + filled as u64) {
                Ok(0) => break,
                Ok(n) => filled += n,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
        Ok(filled)
    }
    #[cfg(windows)]
    {
        let mut filled = 0;
        while filled < buf.len() {
            match file.seek_read(&mut buf[filled..], offset + filled as u64) {
                Ok(0) => break,
                Ok(n) => filled += n,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
        Ok(filled)
    }
    #[cfg(not(any(unix, windows)))]
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut file = file;
        file.seek(SeekFrom::Start(offset))?;
        let mut filled = 0;
        while filled < buf.len() {
            match file.read(&mut buf[filled..]) {
                Ok(0) => break,
                Ok(n) => filled += n,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
        Ok(filled)
    }
}

/// Write all of `buf` at `offset` without touching the file cursor.
pub(crate) fn write_at(file: &File, mut buf: &[u8], mut offset: u64) -> io::Result<()> {
    #[cfg(feature = "sim")]
    if let Some(mem) = file.as_mem() {
        return mem.write_at(buf, offset);
    }
    #[cfg(all(
        target_os = "linux",
        any(test, debug_assertions, feature = "fault-injection")
    ))]
    let _written = WriteNoted(file, Some(offset));
    let file = os(file);
    while !buf.is_empty() {
        #[cfg(unix)]
        let written = file.write_at(buf, offset);
        #[cfg(windows)]
        let written = file.seek_write(buf, offset);
        match written {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => {
                buf = &buf[n..];
                offset += n as u64;
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

/// Reserve blocks for the `len` bytes of `file` from `offset` without changing
/// its logical length.
///
/// Best effort: an unsupported filesystem leaves the file untouched and appends
/// simply allocate as they go, which is correct but slower.
pub(crate) fn preallocate(file: &File, offset: u64, len: u64) -> io::Result<()> {
    if len == 0 {
        return Ok(());
    }
    #[cfg(test)]
    PREALLOCATIONS.with(|count| count.set(count.get() + 1));
    #[cfg(any(debug_assertions, test, feature = "fault-injection"))]
    {
        crate::fault::refresh();
        if let Some(err) = crate::fault::injected_no_space() {
            return Err(err);
        }
    }
    #[cfg(feature = "sim")]
    if let Some(mem) = file.as_mem() {
        mem.preallocate(offset, len);
        return Ok(());
    }
    let file = os(file);
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        // FALLOC_FL_KEEP_SIZE: reserve blocks, leave st_size alone.
        const FALLOC_FL_KEEP_SIZE: libc::c_int = 0x01;
        // SAFETY: `fd` is a live descriptor owned by `file` for the duration of
        // the call, and the remaining arguments are plain integers.
        let rc = unsafe {
            libc::fallocate(
                file.as_raw_fd(),
                FALLOC_FL_KEEP_SIZE,
                offset as libc::off_t,
                len as libc::off_t,
            )
        };
        if rc != 0 {
            let err = io::Error::last_os_error();
            // The filesystem cannot preallocate (tmpfs, some network mounts) or
            // the kernel lacks the call. Neither is fatal: appends fall back to
            // allocating as they go, which is slower but correct.
            //
            // `ENOTSUP` is deliberately absent: on Linux it is the same value as
            // `EOPNOTSUPP`, so listing both is an unreachable arm rather than
            // extra coverage. They differ on macOS, which is why the `sync_data`
            // fallback below does list both.
            if !matches!(
                err.raw_os_error(),
                Some(libc::EOPNOTSUPP) | Some(libc::ENOSYS)
            ) {
                return Err(err);
            }
        }
        Ok(())
    }
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::io::AsRawFd;
        // `F_PEOFPOSMODE` counts from the end of what is already allocated,
        // so a reservation that extends an earlier one passes only its delta.
        let _ = offset;
        let mut store = libc::fstore_t {
            fst_flags: libc::F_ALLOCATECONTIG,
            fst_posmode: libc::F_PEOFPOSMODE,
            fst_offset: 0,
            fst_length: len as libc::off_t,
            fst_bytesalloc: 0,
        };
        // SAFETY: `fd` is live for the call and `store` is a correctly
        // initialised `fstore_t` that outlives it.
        let mut rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_PREALLOCATE, &mut store) };
        if rc == -1 {
            // Contiguous allocation failed; retry allowing fragmentation.
            store.fst_flags = libc::F_ALLOCATEALL;
            // SAFETY: as above.
            rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_PREALLOCATE, &mut store) };
        }
        // Still unsupported (e.g. a network mount): fall through silently.
        let _ = rc;
        Ok(())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (file, offset);
        Ok(())
    }
}

/// Flush file *data* (and the size needed to read it back) to stable storage.
///
/// Deliberately `sync_data` rather than `sync_all` on platforms where the
/// distinction is real: see the module comment.
///
/// macOS is the exception. There, POSIX `fsync`/`fdatasync` only push data out
/// of the kernel — the drive is free to keep it in a volatile write cache, so a
/// power loss can still lose an "fsynced" write. `F_FULLFSYNC` is the call that
/// orders the device itself to flush.
///
/// Rust's `sync_data` currently issues `F_FULLFSYNC` on macOS, so this call is
/// redundant against today's standard library. It is here anyway because that
/// behaviour is an implementation detail rather than a documented guarantee, and
/// `FsyncMode::OnCommit` is a promise this crate makes, not one it delegates.
/// The measured cost is the same either way (~4ms per flush on APFS), which is
/// itself the evidence that the flush is reaching the device.
pub(crate) fn sync_data(file: &File) -> io::Result<()> {
    sync_data_at(IoSite::Other, file)
}

/// [`sync_data`] for a flush a test fault can aim at by `site`.
pub(crate) fn sync_data_at(site: IoSite, file: &File) -> io::Result<()> {
    sync_data_unmarked(site, file).map_err(SyncFailure::mark)
}

fn sync_data_unmarked(site: IoSite, file: &File) -> io::Result<()> {
    before_sync(file, SyncKind::Data, site)?;
    #[cfg(feature = "sim")]
    if let Some(mem) = file.as_mem() {
        return mem.sync();
    }
    let file = os(file);
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::io::AsRawFd;
        // SAFETY: `fd` is a live descriptor owned by `file` for the duration of
        // the call, and `F_FULLFSYNC` takes no argument.
        let rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_FULLFSYNC) };
        if rc != -1 {
            return Ok(());
        }
        // Some filesystems (notably network mounts) do not implement it. Fall
        // back rather than failing the write: a weaker flush is still better
        // than reporting a durability error we cannot fix.
        let err = io::Error::last_os_error();
        if !matches!(
            err.raw_os_error(),
            Some(libc::ENOTSUP) | Some(libc::EINVAL) | Some(libc::EOPNOTSUPP)
        ) {
            return Err(err);
        }
    }
    file.sync_data()
}

/// Flush a directory entry so a newly created or renamed file survives a crash.
///
/// Creating a file makes the *file* durable only once its parent directory
/// entry is durable too; without this a crash can leave a segment that exists in
/// the page cache but not in the directory after reboot.
///
/// Failing to open the directory is not marked as a failed sync: no sync was
/// issued, so no page can have been dropped.
///
/// For a directory a log tracks (see [`track_dir_syncs`]), a sync that passes
/// waits for every sync of the same directory that started before it ended,
/// and fails if any sync of it has failed (see [`track_dir_syncs`] for how
/// long that lasts). Linux reports
/// a writeback error to one fsync, so without this a sync could pass after
/// another took the error, and its caller would vouch for an entry the
/// kernel dropped before the other caller stopped the log.
pub(crate) fn sync_dir(path: &std::path::Path) -> io::Result<()> {
    let ticket = dir_syncs::started(path);
    let synced = sync_dir_unmarked(path);
    dir_syncs::finished(path, ticket, synced)?.map_err(SyncFailure::mark)
}

/// Track the syncs of `dir`, a log's directory, until the guard drops. Held
/// by the log that opens it. With `keep_failure` a failed sync of `dir`
/// earlier in this process still fails the next one; without it the log's
/// open takes care of what that failure dropped.
#[cfg(feature = "raft")]
pub(crate) fn track_dir_syncs(dir: &std::path::Path, keep_failure: bool) -> TrackedDir {
    dir_syncs::track(dir, keep_failure)
}

/// [`track_dir_syncs`] for a log whose open takes care of a failed sync of
/// `dir` seen earlier: the failure is cleared for the open's own syncs, and
/// for all syncs once [`dir_syncs::Opening::succeeded`] says it got through.
pub(crate) fn track_dir_syncs_opening(dir: &std::path::Path) -> (TrackedDir, dir_syncs::Opening) {
    dir_syncs::track_opening(dir)
}

/// The outer error is the open, the inner one the sync.
fn sync_dir_unmarked(path: &std::path::Path) -> io::Result<io::Result<()>> {
    if let Err(err) = before_sync_dir(path) {
        return Ok(Err(err));
    }
    #[cfg(feature = "sim")]
    if let Some(flushed) = crate::fs::sync_simulated_dir(path) {
        return Ok(flushed);
    }
    #[cfg(unix)]
    {
        Ok(std::fs::File::open(path)?.sync_all())
    }
    #[cfg(not(unix))]
    {
        // Windows has no directory-fsync equivalent; file handles carry their
        // own durability.
        let _ = path;
        Ok(Ok(()))
    }
}

/// Create `path` and any missing ancestors, and make each new directory entry
/// durable.
///
/// Flushes the parent of every directory it created, deepest first, ending with
/// the first ancestor that already existed. When `path` already exists it still
/// flushes `path`'s parent, which makes a directory that a crashed earlier run
/// created but never flushed durable now.
pub(crate) fn create_dir_all_durable(path: &std::path::Path) -> io::Result<()> {
    let mut created = Vec::new();
    let mut next = Some(path);
    while let Some(dir) = next.filter(|dir| !dir.as_os_str().is_empty() && !crate::fs::is_dir(dir))
    {
        created.push(dir);
        next = dir.parent();
    }
    crate::fs::create_dir_all(path)?;
    if created.is_empty() {
        created.push(path);
    }
    for dir in created {
        match dir.parent() {
            // A relative path's last component lives in the working directory.
            Some(parent) if parent.as_os_str().is_empty() => sync_dir(std::path::Path::new("."))?,
            Some(parent) => sync_dir(parent)?,
            // The filesystem root has no entry to flush.
            None => {}
        }
    }
    Ok(())
}

/// Flush everything the kernel holds for every filesystem under `root`, and
/// report a writeback error it has not reported yet: one `syncfs` per device
/// among `root` and the directories below it, so a shard on another mount is
/// covered. No timeout: a dead disk blocks here as recovery would.
///
/// Linux only. macOS's `sync` only queues the writes, so nothing there can
/// say the page cache reached the device; elsewhere there is no such call.
pub(crate) fn sync_filesystems(root: &std::path::Path) -> io::Result<()> {
    #[cfg(feature = "sim")]
    if let Some(flushed) = crate::fs::sync_simulated_filesystem(root) {
        return flushed;
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        for dir in devices_under(root)?.into_values() {
            let dir = std::fs::File::open(dir)?;
            // SAFETY: `dir` is a live descriptor for the duration of the call.
            if unsafe { libc::syncfs(dir.as_raw_fd()) } == -1 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = root;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "no way to know the page cache reached the device on this platform",
        ))
    }
}

/// One directory per device among `root` and every directory below it.
/// Symlinked directories count by their target's device and are not walked.
#[cfg(any(target_os = "linux", all(test, unix)))]
pub(crate) fn devices_under(
    root: &std::path::Path,
) -> io::Result<std::collections::BTreeMap<u64, std::path::PathBuf>> {
    use std::os::unix::fs::MetadataExt;
    let mut devices = std::collections::BTreeMap::new();
    devices.insert(std::fs::metadata(root)?.dev(), root.to_path_buf());
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        // A subdirectory the broker cannot read (a root-owned `lost+found`
        // under a mount point) holds nothing of its; its device is already
        // recorded from the stat.
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(err) if dir != root => {
                tracing::warn!(dir = %dir.display(), error = %err, "skipping an unreadable directory");
                continue;
            }
            Err(err) => return Err(err),
        };
        for entry in entries {
            let path = entry?.path();
            let Ok(meta) = std::fs::metadata(&path) else {
                continue;
            };
            if !meta.is_dir() {
                continue;
            }
            devices.entry(meta.dev()).or_insert_with(|| path.clone());
            if !std::fs::symlink_metadata(&path)?.file_type().is_symlink() {
                pending.push(path);
            }
        }
    }
    Ok(devices)
}

/// Flush file data *and* metadata. For the small files written whole and
/// renamed into place (indexes, generation history), where the extra metadata
/// round trip does not matter.
pub(crate) fn sync_all(file: &File) -> io::Result<()> {
    sync_all_at(IoSite::Other, file)
}

/// [`sync_all`] for a flush a test fault can aim at by `site`.
pub(crate) fn sync_all_at(site: IoSite, file: &File) -> io::Result<()> {
    sync_all_unmarked(site, file).map_err(SyncFailure::mark)
}

fn sync_all_unmarked(site: IoSite, file: &File) -> io::Result<()> {
    before_sync(file, SyncKind::All, site)?;
    #[cfg(feature = "sim")]
    if let Some(mem) = file.as_mem() {
        return mem.sync();
    }
    os(file).sync_all()
}

/// Marks an error as a failed flush, whichever call issued it, so the log
/// that hears of it can stop. After one the kernel may have dropped the dirty
/// pages, and a retry would report success for data that never reached disk.
#[derive(Debug)]
pub(crate) struct SyncFailure(io::Error);

impl SyncFailure {
    /// Keeps the kind, so a caller matching on it still can.
    fn mark(err: io::Error) -> io::Error {
        io::Error::new(err.kind(), Self(err))
    }

    /// Whether `err` came from a failed flush.
    pub(crate) fn is(err: &io::Error) -> bool {
        err.get_ref().is_some_and(|inner| inner.is::<Self>())
    }
}

impl std::fmt::Display for SyncFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "flush failed: {}", self.0)
    }
}

impl std::error::Error for SyncFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

/// The OS file under `file`, or `None` for one a simulation keeps in memory.
pub(crate) fn os_file(file: &File) -> Option<&std::fs::File> {
    #[cfg(feature = "sim")]
    {
        file.os_file()
    }
    #[cfg(not(feature = "sim"))]
    {
        Some(file)
    }
}

/// [`os_file`] for a caller that has already handled the in-memory case.
fn os(file: &File) -> &std::fs::File {
    os_file(file).expect("a file in memory has no descriptor")
}

/// Which flush a fault hook is looking at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SyncKind {
    /// `sync_data`, including the macOS `F_FULLFSYNC` path.
    Data,
    /// `sync_all`.
    All,
    /// An `fdatasync` submitted to `io_uring`.
    #[cfg_attr(
        not(all(
            target_os = "linux",
            any(test, debug_assertions, feature = "fault-injection")
        )),
        allow(dead_code)
    )]
    Uring,
}

/// The fault hooks every blocking file flush passes before it is issued. In a
/// release build without `fault-injection` this is empty.
///
/// An injected failure returns before the flush and before the power-loss
/// layer sees it: a flush that reported `EIO` made nothing durable.
fn before_sync(file: &File, kind: SyncKind, site: IoSite) -> io::Result<()> {
    #[cfg(test)]
    SYNCS.with(|syncs| syncs.set(syncs.get() + 1));
    #[cfg(test)]
    SYNC_SITES.with(|sites| sites.borrow_mut().push(site));
    injected_fault(site)?;
    #[cfg(all(
        target_os = "linux",
        any(test, debug_assertions, feature = "fault-injection")
    ))]
    if let Some(file) = os_file(file) {
        power_loss::observe_file(file, kind);
    }
    let _ = (file, kind);
    Ok(())
}

#[cfg(test)]
thread_local! {
    /// How many file and directory syncs this thread issued, for tests that
    /// check a runtime thread issues none.
    pub(crate) static SYNCS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// The site of each file sync this thread issued, for tests that check a
    /// flush is tagged for the fault it should take.
    pub(crate) static SYNC_SITES: std::cell::RefCell<Vec<IoSite>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(test)]
thread_local! {
    /// Every directory this thread flushed, with the names in it at the
    /// time, for tests that check what a flush covered.
    pub(crate) static DIR_SYNCS: std::cell::RefCell<Vec<(std::path::PathBuf, Vec<String>)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// [`before_sync`] for a directory flush.
fn before_sync_dir(path: &std::path::Path) -> io::Result<()> {
    #[cfg(test)]
    SYNCS.with(|syncs| syncs.set(syncs.get() + 1));
    #[cfg(test)]
    DIR_SYNCS.with(|syncs| {
        let mut names: Vec<String> = crate::fs::read_dir(path)
            .into_iter()
            .flatten()
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        syncs.borrow_mut().push((path.to_path_buf(), names));
    });
    injected_fault(IoSite::Other)?;
    #[cfg(all(
        target_os = "linux",
        any(test, debug_assertions, feature = "fault-injection")
    ))]
    power_loss::observe_dir(path);
    let _ = path;
    Ok(())
}

/// What a write or flush is for, so a test fault can fail one kind and leave
/// the rest alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IoSite {
    Segment,
    Mark,
    Other,
}

/// [`write_all_at`] for a write that is neither a segment append nor a mark.
pub(crate) fn write_all(file: &File, buf: &[u8]) -> io::Result<()> {
    write_all_at(IoSite::Other, file, buf)
}

/// Write all of `buf` at the file's cursor.
///
/// Passes the write fault from `crate::fault` first, which in a release build
/// without `fault-injection` is compiled out. An injected failure writes half
/// of `buf` before it reports, like a disk that fills mid-batch.
pub(crate) fn write_all_at(site: IoSite, mut file: &File, buf: &[u8]) -> io::Result<()> {
    #[cfg(all(
        target_os = "linux",
        any(test, debug_assertions, feature = "fault-injection")
    ))]
    let start = os_file(file).and_then(|os| io::Seek::stream_position(&mut &*os).ok());
    #[cfg(all(
        target_os = "linux",
        any(test, debug_assertions, feature = "fault-injection")
    ))]
    let _written = WriteNoted(file, start);
    #[cfg(any(debug_assertions, test, feature = "fault-injection"))]
    {
        crate::fault::refresh();
        if let Some(delay) = crate::fault::write_delay() {
            std::thread::sleep(delay);
        }
        if let Some(err) = crate::fault::injected_write_failure(site) {
            file.write_all(&buf[..buf.len() / 2])?;
            return Err(err);
        }
    }
    #[cfg(not(any(debug_assertions, test, feature = "fault-injection")))]
    let _ = site;
    file.write_all(buf)
}

/// Tells the power-loss model where a write began once it has landed, on
/// every way out, so a file overwritten in place is captured from there.
/// After the write rather than before: a capture between the two would
/// otherwise take the note and read the bytes from before the write.
#[cfg(all(
    target_os = "linux",
    any(test, debug_assertions, feature = "fault-injection")
))]
struct WriteNoted<'a>(&'a File, Option<u64>);

#[cfg(all(
    target_os = "linux",
    any(test, debug_assertions, feature = "fault-injection")
))]
impl Drop for WriteNoted<'_> {
    fn drop(&mut self) {
        if let (Some(file), Some(start)) = (os_file(self.0), self.1) {
            power_loss::observe_write(file, start);
        }
    }
}

/// A slow or failing device, from `crate::fault`.
fn injected_fault(site: IoSite) -> io::Result<()> {
    #[cfg(any(debug_assertions, test, feature = "fault-injection"))]
    {
        crate::fault::refresh();
        if let Some(delay) = crate::fault::fsync_delay() {
            std::thread::sleep(delay);
        }
        if let Some(err) = crate::fault::injected_failure(site) {
            return Err(err);
        }
    }
    #[cfg(not(any(debug_assertions, test, feature = "fault-injection")))]
    let _ = site;
    Ok(())
}

/// Read into uninitialized `buf` starting at `offset` without touching the file
/// cursor or zero-filling the destination first.
///
/// Returns the number of bytes initialized at the start of `buf`, which is
/// short only at end of file.
pub(crate) fn read_at_uninit(
    file: &File,
    buf: &mut [std::mem::MaybeUninit<u8>],
    offset: u64,
) -> io::Result<usize> {
    #[cfg(feature = "sim")]
    if let Some(mem) = file.as_mem() {
        return mem.read_at_uninit(buf, offset);
    }
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;

        let fd = os(file).as_raw_fd();
        let mut filled = 0;
        while filled < buf.len() {
            let Some(pos) = offset.checked_add(filled as u64) else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "read offset overflow",
                ));
            };
            let Ok(off) = libc::off_t::try_from(pos) else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "read offset exceeds off_t",
                ));
            };
            // SAFETY: `buf.as_mut_ptr().add(filled)` points to `buf.len() - filled`
            // writable bytes inside `buf`; `pread` writes at most that many bytes
            // and returns the count written or -1 on error.
            let rc = unsafe {
                libc::pread(
                    fd,
                    buf.as_mut_ptr().add(filled).cast::<libc::c_void>(),
                    buf.len() - filled,
                    off,
                )
            };
            if rc == 0 {
                break;
            }
            if rc > 0 {
                filled += rc as usize;
                continue;
            }
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        Ok(filled)
    }
    #[cfg(not(unix))]
    {
        buf.fill(std::mem::MaybeUninit::new(0));
        // SAFETY: every element of `buf` was just initialized to 0.
        let slice =
            unsafe { std::slice::from_raw_parts_mut(buf.as_mut_ptr().cast::<u8>(), buf.len()) };
        read_at(file, slice, offset)
    }
}

#[cfg(test)]
thread_local! {
    /// Reservations made on this thread, so a test can tell an append's own
    /// thread never reserves.
    pub(crate) static PREALLOCATIONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod tests;
