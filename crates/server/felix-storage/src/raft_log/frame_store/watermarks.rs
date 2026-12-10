//! The durable and committed watermarks of a [`FrameStore`], and the
//! commit file the committed one is saved in.

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use tokio::sync::watch;

use super::{FrameStore, Inner};
use crate::disk_log::COMMIT_PERSIST_INTERVAL;
use crate::log::{Index, Offset};
use crate::raft_log::frame_log::FrameLog;
use crate::raft_log::purged;
use crate::raft_log::store::RaftStore;
use crate::{Result, StorageError};

/// The file the commit id is kept in.
pub(crate) const COMMITTED_FILE: &str = "raft-committed";

/// Everything below `through` is on disk. `stopped` is set once the log is
/// poisoned or closed, so waiters stop waiting.
#[derive(Debug, Clone, Copy, Default)]
struct Durable {
    through: Index,
    stopped: bool,
    /// The bytes written as of the last sync that raised `through`.
    bytes: u64,
}

/// How far syncs have made the log durable, which only a cut lowers, and
/// whether the log stopped. Waiters watch it.
pub(super) struct DurableMark {
    state: watch::Sender<Durable>,
    /// [`Durable::bytes`], read without the watch's lock.
    bytes: AtomicU64,
}

impl DurableMark {
    /// A mark at `through`: the open synced what it found.
    pub(super) fn new(through: Index) -> Self {
        Self {
            state: watch::Sender::new(Durable {
                through,
                stopped: false,
                bytes: 0,
            }),
            bytes: AtomicU64::new(0),
        }
    }

    /// Every entry below this index survives a crash.
    pub(super) fn through(&self) -> Index {
        self.state.borrow().through
    }

    /// The bytes written as of the last sync that covered any. Relaxed: for
    /// a backlog estimate, not an ordering.
    pub(super) fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    pub(super) fn covers(&self, target: Index) -> bool {
        self.through() >= target
    }

    pub(super) fn is_stopped(&self) -> bool {
        self.state.borrow().stopped
    }

    /// Wake every waiter, to find the log stopped.
    pub(super) fn stop(&self) {
        self.state.send_modify(|durable| durable.stopped = true);
    }

    /// A sync that began with the log's next index at `through` and `bytes`
    /// written returned. Returns how many more bytes it made durable.
    pub(super) fn synced(&self, through: Index, bytes: u64) -> u64 {
        let mut covered = 0;
        self.state.send_if_modified(|durable| {
            let raised = through > durable.through || bytes > durable.bytes;
            covered = bytes.saturating_sub(durable.bytes);
            durable.through = durable.through.max(through);
            durable.bytes = durable.bytes.max(bytes);
            self.bytes.store(durable.bytes, Ordering::Release);
            raised
        });
        covered
    }

    /// A cut left the log ending at `tail`: nothing past it is durable.
    pub(super) fn lower_to(&self, tail: Index) {
        self.state
            .send_modify(|durable| durable.through = durable.through.min(tail));
    }

    /// A reset left nothing below `base`, so nothing there is owed.
    pub(super) fn raise_to(&self, base: Index) {
        self.state
            .send_modify(|durable| durable.through = durable.through.max(base));
    }

    /// Wait until the mark covers `target` or the log stops.
    pub(super) async fn wait_for(&self, target: Index) {
        let mut durable = self.state.subscribe();
        let _ = durable
            .wait_for(|durable| durable.through >= target || durable.stopped)
            .await;
    }

    /// Wait until the log stops.
    pub(super) async fn wait_stopped(&self) {
        let mut durable = self.state.subscribe();
        let _ = durable.wait_for(|durable| durable.stopped).await;
    }
}

#[derive(Debug, Default)]
struct Committed {
    /// One past the committed index, and its generation.
    next: Index,
    generation: u64,
    /// When the id was last written to disk.
    saved_at: Option<tokio::time::Instant>,
    /// What was last written.
    on_disk: (Index, u64),
}

/// The commit id in memory and what the commit file holds. A save raises
/// it in memory at once; the file follows, at most once per
/// [`COMMIT_PERSIST_INTERVAL`].
pub(super) struct CommitMark {
    state: parking_lot::Mutex<Committed>,
    /// Held across each write of the commit file, so the last one to land
    /// is of the newest id. `state` is never held across one: every save
    /// and read takes it.
    write: parking_lot::Mutex<()>,
    /// A write of the commit id waits for its interval.
    trailing: AtomicBool,
}

impl CommitMark {
    /// A mark at `saved`, which the commit file holds.
    pub(super) fn new(saved: (Index, u64)) -> Self {
        Self {
            state: parking_lot::Mutex::new(Committed {
                next: saved.0,
                generation: saved.1,
                saved_at: None,
                on_disk: saved,
            }),
            write: parking_lot::Mutex::new(()),
            trailing: AtomicBool::new(false),
        }
    }

    /// One past the committed index, and its generation.
    pub(super) fn get(&self) -> (Index, u64) {
        let committed = self.state.lock();
        (committed.next, committed.generation)
    }

    /// One past the committed index.
    pub(super) fn next(&self) -> Index {
        self.state.lock().next
    }

    /// One past the committed index the file holds, capped at the one in
    /// memory: what a restart reads back.
    pub(super) fn saved_next_index(&self) -> Index {
        let committed = self.state.lock();
        committed.on_disk.0.min(committed.next)
    }

    /// Raise the commit to `next`, one past the committed index, written by
    /// `generation`. `None` when that is no raise; otherwise whether the
    /// interval since the last write has passed, so the caller writes it now
    /// rather than later.
    pub(super) fn raise(&self, next: Index, generation: u64) -> Option<bool> {
        let mut committed = self.state.lock();
        if next <= committed.next {
            return None;
        }
        committed.next = next;
        committed.generation = generation;
        let due = committed
            .saved_at
            .is_none_or(|at| at.elapsed() >= COMMIT_PERSIST_INTERVAL);
        if due {
            committed.saved_at = Some(tokio::time::Instant::now());
        }
        Some(due)
    }

    /// Write the commit id as it stands through `store`, if the file holds
    /// another.
    pub(super) fn persist(&self, store: impl FnOnce((Index, u64)) -> Result<()>) -> Result<()> {
        let _writing = self.write.lock();
        let (now, on_disk) = {
            let committed = self.state.lock();
            ((committed.next, committed.generation), committed.on_disk)
        };
        if on_disk != now {
            store(now)?;
            self.state.lock().on_disk = now;
        }
        Ok(())
    }

    /// Set the commit to `id`, below the one in memory or not, writing it
    /// through `store` first if the file holds another.
    pub(super) fn reset(
        &self,
        id: (Index, u64),
        store: impl FnOnce((Index, u64)) -> Result<()>,
    ) -> Result<()> {
        let _writing = self.write.lock();
        if self.state.lock().on_disk != id {
            store(id)?;
        }
        let mut committed = self.state.lock();
        committed.on_disk = id;
        (committed.next, committed.generation) = id;
        Ok(())
    }

    /// Note a write that the interval held back has landed.
    pub(super) fn saved_now(&self) {
        self.state.lock().saved_at = Some(tokio::time::Instant::now());
    }

    /// Arm the trailing write. False when one is armed already.
    pub(super) fn arm_trailing(&self) -> bool {
        !self.trailing.swap(true, Ordering::AcqRel)
    }

    /// Disarm it, before the write, so a commit that lands during the write
    /// arms another.
    pub(super) fn disarm_trailing(&self) {
        self.trailing.store(false, Ordering::Release);
    }

    /// Whether the file holds the id in memory.
    #[cfg(test)]
    pub(super) fn is_written(&self) -> bool {
        let committed = self.state.lock();
        committed.on_disk == (committed.next, committed.generation)
    }

    /// Move the commit in memory and leave the file.
    #[cfg(test)]
    pub(super) fn move_next(&self, next: Index) {
        self.state.lock().next = next;
    }
}

impl FrameStore {
    /// One past the committed index.
    pub fn committed_next_index(&self) -> Index {
        RaftStore::committed(self).0
    }

    /// The offset after the last committed entry: what a reader may be
    /// served through.
    pub fn committed_offset(&self) -> Offset {
        self.inner.next_offset_at(self.committed_next_index())
    }

    /// Wait until the commit file holds the id in memory: `save_committed`
    /// writes it behind the call. Panics after ten seconds of wall time
    /// (paused test time would race past a write on the blocking pool), so
    /// a write that never comes fails the test.
    #[cfg(test)]
    pub(crate) async fn commit_written(&self) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !self.inner.committed.is_written() {
            assert!(
                std::time::Instant::now() < deadline,
                "{}: the commit was never written",
                self.inner.label
            );
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    /// Move the commit (one past the committed index) in memory and leave
    /// what is saved, which nothing outside a test can do.
    #[cfg(test)]
    pub(crate) fn move_commit_offset_for_tests(&self, next: Index) {
        self.inner.committed.move_next(next);
    }

    /// One past the committed index the commit file holds: what a restart
    /// reads back. At or below [`Self::committed_next_index`], which is
    /// saved behind the caller.
    pub fn saved_committed_next_index(&self) -> Index {
        self.inner.committed.saved_next_index()
    }

    /// The offset form of [`Self::saved_committed_next_index`].
    pub fn saved_committed_offset(&self) -> Offset {
        self.inner.next_offset_at(self.saved_committed_next_index())
    }

    /// Every entry below this index survives a crash.
    pub fn durable_next_index(&self) -> Index {
        self.inner.durable.through()
    }

    /// Everything below this offset survives a crash.
    pub fn durable_offset(&self) -> Offset {
        self.inner.next_offset_at(self.durable_next_index())
    }
}

impl Inner {
    /// Write the commit id as it stands, if the file holds another.
    pub(super) fn persist_commit(&self) -> Result<()> {
        self.committed.persist(|(next, generation)| {
            self.poison_on_sync_failure(
                "the commit file",
                store_committed(&self.dir, next, generation),
            )
        })
    }

    pub(super) fn synced_now(&self, target: Index) -> Option<Result<()>> {
        if self.durable.covers(target) {
            return Some(Ok(()));
        }
        self.check_usable().err().map(Err)
    }
}

impl FrameStore {
    /// Write the commit file on the blocking pool, behind the caller.
    /// openraft awaits `save_committed` before it applies, so a slow or
    /// failing write there would hold back an entry a majority already
    /// holds, and a failed one would stop the group before it answers. A
    /// failed flush poisons the log from here instead.
    pub(super) fn write_commit_now(&self) {
        let inner = Arc::downgrade(&self.inner);
        drop(felix_common::blocking::spawn(move || {
            let Some(inner) = inner.upgrade() else {
                return;
            };
            if let Ok(_fence) = inner.fenced() {
                let _ = inner.persist_commit();
            }
        }));
    }

    /// A commit the interval held back is written once it passes, so a
    /// group that goes quiet leaves the file at its last commit.
    pub(super) fn write_commit_later(&self) {
        if !self.inner.committed.arm_trailing() {
            return;
        }
        let inner = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            tokio::time::sleep(COMMIT_PERSIST_INTERVAL).await;
            let Some(inner) = inner.upgrade() else {
                return;
            };
            inner.committed.disarm_trailing();
            let store = FrameStore { inner };
            let _ = store
                .blocking(|inner| {
                    let _fence = inner.fenced()?;
                    inner.persist_commit()?;
                    inner.committed.saved_now();
                    Ok(())
                })
                .await;
        });
    }

    /// Wait for a sync someone else starts.
    pub(super) async fn wait_durable(&self, target: Index) -> Result<()> {
        self.inner.durable.wait_for(target).await;
        self.inner.synced_now(target).unwrap_or(Ok(()))
    }
}

/// Save `next`, one past the committed index, and its generation as
/// `dir`'s commit id, whether or not a store has the directory open.
pub(crate) fn store_committed(dir: &Path, next: Index, generation: u64) -> Result<()> {
    let body = [next.get().to_be_bytes(), generation.to_be_bytes()].concat();
    let crc = crate::segment::format::crc32(&[&body]);
    crate::state_file::store(dir, COMMITTED_FILE, &[&body, &crc.to_be_bytes()])
        .map_err(StorageError::Io)
}

/// The commit id `dir` saved, as written, read without opening the log:
/// zeros when it saved none. A file that does not decode is an error.
pub(crate) fn saved_committed(dir: &Path) -> Result<(Index, u64)> {
    let Some(bytes) = crate::state_file::load(dir, COMMITTED_FILE)? else {
        return Ok((Index::ZERO, 0));
    };
    let damaged = || {
        StorageError::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} in {} does not decode", COMMITTED_FILE, dir.display()),
        ))
    };
    let (body, crc) = bytes.split_at_checked(16).ok_or_else(damaged)?;
    if crc.len() != 4 || crate::segment::format::crc32(&[body]).to_be_bytes() != crc {
        return Err(damaged());
    }
    let next = u64::from_be_bytes(body[..8].try_into().expect("eight bytes"));
    let generation = u64::from_be_bytes(body[8..].try_into().expect("eight bytes"));
    Ok((Index::new(next), generation))
}

/// The saved commit id, checked against `log`: lowered to the log's end when
/// a crash took entries it named, dropped when its entry is of another
/// generation. A file that does not decode fails the open.
///
/// One at or below the purged id is kept as saved. Only committed entries
/// are purged, so it is true, and a re-form start saves it there for the
/// vouch rule (#2640): held as 0 in memory, the next save could write a
/// lower commit over it.
pub(super) fn load_committed(dir: &Path, log: &FrameLog) -> Result<(Index, u64)> {
    let (next, generation) = saved_committed(dir)?;
    if let Some(index) = next.prev()
        && purged::load(dir)?.is_some_and(|purged| index <= purged.index)
    {
        return Ok((next, generation));
    }
    let Some(last) = log.last_held() else {
        return Ok((Index::ZERO, 0));
    };
    let (next, generation) = if next > last.index.next() {
        (last.index.next(), last.generation)
    } else {
        (next, generation)
    };
    let Some(index) = next.prev() else {
        return Ok((Index::ZERO, 0));
    };
    let held = if index < log.oldest_index() {
        None
    } else {
        log.read_held(index, index.next())?
            .first()
            .map(|frame| frame.generation)
    };
    Ok(match held {
        Some(held) if held == generation => (next, generation),
        _ => (Index::ZERO, 0),
    })
}

#[cfg(test)]
mod tests;
