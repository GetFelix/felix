//! The durable and committed watermarks of a [`FrameStore`], and the
//! commit file the committed one is saved in.

use super::*;

/// The file the commit id is kept in.
pub(crate) const COMMITTED_FILE: &str = "raft-committed";

/// Everything below `through` is on disk. `stopped` is set once the log is
/// poisoned or closed, so waiters stop waiting.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Durable {
    pub(super) through: Offset,
    pub(super) stopped: bool,
    /// [`Inner::bytes_written`] as of the last sync that raised `through`.
    pub(super) bytes: u64,
}

#[derive(Debug, Default)]
pub(super) struct Committed {
    /// One past the committed index, and its generation.
    pub(super) offset: Offset,
    pub(super) generation: u64,
    /// When the id was last written to disk.
    pub(super) saved_at: Option<tokio::time::Instant>,
    /// What was last written.
    pub(super) on_disk: (Offset, u64),
}

impl FrameStore {
    /// One past the committed index.
    pub fn committed_next_index(&self) -> u64 {
        RaftStore::committed(self).0
    }

    /// The offset after the last committed entry: what a reader may be
    /// served through.
    pub fn committed_offset(&self) -> Offset {
        self.inner.next_offset_at(self.committed_next_index())
    }
}

impl FrameStore {
    /// Wait until the commit file holds the id in memory: `save_committed`
    /// writes it behind the call. Panics after ten seconds of wall time
    /// (paused test time would race past a write on the blocking pool), so
    /// a write that never comes fails the test.
    #[cfg(test)]
    pub(crate) async fn commit_written(&self) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            {
                let committed = self.inner.committed.lock();
                if committed.on_disk == (committed.offset, committed.generation) {
                    return;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "{}: the commit was never written",
                self.inner.label
            );
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    /// Move the commit offset in memory and leave what is saved, which
    /// nothing outside a test can do.
    #[cfg(test)]
    pub(crate) fn move_commit_offset_for_tests(&self, offset: Offset) {
        self.inner.committed.lock().offset = offset;
    }

    /// One past the committed index the commit file holds: what a restart
    /// reads back. At or below [`Self::committed_next_index`], which is
    /// saved behind the caller.
    pub fn saved_committed_next_index(&self) -> u64 {
        let committed = self.inner.committed.lock();
        committed.on_disk.0.min(committed.offset)
    }

    /// The offset form of [`Self::saved_committed_next_index`].
    pub fn saved_committed_offset(&self) -> Offset {
        self.inner.next_offset_at(self.saved_committed_next_index())
    }

    /// Every entry below this index survives a crash.
    pub fn durable_next_index(&self) -> u64 {
        self.inner.durable.borrow().through
    }

    /// Everything below this offset survives a crash.
    pub fn durable_offset(&self) -> Offset {
        self.inner.next_offset_at(self.durable_next_index())
    }
}

impl Inner {
    /// Write the commit id as it stands, if the file holds another.
    pub(super) fn persist_commit(&self) -> Result<()> {
        let _writing = self.commit_write.lock();
        let (now, on_disk) = {
            let committed = self.committed.lock();
            ((committed.offset, committed.generation), committed.on_disk)
        };
        if on_disk != now {
            self.poison_on_sync_failure(
                "the commit file",
                store_committed(&self.dir, now.0, now.1),
            )?;
            self.committed.lock().on_disk = now;
        }
        Ok(())
    }

    pub(super) fn synced_now(&self, target: Offset) -> Option<Result<()>> {
        if self.durable.borrow().through >= target {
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
        if self.inner.commit_trailing.swap(true, Ordering::AcqRel) {
            return;
        }
        let inner = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            tokio::time::sleep(COMMIT_PERSIST_INTERVAL).await;
            let Some(inner) = inner.upgrade() else {
                return;
            };
            // Before the write, so a commit that lands during it schedules
            // another.
            inner.commit_trailing.store(false, Ordering::Release);
            let store = FrameStore { inner };
            let _ = store
                .blocking(|inner| {
                    let _fence = inner.fenced()?;
                    inner.persist_commit()?;
                    inner.committed.lock().saved_at = Some(tokio::time::Instant::now());
                    Ok(())
                })
                .await;
        });
    }

    /// Wait for a sync someone else starts.
    pub(super) async fn wait_durable(&self, target: Offset) -> Result<()> {
        let mut durable = self.inner.durable.subscribe();
        let _ = durable
            .wait_for(|durable| durable.through >= target || durable.stopped)
            .await;
        self.inner.synced_now(target).unwrap_or(Ok(()))
    }
}

#[cfg(test)]
impl FrameStore {
    pub(crate) fn durable_through(&self) -> Offset {
        self.inner.durable.borrow().through
    }
}

/// Save `offset` and its generation as `dir`'s commit id, whether or not a
/// store has the directory open.
pub(crate) fn store_committed(dir: &Path, offset: Offset, generation: u64) -> Result<()> {
    let body = [offset.to_be_bytes(), generation.to_be_bytes()].concat();
    let crc = crate::segment::format::crc32(&[&body]);
    crate::state_file::store(dir, COMMITTED_FILE, &[&body, &crc.to_be_bytes()])
        .map_err(StorageError::Io)
}

/// The commit id `dir` saved, as written, read without opening the log:
/// zeros when it saved none. A file that does not decode is an error.
pub(crate) fn saved_committed(dir: &Path) -> Result<(Offset, u64)> {
    let Some(bytes) = crate::state_file::load(dir, COMMITTED_FILE)? else {
        return Ok((0, 0));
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
    let offset = u64::from_be_bytes(body[..8].try_into().expect("eight bytes"));
    let generation = u64::from_be_bytes(body[8..].try_into().expect("eight bytes"));
    Ok((offset, generation))
}

/// The saved commit id, checked against `log`: lowered to the log's end when
/// a crash took entries it named, dropped when its entry is of another
/// generation. A file that does not decode fails the open.
///
/// One at or below the purged id is kept as saved. Only committed entries
/// are purged, so it is true, and a re-form start saves it there for the
/// vouch rule (#2640): held as 0 in memory, the next save could write a
/// lower commit over it.
pub(super) fn load_committed(dir: &Path, log: &FrameLog) -> Result<(Offset, u64)> {
    let (offset, generation) = saved_committed(dir)?;
    if let Some(index) = offset.checked_sub(1)
        && purged::load(dir)?.is_some_and(|purged| index <= purged.index)
    {
        return Ok((offset, generation));
    }
    let Some(last) = log.last_held() else {
        return Ok((0, 0));
    };
    let (offset, generation) = if offset > last.index + 1 {
        (last.index + 1, last.generation)
    } else {
        (offset, generation)
    };
    let Some(index) = offset.checked_sub(1) else {
        return Ok((0, 0));
    };
    let held = if index < log.oldest_index() {
        None
    } else {
        log.read_held(index, index + 1)?
            .first()
            .map(|frame| frame.generation)
    };
    Ok(match held {
        Some(held) if held == generation => (offset, generation),
        _ => (0, 0),
    })
}
