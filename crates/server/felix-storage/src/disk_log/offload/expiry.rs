//! Deleting copies past `LogConfig::offload_retention`.
//!
//! The copies are the longer-lived history, so nothing here runs unless that
//! bound is set, and a copy whose segment is still local is never chosen. The
//! order, each step durable before the next:
//!
//! 1. every chosen object is checked to be there, and a witness is written
//!    beside the first: a file holding the same bytes as step 2's;
//! 2. `offload.removing` names the copies;
//! 3. the manifest stops naming them, so no reader is sent to them;
//! 4. the objects are deleted;
//! 5. `offload.removing` goes, then the witness.
//!
//! A pass finishes what an earlier one left before it starts anything. The
//! witness is how it tells an object an earlier pass deleted from an archive
//! that is not mounted: without a matching one it deletes and clears nothing.
//! `docs/durable-storage.md`, "Expiring copies", lists every crash point.

use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

use super::manifest::{self, Manifest, ManifestEntry};
#[cfg(test)]
use super::test_hooks::Stop;
use super::{Offloader, archive_sync, check_archive, key_path};
use crate::disk_log::{LogInner, now_micros};
use crate::log::{Offset, Retention};
use crate::{Result, StorageError, metrics_names};

/// Where the witness of deleting `removing` goes. Beside the first copy and
/// named after it, so it stays findable when the node id changes and is the
/// shard's own in a shared archive.
pub(super) fn witness_key(removing: &Manifest) -> Option<String> {
    let first = removing.entries().first()?;
    Some(format!("{}.removing", first.key))
}

/// The oldest copies past `bounds`, stopping at the first that is within them
/// or whose segment the log, which starts at `base`, still holds.
fn past_bounds(
    manifest: &Manifest,
    bounds: Retention,
    base: Offset,
    now_micros: u64,
) -> Vec<ManifestEntry> {
    let max_age = bounds
        .age
        .map(|age| u64::try_from(age.as_micros()).unwrap_or(u64::MAX));
    let mut total: u64 = manifest
        .entries()
        .iter()
        .map(|entry| entry.size_bytes)
        .sum();
    manifest
        .entries()
        .iter()
        .take_while(|entry| {
            let over = bounds.bytes.is_some_and(|max| total > max);
            // 0 is a timestamp the upload could not read.
            let old = entry.newest_timestamp_micros != 0
                && max_age.is_some_and(|max| {
                    now_micros.saturating_sub(entry.newest_timestamp_micros) > max
                });
            total = total.saturating_sub(entry.size_bytes);
            entry.last_offset < base && (over || old)
        })
        .cloned()
        .collect()
}

impl LogInner {
    /// Finish an unfinished deletion of copies, then delete the copies past
    /// the offload bounds. On a blocking thread.
    pub(in crate::disk_log) fn expire_copies(&self) -> Result<()> {
        let Some(offloader) = &self.offloader else {
            return Ok(());
        };
        let _one_at_a_time = offloader.expiring.lock();
        self.finish_removing(offloader)?;
        if self.start_removing(offloader)? {
            self.finish_removing(offloader)?;
        }
        Ok(())
    }

    /// Steps 1 to 3. False when there is nothing to delete.
    fn start_removing(&self, offloader: &Offloader) -> Result<bool> {
        let bounds = self.config.offload_retention;
        if !bounds.is_set() {
            return Ok(false);
        }
        let chosen = {
            let manifest = self.manifest.lock();
            // A head removal that failed can leave a segment below the base
            // on disk, whose copy must stay recorded.
            self.check_healthy()?;
            let base = self.segments.read().base_offset();
            past_bounds(&manifest, bounds, base, now_micros())
        };
        if chosen.is_empty() {
            return Ok(false);
        }
        // Outside the manifest lock, which a truncation waits for: the
        // archive may be slow.
        let removing = Manifest::removing(offloader.present_prefix(chosen)?);
        offloader.write_witness(&removing)?;
        #[cfg(test)]
        offloader.faults.stop(Stop::Witnessed)?;

        let mut manifest = self.manifest.lock();
        self.check_healthy()?;
        // A truncation or a reset since. The next pass chooses again.
        if !removing
            .entries()
            .iter()
            .all(|entry| manifest.entries().contains(entry))
        {
            return Ok(false);
        }
        manifest::store_removing(&self.dir, &removing)?;
        #[cfg(test)]
        offloader.faults.stop(Stop::Intended)?;
        let mut next = manifest.clone();
        next.forget_all_of(&removing);
        manifest::store(&self.dir, &next)?;
        *manifest = next;
        #[cfg(test)]
        offloader.faults.stop(Stop::Dropped)?;
        Ok(true)
    }

    /// Steps 4 and 5, for the deletion `offload.removing` names, if any.
    fn finish_removing(&self, offloader: &Offloader) -> Result<()> {
        let Some(removing) = manifest::load_removing(&self.dir)? else {
            return Ok(());
        };
        let dropped: Vec<&ManifestEntry> = {
            let manifest = self.manifest.lock();
            self.check_healthy()?;
            let dropped: Vec<_> = removing
                .entries()
                .iter()
                .filter(|entry| !manifest.names(&entry.key))
                .collect();
            if dropped.len() < removing.entries().len() {
                // Step 3 never happened, or failed and left either manifest on
                // disk. The entries are the log's again, on disk too before
                // `offload.removing` stops naming them. Named as a change, so
                // a census that read the manifest before this reads it again.
                let _change = crate::encryption::census::Change::begin([&self.dir]);
                manifest::store(&self.dir, &manifest)?;
                if dropped.is_empty() {
                    return self.clear_removing();
                }
            }
            dropped
        };
        offloader.check_witness(&removing)?;
        let mut parents = BTreeSet::new();
        let mut bytes = 0;
        for entry in &dropped {
            if offloader.halted.load(Ordering::Acquire) {
                return Ok(());
            }
            let path = offloader.path_of(&entry.key)?;
            match crate::fs::remove_file(&path) {
                Ok(()) => {}
                // An earlier pass deleted it: it was there at step 1.
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(StorageError::Io(err)),
            }
            parents.extend(path.parent().map(Path::to_path_buf));
            bytes += entry.size_bytes;
            #[cfg(test)]
            offloader.faults.stop(Stop::ObjectDeleted)?;
        }
        archive_sync(&offloader.root, || {
            for parent in &parents {
                crate::io::sync_dir(parent).map_err(StorageError::Io)?;
            }
            Ok(())
        })?;
        // Again: an archive unmounted meanwhile answers "not found" as well.
        offloader.check_witness(&removing)?;
        #[cfg(test)]
        offloader.faults.stop(Stop::AllDeleted)?;
        {
            let _manifest = self.manifest.lock();
            self.clear_removing()?;
        }
        #[cfg(test)]
        offloader.faults.stop(Stop::Cleared)?;
        // Harmless when it stays: nothing local names it, and a later
        // deletion writes its own.
        if let Some(witness) = witness_key(&removing) {
            let _ = crate::fs::remove_file(offloader.path_of(&witness)?);
        }
        metrics::counter!(metrics_names::OFFLOAD_EXPIRED_SEGMENTS_TOTAL)
            .increment(dropped.len() as u64);
        metrics::counter!(metrics_names::OFFLOAD_EXPIRED_BYTES_TOTAL).increment(bytes);
        tracing::info!(
            shard = %self.label,
            segments = dropped.len(),
            bytes,
            "deleted offloaded copies past their retention"
        );
        Ok(())
    }

    /// Remove `offload.removing`, durably. Called holding the manifest lock.
    fn clear_removing(&self) -> Result<()> {
        {
            // Not once the log is closed: the directory may already be
            // another log's.
            let segments = self.segments.read();
            segments.check_open()?;
            crate::fs::remove_file(self.dir.join(manifest::REMOVING_FILE_NAME))
                .map_err(StorageError::Io)?;
        }
        crate::io::sync_dir(&self.dir).map_err(StorageError::Io)
    }
}

impl Offloader {
    fn path_of(&self, key: &str) -> Result<PathBuf> {
        key_path(&self.root, key).ok_or_else(|| {
            StorageError::Io(std::io::Error::new(
                ErrorKind::InvalidData,
                format!("offloaded copy {key:?} is not a path inside the archive"),
            ))
        })
    }

    /// The leading run of `chosen` whose objects are there. A missing one
    /// keeps its entry, and every one after it: an archive that is not
    /// mounted looks the same as one whose copies are gone.
    fn present_prefix(&self, mut chosen: Vec<ManifestEntry>) -> Result<Vec<ManifestEntry>> {
        check_archive(&self.root)?;
        for at in 0..chosen.len() {
            match crate::fs::metadata(self.path_of(&chosen[at].key)?) {
                Ok(_) => {}
                Err(err) if err.kind() == ErrorKind::NotFound && at > 0 => {
                    chosen.truncate(at);
                    break;
                }
                Err(err) if err.kind() == ErrorKind::NotFound => {
                    return Err(StorageError::Io(std::io::Error::new(
                        ErrorKind::NotFound,
                        format!(
                            "offloaded copy {} is past its retention but is not in the archive \
                             {}; its entry stays until the copy is back (is the archive mounted?)",
                            chosen[at].key,
                            self.root.display()
                        ),
                    )));
                }
                Err(err) => return Err(StorageError::Io(err)),
            }
        }
        Ok(chosen)
    }

    fn write_witness(&self, removing: &Manifest) -> Result<()> {
        let Some(key) = witness_key(removing) else {
            return Ok(());
        };
        let path = self.path_of(&key)?;
        archive_sync(&self.root, || {
            {
                let file = crate::fs::File::create(&path).map_err(StorageError::Io)?;
                crate::io::write_all(&file, &removing.encode()).map_err(StorageError::Io)?;
                crate::io::sync_all(&file).map_err(StorageError::Io)?;
            }
            match path.parent() {
                Some(parent) => crate::io::sync_dir(parent).map_err(StorageError::Io),
                None => Ok(()),
            }
        })
    }

    /// Fails unless the archive holds the witness of deleting `removing`,
    /// which proves it is the one the copies were in.
    fn check_witness(&self, removing: &Manifest) -> Result<()> {
        check_archive(&self.root)?;
        let Some(key) = witness_key(removing) else {
            return Ok(());
        };
        match crate::fs::read(self.path_of(&key)?) {
            Ok(bytes) if bytes == removing.encode() => Ok(()),
            Err(err) if err.kind() != ErrorKind::NotFound => Err(StorageError::Io(err)),
            _ => Err(StorageError::Io(std::io::Error::new(
                ErrorKind::NotFound,
                format!(
                    "a deletion of offloaded copies is unfinished and {} does not hold its \
                     record {key}; nothing is deleted until it does (is the archive mounted?)",
                    self.root.display()
                ),
            ))),
        }
    }
}
