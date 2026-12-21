//! Copying sealed segments to an object store.
//!
//! A pass runs on the retention timer, before retention. For each sealed
//! segment without a recorded copy, oldest first, it:
//!
//! 1. uploads the segment's valid bytes, computing their CRC-32 as it goes;
//! 2. makes the object durable and reads it back, checking size and CRC;
//! 3. records it in the shard's manifest, fsynced.
//!
//! Retention then deletes only segments the manifest records. That order is
//! the whole safety argument: a crash at any point leaves the local segment,
//! or a recorded and verified copy, and usually both. The object is written
//! under a key no recorded copy uses, so a recorded copy is never rewritten.
//! Keys start with the node id, which keeps that true when several brokers
//! share one archive.
//!
//! The store is opened by the first pass, not by `DiskLog::open`, so a
//! missing or read-only archive never stops a log from serving. While passes
//! keep failing, nothing un-copied is deleted and the local disk grows; the
//! failures and the bytes retention is holding are reported (see `Health`).
//!
//! Reads do not use the copies yet; below the local head they still report
//! `Trimmed`.
//!
//! A copy outlives its local segment, for good unless
//! `LogConfig::offload_retention` bounds the copies too (see `expiry`).

mod expiry;
pub(crate) mod manifest;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStoreExt, WriteMultipart};
use parking_lot::Mutex;

use self::manifest::{ManifestEntry, UploadedUnder};
use super::segments::SealedLocator;
use super::{DiskLog, LogInner};
use crate::log::{OffloadTarget, SegmentDescriptor};
use crate::{Result, StorageError, metrics_names};

pub(crate) use self::manifest::Manifest;

/// Bytes read from the segment, and from the copy, per step. Bounds a pass's
/// memory to a few of these whatever the segment size.
const CHUNK_BYTES: usize = 8 * 1024 * 1024;
/// Parts in flight at once during an upload.
const UPLOAD_CONCURRENCY: usize = 2;
/// How often a lasting failure is logged: first at once, then backing off
/// to this cap, so an outage stays visible without flooding the log.
const FIRST_REPORT_AFTER: Duration = Duration::from_secs(30);
const MAX_REPORT_INTERVAL: Duration = Duration::from_secs(15 * 60);

/// Where one log's segments are copied.
pub(super) struct Offloader {
    /// Opened by a pass, and dropped after a failed one so the next pass
    /// creates the directory again if the mount came back empty.
    store: Mutex<Option<Arc<LocalFileSystem>>>,
    root: PathBuf,
    /// `<node>/<shard directory name>`, which every key starts with. The
    /// shard's name is unique under one storage root but not across nodes:
    /// replicas of a shard share it, so the node keeps their copies apart.
    prefix: String,
    /// Set when the log stops, so a pass ends between segments instead of
    /// holding shutdown up for the rest of its uploads.
    halted: AtomicBool,
    pub(super) health: Mutex<Health>,
    /// Held while copies are being deleted: one deletion at a time owns the
    /// shard's `offload.removing`.
    expiring: Mutex<()>,
    #[cfg(test)]
    pub(super) faults: test_hooks::Faults,
}

/// Whether passes are failing, and what that is costing on local disk.
#[derive(Debug, Default)]
pub(super) struct Health {
    /// Failed passes since the last one that succeeded.
    pub(super) consecutive_failures: u64,
    /// Bytes retention would delete but keeps because they have no recorded
    /// copy. This log's share of `OFFLOAD_HELD_BYTES`.
    pub(super) held_bytes: u64,
    next_report: Option<Instant>,
    report_interval: Duration,
    /// The last pass's failure was logged, so the retention after it
    /// reports what is being held too.
    reported: bool,
}

impl Health {
    /// Whether a lasting problem is due another log line, backing off from
    /// `FIRST_REPORT_AFTER` to `MAX_REPORT_INTERVAL`.
    fn report_due(&mut self, now: Instant) -> bool {
        if self.next_report.is_some_and(|at| now < at) {
            return false;
        }
        self.report_interval = if self.next_report.is_none() {
            FIRST_REPORT_AFTER
        } else {
            (self.report_interval * 2).min(MAX_REPORT_INTERVAL)
        };
        self.next_report = Some(now + self.report_interval);
        true
    }
}

impl std::fmt::Debug for Offloader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Offloader")
            .field("root", &self.root)
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

/// What one offload pass did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct OffloadOutcome {
    pub(super) segments: usize,
    pub(super) bytes: u64,
}

impl Offloader {
    pub(super) fn open(target: &OffloadTarget, shard_dir: &Path) -> Result<Self> {
        let OffloadTarget::LocalDir { dir: root, node } = target;
        let shard = shard_dir
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .ok_or(StorageError::InvalidConfig(
                "an offloaded log's directory must have a name",
            ))?;
        let prefix = format!("{node}/{shard}");
        Ok(Self {
            store: Mutex::new(None),
            root: root.clone(),
            prefix,
            halted: AtomicBool::new(false),
            health: Mutex::new(Health::default()),
            expiring: Mutex::new(()),
            #[cfg(test)]
            faults: test_hooks::Faults::default(),
        })
    }

    pub(super) fn halt(&self) {
        self.halted.store(true, Ordering::Release);
    }

    /// The store, opening it (and creating its directory) if no pass has
    /// yet, or the last one failed.
    async fn store(&self) -> Result<Arc<LocalFileSystem>> {
        if let Some(store) = self.store.lock().as_ref() {
            return Ok(Arc::clone(store));
        }
        let root = self.root.clone();
        #[cfg(test)]
        let injected = self.faults.take_store_sync_failure();
        #[cfg(not(test))]
        let injected = false;
        let store = blocking(move || {
            // A retry would find the root there and sync its parent again,
            // which proves nothing after a failed sync.
            archive_sync(&root, || {
                crate::io::create_dir_all_durable(&root)?;
                if injected {
                    return Err(StorageError::SyncFailed("injected".to_string()));
                }
                Ok(())
            })?;
            LocalFileSystem::new_with_prefix(&root).map_err(object_error)
        })
        .await?;
        let store = Arc::new(store);
        *self.store.lock() = Some(Arc::clone(&store));
        Ok(store)
    }

    /// Count a pass's result and log a change, or a lasting failure on a
    /// backoff.
    fn note_pass(&self, label: &str, result: &Result<OffloadOutcome>) {
        let mut health = self.health.lock();
        match result {
            Ok(_) => {
                if health.consecutive_failures > 0 {
                    metrics::gauge!(metrics_names::OFFLOAD_FAILING_LOGS).decrement(1.0);
                    tracing::info!(
                        shard = %label,
                        failed_passes = health.consecutive_failures,
                        archive = %self.root.display(),
                        "offload is copying again"
                    );
                }
                health.consecutive_failures = 0;
                health.next_report = None;
                health.reported = false;
            }
            Err(err) => {
                *self.store.lock() = None;
                metrics::counter!(metrics_names::OFFLOAD_FAILURES_TOTAL).increment(1);
                if health.consecutive_failures == 0 {
                    metrics::gauge!(metrics_names::OFFLOAD_FAILING_LOGS).increment(1.0);
                }
                health.consecutive_failures += 1;
                health.reported = health.report_due(Instant::now());
                if health.reported {
                    tracing::warn!(
                        shard = %label,
                        error = %err,
                        failed_passes = health.consecutive_failures,
                        archive = %self.root.display(),
                        "offload pass failed; un-copied segments stay on local disk until it succeeds"
                    );
                }
            }
        }
    }

    /// Record how many bytes retention kept for want of a copy, and say so
    /// loudly while it is keeping any.
    pub(super) fn note_held(&self, label: &str, segments: usize, bytes: u64) {
        let mut health = self.health.lock();
        let delta = bytes as f64 - health.held_bytes as f64;
        if delta != 0.0 {
            metrics::gauge!(metrics_names::OFFLOAD_HELD_BYTES).increment(delta);
        }
        health.held_bytes = bytes;
        // A failing pass logs its own error on the same backoff; this line
        // adds what the outage is costing.
        if bytes > 0 && std::mem::take(&mut health.reported) {
            tracing::error!(
                shard = %label,
                held_segments = segments,
                held_bytes = bytes,
                failed_passes = health.consecutive_failures,
                archive = %self.root.display(),
                "retention is keeping segments past their bound until offload can copy them; local disk will keep growing"
            );
        }
    }

    fn key_for(&self, descriptor: &SegmentDescriptor) -> String {
        format!(
            "{}/{:020}-{:020}.segment",
            self.prefix, descriptor.base_offset, descriptor.id
        )
    }

    /// Copy one sealed segment and verify the copy. Returns the entry to
    /// record; recording it is the caller's job.
    async fn copy(
        &self,
        store: &LocalFileSystem,
        locator: &SealedLocator,
        label: &str,
        uploaded_under: UploadedUnder,
    ) -> Result<ManifestEntry> {
        let descriptor = locator.descriptor().clone();
        let key = self.key_for(&descriptor);
        let location = ObjectPath::from(key.as_str());

        let (oldest, newest) = {
            let locator = locator.clone();
            let label = label.to_string();
            blocking(move || {
                let files = super::sealed::SealedFiles::new(1);
                Ok((
                    locator.oldest_timestamp(&label)?,
                    locator.newest_timestamp(&files, &label)?,
                ))
            })
            .await?
        };

        // Any object already at this key is not recorded (only unrecorded
        // segments are copied), so replacing it loses nothing. It is a copy
        // a crash interrupted, or one of a segment a truncation since cut.
        let file = Arc::new(crate::fs::File::open(locator.path())?);
        let upload = store.put_multipart(&location).await.map_err(object_error)?;
        let mut writer = WriteMultipart::new_with_chunk_size(upload, CHUNK_BYTES);
        let mut hasher = crc32fast::Hasher::new();
        let mut position = 0u64;
        while position < descriptor.size_bytes {
            let want = (descriptor.size_bytes - position).min(CHUNK_BYTES as u64) as usize;
            let chunk = {
                let file = Arc::clone(&file);
                blocking(move || {
                    let mut buf = vec![0u8; want];
                    let mut filled = 0;
                    while filled < want {
                        let read = crate::io::read_at(
                            &file,
                            &mut buf[filled..],
                            position + filled as u64,
                        )?;
                        if read == 0 {
                            return Err(StorageError::Io(std::io::Error::new(
                                std::io::ErrorKind::UnexpectedEof,
                                "segment is shorter than its descriptor",
                            )));
                        }
                        filled += read;
                    }
                    Ok(bytes::Bytes::from(buf))
                })
                .await
            };
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(err) => {
                    let _ = writer.abort().await;
                    return Err(err);
                }
            };
            hasher.update(&chunk);
            position += chunk.len() as u64;
            writer
                .wait_for_capacity(UPLOAD_CONCURRENCY)
                .await
                .map_err(object_error)?;
            writer.put(chunk);
        }
        writer.finish().await.map_err(object_error)?;
        let checksum = hasher.finalize();

        self.make_durable(store, &location).await?;
        #[cfg(test)]
        self.faults
            .after_upload(&store.path_to_filesystem(&location).map_err(object_error)?)?;
        self.verify(store, &location, descriptor.size_bytes, checksum)
            .await?;

        Ok(ManifestEntry {
            segment_id: descriptor.id,
            base_offset: descriptor.base_offset,
            last_offset: descriptor.last_offset,
            size_bytes: descriptor.size_bytes,
            checksum,
            oldest_timestamp_micros: oldest.unwrap_or(0),
            newest_timestamp_micros: newest.unwrap_or(0),
            key,
            uploaded_under,
        })
    }

    /// Flush the object and every directory between it and the root.
    ///
    /// The local backend's own fsync option would do the same, but these go
    /// through `crate::io`, which is what the power-loss tests observe.
    async fn make_durable(&self, store: &LocalFileSystem, location: &ObjectPath) -> Result<()> {
        let path = store.path_to_filesystem(location).map_err(object_error)?;
        let root = self.root.clone();
        #[cfg(test)]
        let injected = self.faults.take_sync_failure();
        #[cfg(not(test))]
        let injected = false;
        blocking(move || {
            stop_archive_on_sync_failure(
                &root,
                (|| {
                    if injected {
                        return Err(StorageError::SyncFailed("injected".to_string()));
                    }
                    crate::io::sync_all(&crate::fs::File::open(&path)?)?;
                    Ok(())
                })(),
            )?;
            // The store resolves its prefix, so `path` may spell the root
            // differently (a symlink, `/var` on macOS). The climb must still
            // stop there, not sync every ancestor.
            let top = std::fs::canonicalize(&root).unwrap_or_else(|_| root.clone());
            archive_sync(&root, || {
                let mut dir = path.parent();
                while let Some(current) = dir {
                    crate::io::sync_dir(current)?;
                    if current == root || current == top {
                        break;
                    }
                    dir = current.parent();
                }
                Ok(())
            })
        })
        .await
    }

    /// Read the copy back and check it is the bytes that were sent.
    async fn verify(
        &self,
        store: &LocalFileSystem,
        location: &ObjectPath,
        size_bytes: u64,
        checksum: u32,
    ) -> Result<()> {
        let meta = store.head(location).await.map_err(object_error)?;
        if meta.size != size_bytes {
            return Err(mismatch(location, "size", size_bytes, meta.size));
        }
        let mut hasher = crc32fast::Hasher::new();
        let mut position = 0u64;
        while position < size_bytes {
            let end = (position + CHUNK_BYTES as u64).min(size_bytes);
            let chunk = store
                .get_range(location, position..end)
                .await
                .map_err(object_error)?;
            if chunk.is_empty() {
                return Err(mismatch(location, "size", size_bytes, position));
            }
            hasher.update(&chunk);
            position += chunk.len() as u64;
        }
        let found = hasher.finalize();
        if found != checksum {
            return Err(mismatch(
                location,
                "checksum",
                u64::from(checksum),
                u64::from(found),
            ));
        }
        Ok(())
    }
}

impl Drop for Offloader {
    /// Take this log's share out of the process-wide gauges.
    fn drop(&mut self) {
        let health = self.health.get_mut();
        if health.consecutive_failures > 0 {
            metrics::gauge!(metrics_names::OFFLOAD_FAILING_LOGS).decrement(1.0);
        }
        if health.held_bytes > 0 {
            metrics::gauge!(metrics_names::OFFLOAD_HELD_BYTES).decrement(health.held_bytes as f64);
        }
    }
}

impl DiskLog {
    /// The tenant key versions this shard's offloaded segments name. Empty
    /// when nothing is offloaded. The census reads the same from the manifest
    /// on disk, open shard or not.
    #[cfg(test)]
    pub(crate) fn offloaded_tenant_keys(&self) -> manifest::OffloadedKeys {
        self.inner.manifest.lock().tenant_keys()
    }
}

impl LogInner {
    /// Copy every sealed segment without a recorded copy, oldest first.
    ///
    /// Stops at the first failure: the segments after it stay local, and
    /// retention deletes oldest first, so nothing behind a failed copy is at
    /// risk. The next pass starts again from there.
    ///
    /// A failure, opening the store included, is counted and logged here and
    /// returned; the next pass retries.
    pub(super) async fn offload_pass(self: &Arc<Self>) -> Result<OffloadOutcome> {
        let Some(offloader) = self.offloader.as_ref() else {
            return Ok(OffloadOutcome::default());
        };
        let result = self.copy_pending(offloader).await;
        offloader.note_pass(&self.label, &result);
        result
    }

    async fn copy_pending(self: &Arc<Self>, offloader: &Offloader) -> Result<OffloadOutcome> {
        let mut outcome = OffloadOutcome::default();
        let (generation, pending) = {
            let inner = Arc::clone(self);
            blocking(move || inner.uncopied()).await?
        };
        if pending.is_empty() {
            return Ok(outcome);
        }
        check_archive(&offloader.root)?;
        let store = offloader.store().await?;
        for locator in pending {
            if offloader.halted.load(Ordering::Acquire) {
                break;
            }
            // Named to the census before the version is read and until the
            // entry lands, so a census never misses it.
            let upload = crate::encryption::census::Upload::begin(&self.dir);
            // Read before the upload: a rewrap racing it can only make this
            // name an older key, which blocks a retire longer, never shorter.
            let uploaded_under = match self.config.keys.as_ref() {
                // Keys that do not rotate have no tenant key to name, but the
                // shard does encrypt, so say it is not known.
                Some(keys) => keys
                    .wrapped_to()
                    .map_or(UploadedUnder::Unknown, UploadedUnder::Tenant),
                None => UploadedUnder::NoTenantKey,
            };
            upload.under(uploaded_under);
            let entry = offloader
                .copy(&store, &locator, &self.label, uploaded_under)
                .await?;
            #[cfg(test)]
            offloader.faults.uploaded(&self.dir);
            #[cfg(test)]
            offloader.faults.stop(test_hooks::Stop::Uploaded)?;
            let recorded = {
                let inner = Arc::clone(self);
                let entry = entry.clone();
                let descriptor = locator.descriptor().clone();
                // Moved in, so a pass cancelled meanwhile cannot end the
                // upload before its entry lands.
                let mut upload = upload;
                blocking(move || {
                    let recorded = inner.record_offload(generation, &descriptor, entry);
                    // Anything but a clean refusal may have changed the file.
                    if !matches!(recorded, Ok(false)) {
                        upload.landed();
                    }
                    recorded
                })
                .await?
            };
            if !recorded {
                // The log changed under the copy. The next pass looks again.
                break;
            }
            #[cfg(test)]
            offloader.faults.stop(test_hooks::Stop::Recorded)?;
            outcome.segments += 1;
            outcome.bytes += entry.size_bytes;
            metrics::counter!(metrics_names::OFFLOAD_SEGMENTS_TOTAL).increment(1);
            metrics::counter!(metrics_names::OFFLOAD_BYTES_TOTAL).increment(entry.size_bytes);
        }
        Ok(outcome)
    }

    /// The sealed segments with no recorded copy, oldest first, and the
    /// generation they were listed at.
    fn uncopied(&self) -> Result<(u64, Vec<SealedLocator>)> {
        let (generation, sealed) = self.segments.read().sealed_locators();
        let manifest = self.manifest.lock();
        let mut pending: Vec<SealedLocator> = sealed
            .into_iter()
            .filter(|locator| {
                let descriptor = locator.descriptor();
                if manifest.records(descriptor) {
                    return false;
                }
                if manifest.overlaps(descriptor.base_offset, descriptor.last_offset) {
                    // A recorded copy of other records at these offsets.
                    // Recording this one too would leave two answers for
                    // one offset, so it stays local until someone looks.
                    tracing::warn!(
                        shard = %self.label,
                        segment = descriptor.id,
                        "offload manifest disagrees with a local segment; not copying it",
                    );
                    return false;
                }
                true
            })
            .collect();
        if let (false, Some(offloader)) = (pending.is_empty(), &self.offloader) {
            // A key an unfinished deletion still holds: that deletion would
            // take a new copy written there. Read under the manifest lock,
            // which the deletion takes to start.
            let removing = match manifest::load_removing(&self.dir) {
                Ok(removing) => removing,
                // Nothing is deleted on the word of a file that does not
                // decode.
                Err(StorageError::Io(err)) if err.kind() == std::io::ErrorKind::InvalidData => None,
                Err(err) => return Err(err),
            };
            if let Some(removing) = removing {
                pending.retain(|locator| !removing.names(&offloader.key_for(locator.descriptor())));
            }
        }
        Ok((generation, pending))
    }

    /// Record a verified copy, unless the segment it was taken from changed.
    ///
    /// Under the manifest lock, which truncation takes before it cuts: a
    /// segment still here at the generation it was copied at has the bytes
    /// that were copied.
    fn record_offload(
        &self,
        generation: u64,
        descriptor: &SegmentDescriptor,
        entry: ManifestEntry,
    ) -> Result<bool> {
        let mut manifest = self.manifest.lock();
        {
            let segments = self.segments.read();
            segments.check_open()?;
            if segments.generation() != generation || !segments.holds_sealed(descriptor) {
                return Ok(false);
            }
        }
        let mut next = manifest.clone();
        next.insert(entry)?;
        manifest::store(&self.dir, &next)?;
        *manifest = next;
        Ok(true)
    }

    /// Drop the manifest's entries at or after `offset`, durably, before a
    /// truncation cuts there. Called holding the manifest lock.
    pub(super) fn forget_offloaded_from(&self, manifest: &mut Manifest, offset: u64) -> Result<()> {
        let mut next = manifest.clone();
        if next.forget_from(offset) {
            manifest::store(&self.dir, &next)?;
            *manifest = next;
        }
        Ok(())
    }

    /// Drop every manifest entry, durably, before a reset discards the log.
    /// Called holding the manifest lock.
    pub(super) fn forget_all_offloaded(&self, manifest: &mut Manifest) -> Result<()> {
        let mut next = manifest.clone();
        if next.clear() {
            manifest::store(&self.dir, &next)?;
            *manifest = next;
        }
        Ok(())
    }
}

/// Delete every copy offloaded from `shard_dir`, for a shard being retired:
/// the copies its manifest records, wherever their keys put them (an earlier
/// node id, or 0.6.0-preview.3's keys without one), and everything under its
/// prefix for this node, recorded or not. Copies already gone are fine, so
/// this is safe to repeat.
///
/// Runs before the shard directory is moved out of service, so a failure
/// keeps the directory and its manifest for the retry.
pub(crate) fn remove_copies(target: &OffloadTarget, shard_dir: &Path) -> Result<()> {
    let OffloadTarget::LocalDir { dir: root, .. } = target;
    archive_sync(root, || remove_copies_from(target, shard_dir))
}

fn remove_copies_from(target: &OffloadTarget, shard_dir: &Path) -> Result<()> {
    let OffloadTarget::LocalDir { dir: root, node } = target;
    let Some(shard) = shard_dir.file_name() else {
        return Ok(());
    };
    // A manifest that does not decode loses only the keys outside the
    // prefix; it must not keep a deleted stream's directory forever. Any
    // other read failure (EIO, EACCES) says nothing about the manifest, so
    // it fails the retire and the retry sees the manifest again.
    let mut keys: Vec<String> = match manifest::load(shard_dir) {
        Ok(manifest) => keys_of(&manifest).collect(),
        Err(StorageError::Io(err)) if err.kind() == std::io::ErrorKind::InvalidData => {
            tracing::warn!(
                dir = %shard_dir.display(),
                error = %err,
                "deleting a retired shard's offloaded copies without its manifest"
            );
            Vec::new()
        }
        Err(err) => return Err(err),
    };
    // Copies whose deletion was under way, and the file it left beside them.
    match manifest::load_removing(shard_dir) {
        Ok(Some(removing)) => {
            keys.extend(keys_of(&removing));
            keys.extend(expiry::witness_key(&removing));
        }
        Ok(None) => {}
        Err(StorageError::Io(err)) if err.kind() == std::io::ErrorKind::InvalidData => {
            tracing::warn!(
                dir = %shard_dir.display(),
                error = %err,
                "deleting a retired shard's offloaded copies without its list of unfinished deletions"
            );
        }
        Err(err) => return Err(err),
    }
    for key in &keys {
        let Some(path) = key_path(root, key) else {
            continue;
        };
        match crate::fs::remove_file(&path) {
            Ok(()) => {
                #[cfg(test)]
                if test_hooks::take_removal_sync_failure() {
                    return Err(StorageError::SyncFailed("injected".to_string()));
                }
                if let Some(parent) = path.parent() {
                    crate::io::sync_dir(parent).map_err(StorageError::Io)?;
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(StorageError::Io(err)),
        }
    }
    let node_dir = root.join(node);
    match crate::fs::remove_dir_all(node_dir.join(shard)) {
        Ok(()) => crate::io::sync_dir(&node_dir).map_err(StorageError::Io)?,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(StorageError::Io(err)),
    }
    Ok(())
}

fn keys_of(manifest: &Manifest) -> impl Iterator<Item = String> + '_ {
    manifest.entries().iter().map(|entry| entry.key.clone())
}

/// Archives a failed sync stopped for the rest of the process. A retry would
/// not make the same change durable: an upload syncs directories created
/// once, and a removal finds the file gone and syncs nothing, so a later
/// sync could succeed without the earlier entry ever reaching the disk. For
/// an upload that would let retention delete the only copy.
static STOPPED_ARCHIVES: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

fn check_archive(root: &Path) -> Result<()> {
    if STOPPED_ARCHIVES
        .lock()
        .iter()
        .any(|stopped| stopped == root)
    {
        return Err(StorageError::SyncFailed(format!(
            "offloading to {} stopped after a failed sync; restart the broker after a reboot",
            root.display()
        )));
    }
    Ok(())
}

/// Run `sync`, which syncs directories in the archive at `root`, under its
/// stop.
///
/// One at a time: shards share the archive's directories, and two syncs of
/// one directory share its writeback error. Without this a shard's sync could
/// report success after another's failed sync dropped its entry but before
/// that failure stopped the archive.
fn archive_sync<T>(root: &Path, sync: impl FnOnce() -> Result<T>) -> Result<T> {
    let _one_at_a_time = ARCHIVE_SYNCS.lock();
    check_archive(root)?;
    stop_archive_on_sync_failure(root, sync())
}

static ARCHIVE_SYNCS: Mutex<()> = Mutex::new(());

fn stop_archive_on_sync_failure<T>(root: &Path, result: Result<T>) -> Result<T> {
    if let Err(err) = &result
        && err.is_sync_failure()
    {
        let mut stopped = STOPPED_ARCHIVES.lock();
        if !stopped.iter().any(|dir| dir == root) {
            tracing::error!(
                archive = %root.display(),
                error = %err,
                "a sync in the offload archive failed; nothing is offloaded to or removed from \
                 it until the broker restarts, after a reboot"
            );
            stopped.push(root.to_path_buf());
        }
    }
    result
}

/// Where the local backend keeps `key` under `root`, or `None` for a key that
/// could name something outside it.
fn key_path(root: &Path, key: &str) -> Option<PathBuf> {
    let mut path = root.to_path_buf();
    for part in key.split('/') {
        if part.is_empty() || part == "." || part == ".." || part.contains('\\') {
            return None;
        }
        path.push(part);
    }
    Some(path)
}

async fn blocking<T, F>(work: F) -> Result<T>
where
    F: FnOnce() -> Result<T> + Send + 'static,
    T: Send + 'static,
{
    felix_common::blocking::spawn(work)
        .await
        .map_err(|err| StorageError::Io(std::io::Error::other(err)))?
}

fn object_error(err: object_store::Error) -> StorageError {
    StorageError::Io(std::io::Error::other(err))
}

fn mismatch(location: &ObjectPath, what: &str, expected: u64, found: u64) -> StorageError {
    StorageError::Io(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        format!("offloaded copy {location} has {what} {found}, expected {expected}"),
    ))
}

#[cfg(test)]
pub(super) mod test_hooks {
    //! Faults for the offload tests: stop a pass at a step, as a crash
    //! would, or damage a copy before it is verified.

    use std::path::Path;

    use parking_lot::Mutex;

    use crate::{Result, StorageError};

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Stop {
        /// The copy is uploaded and verified; the manifest is not written.
        Uploaded,
        /// The manifest records the copy; the local segment is still there.
        Recorded,
        /// Retention unlinked the first recorded segment.
        Unlinked,
        /// The archive holds the witness of a deletion of copies; nothing
        /// local names it yet.
        Witnessed,
        /// `offload.removing` names the copies; the manifest still does too.
        Intended,
        /// The manifest no longer names the copies; every object is there.
        Dropped,
        /// The first object is gone.
        ObjectDeleted,
        /// Every object is gone; `offload.removing` still names them.
        AllDeleted,
        /// `offload.removing` is gone; the witness is still there.
        Cleared,
    }

    #[derive(Debug, Default)]
    pub(crate) struct Faults {
        stop: Mutex<Option<Stop>>,
        stopped: Mutex<bool>,
        corrupt_next: Mutex<bool>,
        fail_sync: Mutex<bool>,
        fail_store_sync: Mutex<bool>,
        on_uploaded: Mutex<Option<fn(&Path)>>,
    }

    thread_local! {
        static FAIL_REMOVAL_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    /// Fail the directory sync after the next removal of a copy on this
    /// thread.
    pub(crate) fn fail_next_removal_sync() {
        FAIL_REMOVAL_SYNC.with(|fail| fail.set(true));
    }

    pub(super) fn take_removal_sync_failure() -> bool {
        FAIL_REMOVAL_SYNC.with(std::cell::Cell::take)
    }

    impl Faults {
        pub(crate) fn stop_at(&self, stop: Stop) {
            *self.stop.lock() = Some(stop);
        }

        /// Whether an armed stop has fired.
        pub(crate) fn stopped(&self) -> bool {
            *self.stopped.lock()
        }

        pub(crate) fn corrupt_next_upload(&self) {
            *self.corrupt_next.lock() = true;
        }

        /// Fail the next upload's sync.
        pub(crate) fn fail_next_sync(&self) {
            *self.fail_sync.lock() = true;
        }

        pub(super) fn take_sync_failure(&self) -> bool {
            std::mem::take(&mut *self.fail_sync.lock())
        }

        /// Fail the sync that creates the archive directory, after it ran.
        pub(crate) fn fail_next_store_sync(&self) {
            *self.fail_store_sync.lock() = true;
        }

        pub(super) fn take_store_sync_failure(&self) -> bool {
            std::mem::take(&mut *self.fail_store_sync.lock())
        }

        /// Call `hook` with the shard's directory after each upload, before
        /// its entry is recorded.
        pub(crate) fn on_uploaded(&self, hook: fn(&Path)) {
            *self.on_uploaded.lock() = Some(hook);
        }

        pub(super) fn uploaded(&self, dir: &Path) {
            let hook = *self.on_uploaded.lock();
            if let Some(hook) = hook {
                hook(dir);
            }
        }

        /// Fails, ending the sweep, when the armed stop is `at`.
        pub(crate) fn stop(&self, at: Stop) -> Result<()> {
            let mut armed = self.stop.lock();
            if *armed == Some(at) {
                *armed = None;
                *self.stopped.lock() = true;
                return Err(StorageError::Io(std::io::Error::other(format!(
                    "stopped for a test at {at:?}"
                ))));
            }
            Ok(())
        }

        pub(crate) fn after_upload(&self, object: &Path) -> Result<()> {
            if std::mem::take(&mut *self.corrupt_next.lock()) {
                let mut bytes = crate::fs::read(object)?;
                let last = bytes.len() - 1;
                bytes[last] ^= 0xff;
                crate::fs::write(object, bytes)?;
            }
            Ok(())
        }
    }
}
