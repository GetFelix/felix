//! How a log is configured: segment sizing, the fsync policy, retention and
//! recovery. [`LogConfig::validate`] rejects settings that cannot work, once,
//! when the log is opened.

use std::time::Duration;

use crate::{Result, StorageError};

/// Settings for one log. The defaults suit a broker; tests shrink segments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogConfig {
    pub segment_size_bytes: u64,
    pub index_spacing_bytes: u64,
    pub fsync_mode: FsyncMode,
    /// Ceiling on records returned by a single `read_range`, on top of the
    /// caller's byte budget. Payload bytes alone do not bound a response made of
    /// empty records, and an unbounded response is a memory hazard on a path
    /// that will later serve follower catch-up.
    pub max_records_per_read: usize,
    /// Reserve a segment's blocks when it is created. Keeps allocation off the
    /// append path; disable on filesystems where reservations are expensive or
    /// where thin provisioning makes them counter-productive.
    pub preallocate_segments: bool,
    /// Truncate a *complete* trailing record whose checksum does not verify.
    ///
    /// Off by default, and the default is the conservative one. A torn write
    /// and bit rot on an acknowledged record produce identical bytes: a
    /// full-length record that fails its checksum. Recovery cannot tell them
    /// apart, so it refuses to guess and fails to start, naming the segment and
    /// position. Provably *incomplete* writes - a record cut short by end of
    /// file - are still repaired automatically, because nothing could have
    /// acknowledged them.
    ///
    /// Turn this on only where losing the last record is preferable to a broker
    /// that will not start, which is a defensible trade under `FsyncMode::None`
    /// and is not one under `OnCommit`.
    pub repair_checksum_tail: bool,
    /// Percentage of `segment_size_bytes` at which a rollover is started in the
    /// background. **100 disables it, which is the default.**
    ///
    /// Rolling a segment costs several fsyncs, and doing that work when an
    /// append discovers the segment is full puts those flushes on the publish
    /// path. Starting the roll early — building the replacement off the lock
    /// while the current segment still has room — is the obvious way to keep
    /// appends off them, and it is implemented here in full.
    ///
    /// It is off by default because it was measured, and it does not help.
    /// Over five 200k-record runs at 16 MiB segments and 16 publishers, median
    /// p999 was 3.98ms with it disabled and 7.97ms with it enabled, with a much
    /// heavier upper tail (worst run 19.0ms against 5.0ms). At 256 MiB and at
    /// 1 MiB it was neutral. It was never better anywhere.
    ///
    /// The reason is `F_FULLFSYNC`, which is what durability on macOS actually
    /// requires: it flushes the whole device write cache, so it does not
    /// overlap with concurrent writes. Moving a rollover's flushes off the
    /// append lock does not hide them; it just stops confining them, so instead
    /// of blocking behind one lock they land on whichever appends happen to be
    /// in flight. The cost is the same and the tail is worse.
    ///
    /// It is kept, and kept configurable, because that reasoning is specific to
    /// a flush that reaches the device. On a platform where `fdatasync` returns
    /// once the write is in the kernel, the overlap is real and the trade may
    /// invert — but that has not been measured here, so it is not the default.
    ///
    /// Enabling it makes `segment_size_bytes` a target rather than a ceiling;
    /// see `max_overshoot_percent`.
    pub rollover_threshold_percent: u8,
    /// How far past `segment_size_bytes` a segment may grow while its
    /// replacement is being prepared, as a percentage.
    ///
    /// This is the price of keeping rollover off the append path, and it is not
    /// optional slack: preparing a replacement costs two fsyncs — milliseconds —
    /// while the appends that fill the remaining space cost microseconds. With
    /// no room to overshoot, the inline roll always wins that race, every roll
    /// blocks exactly as it did before, and the prepared segment is discarded
    /// unused. Measured, that combination is *slower* than not preparing at all.
    ///
    /// It is bounded rather than open-ended because `segment_size_bytes` also
    /// bounds recovery time: the newest segment is the one scanned in full at
    /// startup. Once a segment reaches this bound its appends roll inline and
    /// pay the latency, which is the right trade against an unboundedly large
    /// segment to re-scan after a crash.
    ///
    /// The overshoot a segment actually takes is roughly `write_rate x
    /// prepare_time`, so it shrinks as segments grow: at 256 MiB and 300 MB/s
    /// an 8ms preparation overshoots by about 1%. Small segments are the case
    /// this cannot rescue — see the note on `segment_size_bytes`.
    pub max_overshoot_percent: u8,
    /// Delete whole sealed segments from the head once the log exceeds this
    /// many bytes. `None` (the default) never deletes anything.
    ///
    /// The active segment is never deleted, so a log settles at roughly
    /// `retention_bytes` and never below `segment_size_bytes` regardless of how
    /// small this is set.
    pub retention_bytes: Option<u64>,
    /// Delete whole sealed segments whose newest record is older than this.
    /// `None` (the default) never deletes anything.
    ///
    /// Age comes from the records' own `timestamp_micros`, not file mtime, so a
    /// restore or a copy does not reset it. The *newest* record in a segment
    /// decides, which is the conservative end: nothing younger than the bound
    /// is ever deleted.
    pub retention_age: Option<Duration>,
    /// How often retention is evaluated. Ignored unless a retention bound is
    /// set.
    ///
    /// Retention is bulk file deletion and must not land on a publish, so it
    /// runs on its own timer rather than being triggered by an append.
    pub retention_check_interval: Duration,
    /// Checksum every record of every segment at open time.
    ///
    /// Off by default: startup would otherwise cost one full pass over all data
    /// on disk. The active segment is always fully scanned regardless, and every
    /// read verifies the records it returns, so bit rot in cold data is still
    /// caught — just when it is read rather than at boot. Turn this on where a
    /// slow, loud startup is preferable to a late surprise.
    pub verify_all_on_open: bool,
    /// Most sealed segments kept open at once by a log's own cache, or by a
    /// [`crate::DiskLogProvider`]'s logs together. Ignored when `sealed_cache`
    /// is set.
    ///
    /// A sealed segment's file and sparse index are opened by the first read
    /// that reaches it and closed again when this many others have been used
    /// since. The index is about 1/256 of its segment at the default spacing,
    /// so this bounds both descriptors and index memory by what is being read
    /// rather than by what is retained. The indexes together take at most
    /// 1 MiB for each segment allowed here. A Raft log of frames keeps only
    /// the index, not the file. The active segment of every open log
    /// is always open and does not count.
    pub max_open_sealed_segments: usize,
    /// One cache of open sealed segments for every log opened with this
    /// config, or its clones. `None` gives each log, or each
    /// [`crate::DiskLogProvider`], one of its own sized by
    /// `max_open_sealed_segments`. The broker sets it, so the bound holds for
    /// stream, cache, counter and group logs together.
    pub sealed_cache: Option<SealedFileCache>,
    /// Copy sealed segments to an object store. `None` (the default) copies
    /// nothing.
    ///
    /// Copies are made on the retention timer. With this set, retention
    /// deletes a segment only once its copy is verified and recorded in the
    /// shard's offload manifest, so a segment past the bounds is never lost
    /// for want of a copy; it waits for one. Without a retention bound
    /// nothing is deleted and the store holds a second copy. Reads below the
    /// local head still report `Trimmed`. See `docs/durable-storage.md`.
    ///
    /// Compaction's trimming honours it too, but the broker sets it only for
    /// stream logs.
    pub offload: Option<OffloadTarget>,
    /// Whether retention is held at the commit offset from the moment the log
    /// opens, before retention first runs. The default keeps what the log's
    /// replica state recorded. See `DiskLog::hold_retention_at_commit`.
    pub retention_hold: RetentionHold,
    /// Every record is a Raft entry (`crate::raft_log`), stamped with the
    /// generation that wrote it, and the log takes membership records.
    /// Retention bounds are refused, since only a purge may drop entries.
    /// Any other log stamps its own appends with
    /// [`crate::log::UNKNOWN_WRITER`]: it has one writer and no replicas, so
    /// there is no divergence for a generation to show.
    pub raft_log: bool,
    /// The shard's open keyring. With one, every segment the log creates is
    /// sealed and sealed segments read under it; without one, new segments
    /// are plaintext and a sealed segment is refused. A log may hold both,
    /// oldest plaintext first. See `docs/storage-format.md`, "Sealed
    /// records".
    pub keys: Option<crate::encryption::SegmentKeys>,
    /// Where a provider finds each shard's keyring as it opens it. A
    /// provider with one sets [`Self::keys`] per shard from it, from the
    /// `keyring` file in the shard's directory or a new one; a single log
    /// opened on its own goes by [`Self::keys`] alone.
    pub keyrings: Option<crate::encryption::Keyrings>,
    /// The tenant whose shard this log is, for a Raft copy: its open takes
    /// [`Self::keys`] from [`Self::keyrings`], from the `keyring` file in
    /// the directory it settles on, which a rotation or a re-form can
    /// change. `None` for any other log.
    pub tenant: Option<std::sync::Arc<str>>,
}

/// A cache of open sealed segments that several logs share, so the descriptors
/// they hold open together stay under one bound.
#[derive(Clone)]
pub struct SealedFileCache(pub(crate) std::sync::Arc<crate::disk_log::SealedFiles>);

impl SealedFileCache {
    /// A cache that keeps at most `capacity` sealed segments open.
    pub fn new(capacity: usize) -> Self {
        Self(crate::disk_log::SealedFiles::new(capacity))
    }

    /// Change how many sealed segments the cache keeps open. Meant for
    /// startup, before logs read; a smaller bound is applied as segments
    /// are next opened.
    pub fn set_capacity(&self, capacity: usize) {
        self.0.set_capacity(capacity);
    }
}

impl std::fmt::Debug for SealedFileCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SealedFileCache")
            .field("capacity", &self.0.capacity())
            .finish_non_exhaustive()
    }
}

/// Wiring rather than a setting.
impl PartialEq for SealedFileCache {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for SealedFileCache {}

/// What a log does at open with the retention hold its replica state recorded.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RetentionHold {
    /// Keep the recorded hold, as replication last set it.
    #[default]
    AsSaved,
    /// Hold, for a log its broker knows is replicated under `Quorum`.
    Held,
    /// Lift it: for a broker that does not replicate, where nothing would
    /// ever advance the commit offset, or a log not under `Quorum`.
    Lifted,
}

/// Where offloaded segments go.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OffloadTarget {
    /// A directory, through `object_store`'s local filesystem backend. Each
    /// object is fsynced, with its directories, before it is recorded.
    LocalDir {
        dir: std::path::PathBuf,
        /// The writing node's id. Every key starts with it, so nodes sharing
        /// one archive never write to each other's keys. Letters, digits,
        /// `-`, `_` and `.`, not starting with `.`.
        node: String,
    },
}

impl OffloadTarget {
    pub(crate) fn node(&self) -> &str {
        match self {
            Self::LocalDir { node, .. } => node,
        }
    }
}

/// Whether `node` can be the first part of an object key: one path segment,
/// never `.` or `..`.
fn is_valid_offload_node(node: &str) -> bool {
    !node.is_empty()
        && node.len() <= 255
        && !node.starts_with('.')
        && node
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// The bounds retention deletes a log's oldest segments by. Either, both or
/// neither may be set; neither keeps everything.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Retention {
    /// See [`LogConfig::retention_bytes`].
    pub bytes: Option<u64>,
    /// See [`LogConfig::retention_age`].
    pub age: Option<Duration>,
}

impl Retention {
    /// These bounds, with each one left unset taken from `fallback`.
    pub fn or(self, fallback: Retention) -> Retention {
        Retention {
            bytes: self.bytes.or(fallback.bytes),
            age: self.age.or(fallback.age),
        }
    }

    pub fn is_set(&self) -> bool {
        self.bytes.is_some() || self.age.is_some()
    }
}

/// An `Io` error goes through as it is, so a refused keyring open stays
/// recognizable to `refused_keyring` and `StorageError::key_unavailable`.
#[cfg(feature = "raft")]
fn io_passthrough(err: StorageError) -> std::io::Error {
    match err {
        StorageError::Io(err) => err,
        other => std::io::Error::other(other),
    }
}

impl LogConfig {
    /// The retention bounds this configuration sets.
    pub fn retention(&self) -> Retention {
        Retention {
            bytes: self.retention_bytes,
            age: self.retention_age,
        }
    }

    /// Whether `retention` can be enforced under this configuration.
    pub(crate) fn check_retention(&self, retention: Retention) -> Result<()> {
        // Retention deletes head segments on its own schedule, which a Raft
        // log would read as entries purged that nothing purged.
        if self.raft_log && retention.is_set() {
            return Err(StorageError::InvalidConfig(
                "a Raft log takes no retention bounds; its entries go only by a purge",
            ));
        }
        // Zero is not "retain nothing" — the active segment is never deleted, so
        // it would be a bound the log can never satisfy, re-evaluated forever.
        if retention.bytes == Some(0) {
            return Err(StorageError::InvalidConfig(
                "retention_bytes must be greater than zero; omit it to disable retention",
            ));
        }
        if retention.age == Some(Duration::ZERO) {
            return Err(StorageError::InvalidConfig(
                "retention_age must be greater than zero; omit it to disable retention",
            ));
        }
        if (retention.is_set() || self.offload.is_some()) && self.retention_check_interval.is_zero()
        {
            return Err(StorageError::InvalidConfig(
                "retention_check_interval must be greater than zero",
            ));
        }
        Ok(())
    }

    /// Reject configurations that cannot produce a working log.
    ///
    /// Called once when a log is opened rather than on the append path, so a
    /// misconfiguration fails at startup instead of at the first publish.
    pub fn validate(&self) -> Result<()> {
        // A segment must have room for its header plus at least one record, or
        // rollover would loop without ever making progress.
        let minimum = crate::segment::SEGMENT_HEADER_LEN
            + crate::segment::format::record_len(1, &crate::log::RecordMark::None);
        if self.segment_size_bytes < minimum {
            return Err(StorageError::InvalidConfig(
                "segment_size_bytes is too small to hold a single record",
            ));
        }
        if self.index_spacing_bytes == 0 {
            return Err(StorageError::InvalidConfig(
                "index_spacing_bytes must be greater than zero",
            ));
        }
        if self.max_records_per_read == 0 {
            return Err(StorageError::InvalidConfig(
                "max_records_per_read must be greater than zero",
            ));
        }
        self.check_retention(self.retention())?;
        if let Some(target) = &self.offload
            && !is_valid_offload_node(target.node())
        {
            return Err(StorageError::InvalidConfig(
                "an offload node id must be letters, digits, '-', '_' and '.', not starting with '.'",
            ));
        }
        if self.max_open_sealed_segments == 0 {
            return Err(StorageError::InvalidConfig(
                "max_open_sealed_segments must be greater than zero",
            ));
        }
        if let FsyncMode::Periodic { interval } = self.fsync_mode
            && interval.is_zero()
        {
            // A zero interval is not "sync always" — it is a busy loop. Callers
            // who want per-commit durability must say `OnCommit`.
            return Err(StorageError::InvalidConfig(
                "periodic fsync interval must be greater than zero",
            ));
        }
        Ok(())
    }

    /// Longest window during which an acknowledged record may not be durable.
    ///
    /// `None` means unbounded: with `FsyncMode::None` the log makes no promise
    /// beyond what the operating system decides to do.
    pub fn durability_window(&self) -> Option<Duration> {
        match self.fsync_mode {
            FsyncMode::None => None,
            FsyncMode::Periodic { interval } => Some(interval),
            FsyncMode::OnCommit => Some(Duration::ZERO),
        }
    }

    /// The most a segment reserves ahead of its writes: the whole segment
    /// when preallocation is on, nothing when it is off. A segment starts with
    /// a small part of it and grows into it (`crate::segment::reservation`).
    pub(crate) fn reserve_limit_bytes(&self) -> u64 {
        if self.preallocate_segments {
            self.segment_size_bytes
        } else {
            0
        }
    }
}

impl LogConfig {
    /// The keyring sealed segments are read and written under, if any.
    pub(crate) fn keyring(&self) -> Option<std::sync::Arc<crate::encryption::OpenKeyring>> {
        self.keys
            .as_ref()
            .map(crate::encryption::SegmentKeys::current)
    }

    /// The keys a new segment is sealed under: [`Self::keyring`]. Starts a
    /// background rotation when the newest key is due for one.
    pub(crate) fn keyring_for_new_segment(
        &self,
    ) -> Option<std::sync::Arc<crate::encryption::OpenKeyring>> {
        self.keys
            .as_ref()
            .map(crate::encryption::SegmentKeys::for_new_segment)
    }

    /// This configuration for the shard of `tenant` in `dir`: with that
    /// shard's keyring when there is a [`Self::keyrings`] source, as it is
    /// otherwise. Makes and stores a new keyring when the tenant has a key
    /// and the shard has none.
    ///
    // The provider paths call this before `DiskLog::open_shared` takes the
    // directory lock, so two processes could both make a keyring. Taking the
    // lock first needs the open paths reshaped; not done here.
    pub(crate) fn for_shard(self, dir: &std::path::Path, tenant: &str) -> Result<Self> {
        self.for_shard_with(dir, tenant, None)
    }

    /// [`Self::for_shard`] under a `status` the caller already read, if any.
    fn for_shard_with(
        mut self,
        dir: &std::path::Path,
        tenant: &str,
        status: Option<crate::encryption::TenantStatus>,
    ) -> Result<Self> {
        if let Some(keyrings) = &self.keyrings {
            let opened = match status {
                Some(status) => keyrings.0.open_with(dir, tenant, || status),
                None => keyrings.0.open(dir, tenant),
            };
            self.keys = opened.map_err(|err| match err {
                crate::encryption::KeyringError::Io(err) => StorageError::from(err),
                crate::encryption::KeyringError::Corrupt(corruption) => {
                    StorageError::Corruption(corruption)
                }
                // Typed so a caller can tell a refusal from an I/O fault.
                other => StorageError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    crate::encryption::ShardKeyringError {
                        dir: dir.to_path_buf(),
                        error: other,
                    },
                )),
            })?;
        }
        Ok(self)
    }

    /// This configuration for the Raft copy in `dir`: with the keys of the
    /// `keyring` file there when it names a [`Self::tenant`] and has a
    /// [`Self::keyrings`] source, as it is otherwise. Called at each open of
    /// a copy's log, since the keyring in a directory can change between
    /// two opens.
    #[cfg(feature = "raft")]
    pub(crate) fn keyed_in(&self, dir: &std::path::Path) -> std::io::Result<Self> {
        let config = self.clone();
        match &self.tenant {
            // An `Io` error goes through as it is, so a refused keyring open
            // stays recognizable to `refused_keyring`.
            Some(tenant) => config.for_shard(dir, tenant).map_err(io_passthrough),
            None => Ok(config),
        }
    }

    /// This configuration with its tenant's status read once now and kept: the
    /// marker and the keyring an operation makes then agree. Taken at the
    /// start of each operation, since the status can change between two.
    #[cfg(feature = "raft")]
    pub(crate) fn pinned(&self) -> Self {
        let mut config = self.clone();
        if let (Some(tenant), Some(keyrings)) = (&self.tenant, &self.keyrings) {
            config.keyrings = Some(crate::encryption::Keyrings::new(keyrings.0.pinned(tenant)));
        }
        config
    }

    /// The tenant's status in [`Self::keyrings`], read once, for
    /// [`Self::keyed_in_as`] and [`Self::may_seal_as`].
    #[cfg(feature = "raft")]
    pub(crate) fn tenant_status(&self) -> Option<crate::encryption::TenantStatus> {
        match (&self.tenant, &self.keyrings) {
            (Some(tenant), Some(keyrings)) => Some(keyrings.0.encrypting(tenant)),
            _ => None,
        }
    }

    /// [`Self::keyed_in`] under a `status` read by [`Self::tenant_status`].
    #[cfg(feature = "raft")]
    pub(crate) fn keyed_in_as(
        &self,
        dir: &std::path::Path,
        status: Option<crate::encryption::TenantStatus>,
    ) -> std::io::Result<Self> {
        match &self.tenant {
            Some(tenant) => self
                .clone()
                .for_shard_with(dir, tenant, status)
                .map_err(io_passthrough),
            None => Ok(self.clone()),
        }
    }

    /// This configuration with an existing `keyring` in `dir` opened read-only
    /// when `self.keys` is unset and both `self.tenant` and `self.keyrings` are
    /// set. Writes nothing to `dir`.
    #[cfg(feature = "raft")]
    pub(crate) fn keyed_read_only(&self, dir: &std::path::Path) -> Result<Self> {
        let mut config = self.clone();
        if config.keys.is_none()
            && let (Some(tenant), Some(keyrings)) = (&config.tenant, &config.keyrings)
        {
            config.keys =
                keyrings
                    .open_existing_read_only(dir, tenant)
                    .map_err(|err| match err {
                        crate::encryption::KeyringError::Io(err) => StorageError::from(err),
                        crate::encryption::KeyringError::Corrupt(corruption) => {
                            StorageError::Corruption(corruption)
                        }
                        other => StorageError::Io(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            crate::encryption::ShardKeyringError {
                                dir: dir.to_path_buf(),
                                error: other,
                            },
                        )),
                    })?;
        }
        Ok(config)
    }

    /// Whether a Raft copy opened under this configuration may write a
    /// sealed segment: its tenant has a key in [`Self::keyrings`].
    #[cfg(feature = "raft")]
    pub(crate) fn may_seal(&self) -> bool {
        Self::may_seal_as(self.tenant_status().as_ref())
    }

    /// Whether `status` is a tenant with a key.
    #[cfg(feature = "raft")]
    pub(crate) fn may_seal_as(status: Option<&crate::encryption::TenantStatus>) -> bool {
        status == Some(&crate::encryption::TenantStatus::Encrypts)
    }

    /// Effective segment size for a log with `configured` `segment_size_bytes`
    /// and `retention_bytes`. When `retention_bytes` is smaller than
    /// `configured`, rolls smaller segments (`retention_bytes / 2`, floored at
    /// `1024.min(configured)`) so an active segment cannot keep a whole
    /// 256 MiB segment beyond a small retention bound.
    pub fn effective_segment_size_bytes(configured: u64, retention_bytes: Option<u64>) -> u64 {
        const MIN_BOUNDED_SEGMENT_BYTES: u64 = 1024;
        match retention_bytes {
            Some(max_bytes) if max_bytes < configured => {
                let floor = MIN_BOUNDED_SEGMENT_BYTES.min(configured);
                (max_bytes / 2).clamp(floor, configured)
            }
            _ => configured,
        }
    }
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            segment_size_bytes: 256 * 1024 * 1024,
            index_spacing_bytes: 4 * 1024,
            fsync_mode: FsyncMode::Periodic {
                interval: Duration::from_millis(250),
            },
            max_records_per_read: 10_000,
            preallocate_segments: true,
            rollover_threshold_percent: 100,
            max_overshoot_percent: 100,
            repair_checksum_tail: false,
            verify_all_on_open: false,
            retention_bytes: None,
            retention_age: None,
            retention_check_interval: Duration::from_secs(60),
            max_open_sealed_segments: 256,
            sealed_cache: None,
            offload: None,
            retention_hold: RetentionHold::AsSaved,
            raft_log: false,
            keys: None,
            keyrings: None,
            tenant: None,
        }
    }
}

/// When appended bytes are flushed to stable storage, and so when an append
/// may be acknowledged. See `docs/durable-storage.md` for what each promises.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsyncMode {
    None,
    Periodic { interval: Duration },
    OnCommit,
}

#[cfg(test)]
mod tests;
