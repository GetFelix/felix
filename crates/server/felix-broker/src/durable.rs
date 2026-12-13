//! Durable storage for streams marked `durable: true`.
//!
//! A durable stream keeps the in-memory ring buffer — cursor replay and fanout
//! still read from it, and it is what keeps non-durable performance intact — but
//! every publish is written to a disk-backed log *before* it is fanned out or
//! acknowledged.
//!
//! ## Ordering, and why it is this way
//!
//! ```text
//!   publish → append to the durable log → (fsync, if OnCommit) → fanout → ack
//! ```
//!
//! The append comes first because the alternative is unrecoverable: a record
//! delivered to subscribers and acknowledged to the publisher, but lost in a
//! crash, is a silent hole in a log that consumers believe they have read. Paying
//! the append latency before fanout means a failed write becomes a failed
//! publish, which the publisher can retry.
//!
//! The cost is real and deliberate: a durable publish carries the storage write
//! (and under `FsyncMode::OnCommit`, a device flush) inside its latency.
//! Non-durable streams never touch this path at all.

use std::sync::Arc;

use bytes::Bytes;
use felix_storage::disk_log::{DiskLog, PendingAppend, ProducerSequence, UnfinishedBatch};
use felix_storage::log::{
    AppendOnlyLog, AppendRecord, AppendResult, FsyncMode, LogConfig, LogRecord, Offset, ReadPage,
    ReadRange, RecordMark, ShardKey, conditional,
};
#[cfg(feature = "raft")]
use felix_storage::raft_log::FrameStore;
use felix_storage::{CommitSequencer, CommitTurn, DiskLogProvider};

use crate::error::{BrokerError, Result};

/// The broker's handle on durable storage: one provider, many stream logs.
#[derive(Debug, Clone)]
pub struct DurableStorage {
    provider: Arc<DiskLogProvider>,
    /// Set once a broker learns its streams from the control plane. Until
    /// then a stream nobody registered opens at incarnation 0 without
    /// waiting, as a tool or a test expects.
    registration_required: Arc<std::sync::atomic::AtomicBool>,
}

impl DurableStorage {
    /// Open (and recover) durable storage rooted at `root`.
    pub fn open(root: impl Into<std::path::PathBuf>, config: LogConfig) -> Result<Self> {
        let provider = DiskLogProvider::new(root, config).map_err(BrokerError::from)?;
        Ok(Self::from_provider(Arc::new(provider)))
    }

    /// Wrap an already constructed provider, for callers that build their own.
    pub fn from_provider(provider: Arc<DiskLogProvider>) -> Self {
        Self {
            provider,
            registration_required: Default::default(),
        }
    }

    pub(crate) fn require_registration(&self) {
        self.registration_required
            .store(true, std::sync::atomic::Ordering::Relaxed);
        self.provider.require_registration();
    }

    pub fn root(&self) -> &std::path::Path {
        self.provider.root()
    }

    /// Bound one stream's logs by `retention`, open and future, with the
    /// broker-wide bounds for any it leaves unset.
    pub fn set_stream_retention(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        retention: felix_storage::log::Retention,
    ) -> Result<()> {
        self.provider
            .set_stream_retention(tenant, namespace, stream, retention)
            .map_err(BrokerError::from)
    }

    /// The bounds one stream's logs are held to: its own, with the
    /// broker-wide ones for any it leaves unset.
    pub fn stream_retention(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
    ) -> felix_storage::log::Retention {
        self.provider.stream_retention(tenant, namespace, stream)
    }

    /// Hold one stream's logs at the commit offset, open and future, or
    /// lift the hold. See `DiskLogProvider::set_stream_retention_hold`.
    pub async fn set_stream_retention_hold(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        hold: bool,
    ) -> Result<()> {
        self.provider
            .set_stream_retention_hold(tenant, namespace, stream, hold)
            .await
            .map_err(BrokerError::from)
    }

    pub fn config(&self) -> &LogConfig {
        self.provider.config()
    }

    /// Open one stream's logs at `incarnation` from here on, or none of them
    /// with `None`. See `DiskLogProvider::set_stream_incarnation`.
    pub fn set_stream_incarnation(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        incarnation: Option<u64>,
    ) {
        self.provider
            .set_stream_incarnation(tenant, namespace, stream, incarnation);
    }

    /// The incarnation set for a stream, or `None` when the broker has not
    /// registered it or is deleting it.
    pub fn stream_incarnation(&self, tenant: &str, namespace: &str, stream: &str) -> Option<u64> {
        self.provider.stream_incarnation(tenant, namespace, stream)
    }

    /// Whether a stream's logs open only once the broker has registered it.
    /// See `Broker::require_registered_streams`.
    pub fn registration_required(&self) -> bool {
        self.registration_required
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Close one incarnation of a stream's logs, keeping them. See
    /// `DiskLogProvider::close_incarnation`.
    pub async fn close_incarnation(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        incarnation: u64,
    ) -> Result<()> {
        self.provider
            .close_incarnation(tenant, namespace, stream, incarnation)
            .await
            .map_err(BrokerError::from)
    }

    /// Close one incarnation of a stream's logs and delete them. See
    /// `DiskLogProvider::retire_stream`.
    pub async fn retire_stream(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        incarnation: u64,
    ) -> Result<()> {
        self.provider
            .retire_stream(tenant, namespace, stream, incarnation)
            .await
            .map_err(BrokerError::from)
    }

    /// The provider underneath, for the stream markers.
    pub(crate) fn provider(&self) -> &DiskLogProvider {
        &self.provider
    }

    /// Run `work` against the provider on the blocking pool, for stream
    /// markers and floors: each write fsyncs, and the first directory lookup
    /// reads the whole root. The work finishes even if the caller stops
    /// waiting.
    pub(crate) async fn on_provider<T, F>(&self, work: F) -> Result<T>
    where
        F: FnOnce(&DiskLogProvider) -> felix_storage::Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let provider = Arc::clone(&self.provider);
        match felix_common::blocking::spawn(move || work(&provider)).await {
            Ok(answer) => answer.map_err(BrokerError::from),
            Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
            Err(_) => Err(BrokerError::Storage("the runtime is shutting down".into())),
        }
    }

    /// Open the log for one stream shard, recovering whatever is on disk.
    ///
    /// Repeated calls for the same shard return the same log, so re-registering
    /// a stream — which the control-plane watcher does on every restart and
    /// resync — never opens a second writer over the same files.
    /// Open a shard's log, creating it to begin at `base_offset` if it is not
    /// there yet.
    ///
    /// For a replica receiving a shard whose early history has already been
    /// trimmed everywhere: its log begins where the surviving records do. An
    /// existing shard keeps the base recorded in its own first segment.
    pub fn open_stream_at(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        base_offset: felix_storage::log::Offset,
    ) -> Result<StreamLog> {
        let key = ShardKey {
            tenant: tenant.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
            shard,
        };
        let log = self
            .provider
            .open_shard_at(&key, base_offset)
            .map_err(BrokerError::from)?;
        Ok(StreamLog::from_log(log))
    }

    /// [`DurableStorage::open_stream`], or [`DurableStorage::open_stream_at`]
    /// with a base, only when `incarnation` is the one registered for the
    /// stream; refused before anything is created otherwise. See
    /// `DiskLogProvider::open_incarnation`.
    pub fn open_stream_for(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        base_offset: Option<felix_storage::log::Offset>,
        incarnation: u64,
    ) -> Result<StreamLog> {
        let key = ShardKey {
            tenant: tenant.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
            shard,
        };
        let log = self
            .provider
            .open_incarnation(&key, base_offset, incarnation)
            .map_err(BrokerError::from)?;
        Ok(StreamLog::from_log(log))
    }

    /// Mark the directory [`DurableStorage::open_stream_for`] would open as
    /// a Raft member's log and return it with the log's label, without
    /// opening it, for an engine that opens the log itself. See
    /// `DiskLogProvider::claim_for_raft`.
    pub fn claim_for_raft(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        incarnation: u64,
    ) -> Result<(std::path::PathBuf, String)> {
        let key = ShardKey {
            tenant: tenant.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
            shard,
        };
        self.provider
            .claim_for_raft(&key, incarnation)
            .map_err(BrokerError::from)
    }

    /// Where a Raft member of this shard at `incarnation` keeps its copy,
    /// for a re-form survey to read. Marks and creates nothing. See
    /// `DiskLogProvider::raft_dir`.
    pub fn raft_dir(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        incarnation: u64,
    ) -> Result<Option<std::path::PathBuf>> {
        let key = ShardKey {
            tenant: tenant.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
            shard,
        };
        self.provider
            .raft_dir(&key, incarnation)
            .map_err(BrokerError::from)
    }

    /// Whether [`Self::claim_for_raft`] has marked this shard's directory,
    /// on this run or an earlier one. Marks nothing. `None` when
    /// `incarnation` is not the stream's current one, without reading.
    pub fn claimed_for_raft(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        incarnation: u64,
    ) -> Result<Option<bool>> {
        let key = ShardKey {
            tenant: tenant.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
            shard,
        };
        self.provider
            .claimed_for_raft(&key, incarnation)
            .map_err(BrokerError::from)
    }

    pub fn open_stream(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> Result<StreamLog> {
        let key = ShardKey {
            tenant: tenant.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
            shard,
        };
        let log = self.provider.open_shard(&key).map_err(BrokerError::from)?;
        Ok(StreamLog::from_log(log))
    }

    /// [`DurableStorage::open_stream`], creating or recovering the log on the
    /// blocking pool: that fsyncs files and directories, and on a runtime
    /// worker a slow disk stalls every task queued behind it. A log already
    /// open is returned without leaving the worker.
    pub async fn open_stream_off_runtime(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> Result<StreamLog> {
        if let Some(log) = self.opened_stream_for(tenant, namespace, stream, shard, None) {
            return Ok(log);
        }
        let storage = self.clone();
        let scope = (
            tenant.to_string(),
            namespace.to_string(),
            stream.to_string(),
        );
        let opened = felix_common::blocking::spawn(move || {
            let (tenant, namespace, stream) = &scope;
            storage.open_stream(tenant, namespace, stream, shard)
        })
        .await;
        match opened {
            Ok(log) => log,
            Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
            Err(_) => Err(BrokerError::Storage("the runtime is shutting down".into())),
        }
    }

    /// One stream shard's log if this broker has it open, without opening it.
    pub fn opened_stream(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> Option<StreamLog> {
        let key = ShardKey {
            tenant: tenant.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
            shard,
        };
        let log = self.provider.opened_shard(&key)?;
        Some(StreamLog::from_log(log))
    }

    /// Whether the stream shard has a directory on disk, open or not. Never
    /// opens or recovers anything.
    pub fn stream_on_disk(&self, tenant: &str, namespace: &str, stream: &str, shard: u32) -> bool {
        let key = ShardKey {
            tenant: tenant.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
            shard,
        };
        self.provider.on_disk(&key)
    }

    /// What [`DurableStorage::open_stream_for`] would return (or
    /// [`DurableStorage::open_stream`] with `None`), when the log is open
    /// already; `None` without creating or recovering anything otherwise.
    pub fn opened_stream_for(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        incarnation: Option<u64>,
    ) -> Option<StreamLog> {
        let key = ShardKey {
            tenant: tenant.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
            shard,
        };
        let log = self.provider.opened_incarnation(&key, incarnation)?;
        Some(StreamLog::from_log(log))
    }

    /// Close one stream shard's log, for a shard this broker no longer holds.
    ///
    /// Every [`StreamLog`] already handed out for it fails from here on; the
    /// next open recovers it afresh. A no-op when it is not open.
    pub async fn close_stream(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> Result<()> {
        let key = ShardKey {
            tenant: tenant.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
            shard,
        };
        self.provider
            .close_shard(&key)
            .await
            .map_err(BrokerError::from)
    }

    /// Flush and stop every open log. Call once during graceful shutdown.
    pub async fn shutdown(&self) -> Result<()> {
        self.provider.shutdown().await.map_err(BrokerError::from)
    }
}

/// One durable stream shard's log, as the broker uses it.
///
/// Either a record log the broker appends to, or a Raft group's frame log,
/// which only its Raft log writes. Reads, tails, trims and producer lookups
/// work on both. A call that writes, or that needs the record log's own
/// generation or commit state, fails with `Unsupported` on a frame log; each
/// says so below.
#[derive(Debug, Clone)]
pub struct StreamLog {
    log: Backend,
    /// Set once a reader was told of a re-form loss, which is logged once.
    #[cfg_attr(not(feature = "raft"), allow(dead_code))]
    reported_loss: Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Debug, Clone)]
enum Backend {
    Disk(DiskLog),
    #[cfg(feature = "raft")]
    Frames(FrameStore),
}

/// The same call on whichever log this is.
macro_rules! on_log {
    ($self:expr, $log:ident => $disk:expr, $frames:ident => $frame:expr) => {
        match &$self.log {
            Backend::Disk($log) => $disk,
            #[cfg(feature = "raft")]
            Backend::Frames($frames) => $frame,
        }
    };
}

impl StreamLog {
    /// Wrap a log this handle did not open.
    ///
    /// For a cache shard, whose log belongs to the cache store rather than to
    /// the stream provider. Everything replication does — tail, read, apply,
    /// divergence — is the same work on either, so it is the same type.
    pub fn from_log(log: DiskLog) -> Self {
        Self {
            reported_loss: Arc::default(),
            log: Backend::Disk(log),
        }
    }

    /// Wrap a Raft group's frame log. Offsets are Raft indexes.
    #[cfg(feature = "raft")]
    pub fn from_frames(frames: FrameStore) -> Self {
        Self {
            reported_loss: Arc::default(),
            log: Backend::Frames(frames),
        }
    }

    /// The record log underneath, for the switch's seal steps, which work
    /// on the storage log directly. `None` over a frame log.
    pub fn disk_log(&self) -> Option<&DiskLog> {
        match &self.log {
            Backend::Disk(log) => Some(log),
            #[cfg(feature = "raft")]
            Backend::Frames(_) => None,
        }
    }

    fn fsync_mode(&self) -> FsyncMode {
        on_log!(self, log => log.config().fsync_mode, frames => frames.fsync_mode())
    }

    /// The record log, for a call only it can serve.
    fn disk(&self) -> Result<&DiskLog> {
        self.disk_log().ok_or_else(|| {
            BrokerError::from(felix_storage::StorageError::Unsupported(
                "a Raft group's frame log is written and cut only through its Raft log",
            ))
        })
    }

    /// Write a publish batch and return its offsets *before* waiting for
    /// durability, with its range claimed in `order`.
    ///
    /// The caller must pair this with [`StreamLog::commit`]. The split exists
    /// so the broker can claim the batch's place in the stream's commit order
    /// the instant its offsets are consumed: from that point the records are on
    /// disk holding those offsets, and every later publish queues behind them
    /// whether this one goes on to succeed, fail, or be cancelled. The claim is
    /// made where the offsets are assigned, so even a caller cancelled before
    /// this returns releases its range.
    ///
    /// Every record is stamped `timestamp_micros`, which the caller takes from
    /// [`append_time_now`] so it can report the stored time without reading
    /// it back. `headers` is one key and headers block per record, or `None`
    /// when no record has one.
    pub async fn begin_append(
        &self,
        payloads: &[Bytes],
        publishers: &[Option<Bytes>],
        headers: Option<&[Option<Bytes>]>,
        timestamp_micros: u64,
        order: &Arc<CommitSequencer>,
    ) -> Result<(PendingAppend, CommitTurn<'static>)> {
        self.begin_append_marked(payloads, &[], publishers, headers, timestamp_micros, order)
            .await
    }

    /// [`StreamLog::begin_append`] with a producer mark per record, or none
    /// when `marks` is empty. `publishers` is likewise one per record, or
    /// empty when none is recorded.
    pub async fn begin_append_marked(
        &self,
        payloads: &[Bytes],
        marks: &[RecordMark],
        publishers: &[Option<Bytes>],
        headers: Option<&[Option<Bytes>]>,
        timestamp_micros: u64,
        order: &Arc<CommitSequencer>,
    ) -> Result<(PendingAppend, CommitTurn<'static>)> {
        let records = records(payloads, marks, publishers, headers, timestamp_micros)?;
        self.disk()?
            .append_claimed(&records, order)
            .await
            .map_err(BrokerError::from)
    }

    /// [`Self::begin_append_marked`], only if the batch starts at exactly
    /// `expected`. `Err` with the log's tail, and nothing written or claimed,
    /// otherwise. The check is made where the offsets are assigned, so it is
    /// atomic with the claim.
    // One parameter per part of a record, as `begin_append_marked` has.
    #[allow(clippy::too_many_arguments)]
    pub async fn begin_append_if(
        &self,
        expected: Offset,
        payloads: &[Bytes],
        marks: &[RecordMark],
        publishers: &[Option<Bytes>],
        headers: Option<&[Option<Bytes>]>,
        timestamp_micros: u64,
        order: &Arc<CommitSequencer>,
    ) -> Result<std::result::Result<(PendingAppend, CommitTurn<'static>), Offset>> {
        let records = records(payloads, marks, publishers, headers, timestamp_micros)?;
        self.disk()?
            .append_claimed_at(expected, &records, order)
            .await
            .map_err(BrokerError::from)
    }

    /// Write a trim record asking that reads below `before` be refused, only
    /// if it lands at exactly `expected`. `Err` with the log's tail, and
    /// nothing written or claimed, otherwise. Pair it with
    /// [`StreamLog::commit`] as a publish is paired.
    ///
    /// The caller checks `before <= expected` first: storage does not, and
    /// the record can only land at `expected`, so that is the check against
    /// its own offset made under the append lock.
    pub async fn begin_trim_if(
        &self,
        expected: Offset,
        before: Offset,
        headers: Bytes,
        timestamp_micros: u64,
        order: &Arc<CommitSequencer>,
    ) -> Result<std::result::Result<(PendingAppend, CommitTurn<'static>), Offset>> {
        let record = AppendRecord {
            payload: headers,
            timestamp_micros,
            mark: RecordMark::Trim { floor: before },
            publisher: None,
            headers: None,
        };
        self.disk()?
            .append_claimed_at(expected, std::slice::from_ref(&record), order)
            .await
            .map_err(BrokerError::from)
    }

    /// [`Self::begin_append_marked`], only if the batch starts at exactly
    /// `first_offset`. `None`, and nothing written, otherwise.
    ///
    /// `times` is each record's time, as the leader that appended it stored
    /// it, or empty to stamp every record with this broker's clock. `headers`
    /// is one key-and-headers block per record, as the leader stored it, or
    /// `None` when no record has one. `writers` names the generations that
    /// wrote the records where they came from; a log that stamps them keeps
    /// those.
    #[allow(clippy::too_many_arguments)]
    pub async fn begin_append_marked_at(
        &self,
        first_offset: Offset,
        payloads: &[Bytes],
        marks: &[RecordMark],
        publishers: &[Option<Bytes>],
        times: &[u64],
        headers: Option<&[Option<Bytes>]>,
        writers: felix_storage::log::WrittenBy,
    ) -> Result<Option<PendingAppend>> {
        let mut records = records(payloads, marks, publishers, headers, append_time_now())?;
        if times.len() == records.len() {
            for (record, time) in records.iter_mut().zip(times) {
                record.timestamp_micros = *time;
            }
        }
        self.disk()?
            .append_pending_at(first_offset, records, writers)
            .await
            .map_err(BrokerError::from)
    }

    /// Write the rest of a producer batch the log holds only the start of,
    /// without waiting for durability. `None`, and nothing written, when the
    /// batch is no longer the last thing in the log. See
    /// `DiskLog::continue_claimed`.
    // One parameter per part of a record, as `begin_append_marked` has.
    #[allow(clippy::too_many_arguments)]
    pub async fn continue_batch(
        &self,
        producer_id: u64,
        sequence: u64,
        payloads: &[Bytes],
        publishers: &[Option<Bytes>],
        headers: Option<&[Option<Bytes>]>,
        timestamp_micros: u64,
        order: &Arc<CommitSequencer>,
    ) -> Result<Option<(PendingAppend, CommitTurn<'static>)>> {
        let marks = vec![RecordMark::Continues; payloads.len()];
        let records = records(payloads, &marks, publishers, headers, timestamp_micros)?;
        self.disk()?
            .continue_claimed(producer_id, sequence, &records, order)
            .await
            .map_err(BrokerError::from)
    }

    /// Where an idempotent producer's batch stands in this log.
    pub fn producer_sequence(&self, producer_id: u64, sequence: u64) -> ProducerSequence {
        on_log!(self, log => log.producer_sequence(producer_id, sequence),
            frames => frames.producer_sequence(producer_id, sequence))
    }

    /// An idempotent producer's batch this log holds part of and not all.
    pub fn producer_unfinished(&self, producer_id: u64, sequence: u64) -> Option<UnfinishedBatch> {
        on_log!(self, log => log.producer_unfinished(producer_id, sequence),
            frames => frames.producer_unfinished(producer_id, sequence))
    }

    /// The sequence an idempotent producer owes next in this log, or `None`
    /// when the log holds nothing from it.
    pub fn producer_next_sequence(&self, producer_id: u64) -> Option<u64> {
        on_log!(self, log => log.producer_next_sequence(producer_id),
            frames => frames.producer_next_sequence(producer_id))
    }

    /// What a wrapping sequence from the producer is lifted toward: its next
    /// sequence, or one past its tombstone.
    pub fn producer_lift_basis(&self, producer_id: u64) -> Option<u64> {
        on_log!(self, log => log.producer_lift_basis(producer_id),
            frames => frames.producer_lift_basis(producer_id))
    }

    /// The highest producer id in `ids` this log holds batches from, or a
    /// tombstone for.
    pub fn producer_highest_known(&self, ids: std::ops::RangeInclusive<u64>) -> Option<u64> {
        on_log!(self, log => log.producer_highest_known(ids),
            frames => frames.producer_highest_known(ids))
    }

    /// Wait until every record below `offset` is as durable as a commit would
    /// have made it.
    pub async fn wait_durable(&self, offset: Offset) -> Result<()> {
        match &self.log {
            Backend::Disk(log) => log.wait_durable(offset).await,
            #[cfg(feature = "raft")]
            Backend::Frames(frames) => frames.ensure_durable(offset).await,
        }
        .map_err(BrokerError::from)
    }

    /// Wait until a batch from [`StreamLog::begin_append`] satisfies the
    /// configured fsync policy.
    pub async fn commit(&self, pending: &PendingAppend) -> Result<()> {
        self.disk()?
            .commit(pending)
            .await
            .map_err(BrokerError::from)
    }

    /// Persist a publish batch, returning the offsets it was assigned.
    ///
    /// Returns only once the configured durability policy is satisfied: under
    /// `FsyncMode::OnCommit` the bytes are on the device before this resolves.
    pub async fn append(&self, payloads: &[Bytes]) -> Result<AppendResult> {
        let records = records(payloads, &[], &[], None, append_time_now())?;
        self.disk()?
            .append(&records)
            .await
            .map_err(BrokerError::from)
    }

    /// Replay persisted records from `start`, bounded by `max_bytes`.
    ///
    /// A read below the base offset is reported as `CursorTooOld`, not as an
    /// opaque storage failure: "those records existed and retention discarded
    /// them" is a resume outcome the caller can act on, and it is the same
    /// condition `subscribe_from` reports up front. Translating it here is what
    /// makes a trim landing *mid-replay* surface as well, rather than a short
    /// history that looks complete.
    ///
    /// Only data records are returned ([`RecordMark::is_data`]): the
    /// offsets of generation-start, trim, membership and counter records are
    /// gaps. A page is empty only at the tail, never because every record it
    /// read was one of them. A commit record is returned as its event.
    pub async fn read_from(&self, start: Offset, max_bytes: usize) -> Result<Vec<LogRecord>> {
        let records = self.read_data_from(start, max_bytes).await?;
        Ok(records
            .into_iter()
            .map(crate::commit::client_record)
            .collect())
    }

    /// [`Self::read_from`] with a commit record left whole, for a reader
    /// that applies its state updates.
    pub(crate) async fn read_data_from(
        &self,
        start: Offset,
        max_bytes: usize,
    ) -> Result<Vec<LogRecord>> {
        let mut start = start;
        loop {
            let page = self.read_log_from(start, max_bytes).await?;
            let mut records = page.records;
            records.retain(|record| record.mark.is_data());
            if !records.is_empty() || page.next <= start {
                return Ok(records);
            }
            start = page.next;
        }
    }

    /// The first client record below `until` appended at or after
    /// `at_micros`, as `(offset, append time)`. `None` when no record below
    /// `until` is that recent; a time older than the log answers with its
    /// oldest record.
    ///
    /// A binary search, so it relies on append times rising with the offset.
    /// They are the leader's wall clock: after the clock steps back the answer
    /// is near the first such record rather than exactly it.
    pub async fn offset_for_time(
        &self,
        at_micros: u64,
        until: Offset,
    ) -> Result<Option<(Offset, u64)>> {
        let (mut low, mut high) = (self.readable_base(), until);
        while low < high {
            let mid = low + (high - low) / 2;
            match self.record_time_at(mid, until).await? {
                Some((_, time)) if time < at_micros => low = mid + 1,
                _ => high = mid,
            }
        }
        if low >= until {
            return Ok(None);
        }
        self.record_time_at(low, until).await
    }

    /// The client record at or just after `offset` and below `until`. Past a
    /// generation-start record the next one can sit at or above `until`, and
    /// that is not an answer.
    async fn record_time_at(&self, offset: Offset, until: Offset) -> Result<Option<(Offset, u64)>> {
        // One byte asks for a single record; the log returns one whatever its
        // size.
        let records = self.read_from(offset, 1).await?;
        Ok(records
            .first()
            .filter(|record| record.offset < until)
            .map(|record| (record.offset, record.timestamp_micros)))
    }

    /// [`Self::read_from`] with generation-start records included. Trim
    /// records are left out, so their offsets are gaps in what this returns
    /// and a page can be empty below the tail: carry on from
    /// [`ReadPage::next`]. Replication, which must not have gaps, uses
    /// [`Self::read_replicated_from`].
    ///
    /// The pieces of a cut conditional batch are gaps too, and a page stops
    /// before an undecided batch at the tail, with `next` at its first
    /// piece. The tail is a safe end for that: every client reader also
    /// stops at its read bound, which never sits inside a batch, so a batch
    /// below it that looks whole is whole and committed. See
    /// `log::conditional`.
    pub async fn read_log_from(&self, start: Offset, max_bytes: usize) -> Result<ReadPage> {
        let range = ReadRange { start, max_bytes };
        let page = match &self.log {
            Backend::Disk(log) => log.read_range(range.clone()).await,
            #[cfg(feature = "raft")]
            Backend::Frames(frames) => frames.read_range(range.clone()).await,
        }
        .map_err(read_error)?;
        // Only a Raft log holds pieces, and only a page with one needs the
        // rule, which may read past it.
        if !page
            .records
            .iter()
            .any(|record| matches!(record.mark, RecordMark::CondPiece(_)))
        {
            return Ok(page);
        }
        match &self.log {
            Backend::Disk(log) => conditional::read_range(log, range, u64::MAX).await,
            #[cfg(feature = "raft")]
            Backend::Frames(frames) => conditional::read_range(frames, range, u64::MAX).await,
        }
        .map_err(read_error)
    }

    /// Every record the log holds, trim records included. For replication,
    /// which ships and compares the log exactly as it is: a follower places
    /// a batch's records at consecutive offsets, so a skipped record would
    /// shift every one after it.
    pub async fn read_replicated_from(
        &self,
        start: Offset,
        max_bytes: usize,
    ) -> Result<Vec<LogRecord>> {
        let range = ReadRange { start, max_bytes };
        match &self.log {
            Backend::Disk(log) => log.read_range_with_trims(range).await,
            #[cfg(feature = "raft")]
            Backend::Frames(frames) => frames.read_range_with_trims(range).await,
        }
        .map_err(read_error)
    }

    /// Just past the last client record below `tail`, stepping back over the
    /// records that are not data the log ends with, but never below
    /// `floor`. A conditional piece that is not its batch's last is stepped
    /// over too: what follows it here is not its next piece, so its batch
    /// is cut, or it ends the log and is undecided.
    ///
    /// Those records hold offsets no reader is ever handed, so a reader
    /// waiting to reach `tail` itself would wait for an event that never
    /// comes.
    pub async fn event_end(&self, floor: Offset, tail: Offset) -> Result<Offset> {
        let floor = floor.max(self.readable_base());
        let mut end = tail;
        while end > floor {
            let records = self.read_replicated_from(end - 1, 1).await?;
            match records.first() {
                Some(record) if record.offset == end - 1 && !holds_event(record.mark) => {
                    end -= 1;
                }
                _ => break,
            }
        }
        Ok(end)
    }

    /// See `DiskLog::append_at_generation_for_tests`. Not an API.
    #[cfg(any(debug_assertions, test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub async fn append_at_generation_for_tests(
        &self,
        records: &[AppendRecord],
        generation: u64,
    ) -> Result<AppendResult> {
        self.disk()?
            .append_at_generation_for_tests(records, generation)
            .await
            .map_err(BrokerError::from)
    }

    /// Write a generation-start record at the tail, durably, and return its
    /// offset. The marker a new Raft term's blank entry leaves in a record
    /// log, for tests of readers that must pass over it.
    #[cfg(test)]
    pub(crate) async fn append_generation_start_for_tests(
        &self,
        generation: u64,
    ) -> Result<Offset> {
        let record = AppendRecord {
            payload: Bytes::copy_from_slice(&generation.to_be_bytes()),
            timestamp_micros: append_time_now(),
            mark: RecordMark::GenerationStart,
            publisher: None,
            headers: None,
        };
        let appended = self
            .disk()?
            .append(std::slice::from_ref(&record))
            .await
            .map_err(BrokerError::from)?;
        Ok(appended.first_offset)
    }

    /// Where readers must stop once the log is poisoned: its durable offset.
    /// Past it may be a batch whose publish failed, which no reader should
    /// see. `None` while the log is healthy.
    pub fn poisoned_read_end(&self) -> Option<Offset> {
        let poisoned = on_log!(self, log => log.is_poisoned(), frames => frames.is_poisoned());
        poisoned.then(|| self.durable_offset())
    }

    /// Whether `offset` is known to hold nothing a consumer group ever hands
    /// out: a group entry, a generation start, a trim record or a piece of a
    /// cut batch. False for a data record, and whenever the log cannot say:
    /// at or past the tail, past a poisoned flush, below the base, or an
    /// undecided batch. Classified with the same raw read a group poll uses
    /// to skip such offsets, so a settle for one can be refused.
    pub async fn holds_no_client_record(&self, offset: Offset) -> Result<bool> {
        let end = self
            .tail_offset()
            .await?
            .min(self.poisoned_read_end().unwrap_or(Offset::MAX));
        if offset >= end || offset < self.readable_base() {
            return Ok(false);
        }
        let page = match self.read_log_from(offset, 1).await {
            Ok(page) => page,
            Err(BrokerError::CursorTooOld { .. }) => return Ok(false),
            Err(err) => return Err(err),
        };
        Ok(match page.records.first() {
            Some(record) if record.offset == offset => !record.mark.is_data(),
            // The read passed over `offset` without returning it.
            _ => page.next > offset,
        })
    }

    /// How far below `tail` a reader may go and see only records that will
    /// stay. Under `FsyncMode::OnCommit` a publish completes only once its
    /// record is synced, so a record written but not synced is not one yet.
    pub fn readable_end(&self, tail: Offset) -> Offset {
        match self.fsync_mode() {
            FsyncMode::OnCommit => tail.min(self.durable_offset()),
            FsyncMode::None | FsyncMode::Periodic { .. } => tail,
        }
    }

    /// Offset the next published record will take.
    pub async fn tail_offset(&self) -> Result<Offset> {
        match &self.log {
            Backend::Disk(log) => log.tail_offset().await,
            #[cfg(feature = "raft")]
            Backend::Frames(frames) => frames.tail_offset().await,
        }
        .map_err(BrokerError::from)
    }

    /// [`StreamLog::tail_offset`], after every append already started has
    /// landed, including one whose caller was cancelled.
    pub async fn settled_tail_offset(&self) -> Result<Offset> {
        match &self.log {
            Backend::Disk(log) => log.settled_tail_offset().await,
            // The Raft log writes an entry before it answers, so nothing
            // is in flight past the tail.
            #[cfg(feature = "raft")]
            Backend::Frames(frames) => frames.tail_offset().await,
        }
        .map_err(BrokerError::from)
    }

    /// Oldest offset still on disk.
    ///
    /// Rises as retention trims the head, so this is the floor a resuming
    /// subscriber can ask for: anything below it has been discarded and must be
    /// reported rather than silently skipped.
    /// Drop every record at or after `offset`.
    ///
    /// For replication's divergence repair, which is the only caller: a
    /// follower discards an uncommitted suffix left by a leader that is gone.
    /// Bounded by the generation history — see `docs/replication-design.md`.
    pub async fn truncate(&self, offset: Offset) -> Result<()> {
        self.disk()?
            .truncate(offset)
            .await
            .map_err(BrokerError::from)
    }

    /// The tail as far as every record below it has been acknowledged, or
    /// may be: what the log itself has committed, before any quorum.
    ///
    /// Under `FsyncMode::OnCommit` an append is acknowledged only once it is
    /// on the device, so a record past the durable offset is still in flight
    /// and may yet fail. Under the other modes Felix acknowledges before the
    /// sync, so everything written is as committed as it will get here.
    pub(crate) async fn acknowledged_tail(&self) -> Result<Offset> {
        let tail = self.tail_offset().await?;
        Ok(match self.fsync_mode() {
            FsyncMode::OnCommit => tail.min(self.durable_offset()),
            _ => tail,
        })
    }

    /// Cut this log back to `offset`, below its commit offset if need be,
    /// to put a copy back as it stood at a backup point. Offline only; see
    /// `DiskLog::restore_to`.
    pub async fn restore_to(&self, offset: Offset) -> Result<()> {
        self.disk()?
            .restore_to(offset)
            .await
            .map_err(BrokerError::from)
    }

    /// Discard this log and start again, empty, at `base_offset`.
    ///
    /// For a follower rebuilding a diverged copy of a shard; see
    /// `DiskLog::reset_to`.
    pub async fn rebuild_at(&self, base_offset: Offset) -> Result<()> {
        self.disk()?
            .reset_to(base_offset)
            .await
            .map_err(BrokerError::from)
    }

    /// Note that `generation` begins at `start_offset`.
    pub fn record_generation(&self, generation: u64, start_offset: Offset) -> Result<bool> {
        self.disk()?
            .record_generation(generation, start_offset)
            .map_err(BrokerError::from)
    }

    /// Note that this broker leads the log at `generation`. See
    /// `DiskLog::lead_at`.
    pub fn lead_at(&self, generation: u64) {
        // No leader state on a frame log: Raft keeps the vote.
        if let Some(log) = self.disk_log() {
            log.lead_at(generation);
        }
    }

    /// The highest generation a leader of this shard was accepted at here.
    pub fn accepted_generation(&self) -> u64 {
        // A frame log accepts no generation of its own; Raft keeps the vote.
        self.disk_log().map_or(0, DiskLog::accepted_generation)
    }

    /// The leader that generation was accepted from, if one was named.
    pub fn accepted_leader(&self) -> Option<std::sync::Arc<str>> {
        self.disk_log().and_then(DiskLog::accepted_leader)
    }

    /// Accept `leader` at `generation`; a raised one is on disk on return.
    /// See `DiskLog::accept_generation`.
    pub async fn accept_generation(
        &self,
        generation: u64,
        leader: Option<&str>,
    ) -> Result<felix_storage::disk_log::GenerationCheck> {
        self.disk()?
            .accept_generation(generation, leader)
            .await
            .map_err(BrokerError::from)
    }

    /// Whether the accepted generation was given up. See `DiskLog::gave_up`.
    pub fn gave_up(&self) -> bool {
        self.disk_log().is_some_and(DiskLog::gave_up)
    }

    /// One past the last record known committed; truncation and rebuild
    /// refuse to cut below it.
    pub fn commit_offset(&self) -> Offset {
        on_log!(self, log => log.commit_offset(), frames => frames.committed_offset())
    }

    /// Record that every record below `offset` is committed.
    ///
    /// Refused on a frame log: its commit id moves only with the Raft log's
    /// `save_committed`, which openraft awaits before it applies. The one
    /// caller, a head trim's answer, never reaches a frame log, because a
    /// frame log is always an engine log and a trim there is refused first.
    pub async fn advance_commit_offset(&self, offset: Offset) -> Result<()> {
        self.disk()?
            .advance_commit_offset(offset)
            .await
            .map_err(BrokerError::from)
    }

    /// Raise the commit offset in memory only; see
    /// `DiskLog::note_commit_offset`.
    pub fn note_commit_offset(&self, offset: Offset) {
        // A frame log's commit id is the Raft log's to raise.
        if let Some(log) = self.disk_log() {
            log.note_commit_offset(offset);
        }
    }

    /// Keep retention and compaction below the commit offset, for a log
    /// replicated under `Quorum`. Survives a restart. See
    /// `DiskLog::hold_retention_at_commit`.
    pub async fn hold_retention_at_commit(&self, hold: bool) -> Result<()> {
        self.disk()?
            .hold_retention_at_commit(hold)
            .await
            .map_err(BrokerError::from)
    }

    /// Where each leadership generation began here, oldest first.
    pub fn generations(&self) -> Vec<felix_storage::log::Epoch> {
        // A frame log's writers are in its frames, not in a history.
        self.disk_log().map_or_else(Vec::new, DiskLog::generations)
    }

    /// Whether [`Self::generations`] labels every record in `first..=last`.
    /// See `DiskLog::labels_known`.
    pub fn labels_known(&self, first: Offset, last: Offset) -> bool {
        self.disk_log()
            .is_some_and(|log| log.labels_known(first, last))
    }

    /// Where the oldest segment starts. Replication ships from here; a
    /// reader starts at [`Self::readable_base`].
    pub fn physical_base(&self) -> Offset {
        on_log!(self, log => log.base_offset(), frames => frames.base_offset())
    }

    /// The oldest offset a reader is served: the higher of
    /// [`Self::physical_base`] and the head floor trims set. A read below it
    /// is [`BrokerError::CursorTooOld`].
    pub fn readable_base(&self) -> Offset {
        on_log!(self, log => log.readable_base(), frames => frames.readable_base())
    }

    /// The trim record that set the head floor, if one applies.
    pub fn head_trim(&self) -> Option<felix_storage::disk_log::HeadTrim> {
        on_log!(self, log => log.head_trim(), frames => frames.head_trim())
    }

    /// The highest floor of trims a Raft log holds that its member has not
    /// seen committed. Their leader may already have answered them, so the
    /// floor is not yet the one readers below it must get.
    pub(crate) fn raft_pending_trim_floor(&self) -> Option<Offset> {
        match &self.log {
            // Every Raft group's log is a frame log.
            Backend::Disk(_) => None,
            #[cfg(feature = "raft")]
            Backend::Frames(frames) => frames.pending_trim_floor(),
        }
    }

    /// Why a reader passing over the offsets `run` gets none of them: lost
    /// in a re-form when any lies in the range its epoch records as lost,
    /// else skipped by it when any lies in its jump, else a removal. A run
    /// that holds more than one kind reports the more serious.
    #[cfg_attr(not(feature = "raft"), allow(unused_variables))]
    pub fn skip_reason(&self, run: std::ops::Range<Offset>) -> felix_wire::SkipReason {
        match &self.log {
            Backend::Disk(_) => felix_wire::SkipReason::Removed,
            #[cfg(feature = "raft")]
            Backend::Frames(frames) => {
                use felix_storage::raft_log::frame_log::ReformSkip;
                match frames.reform_skip(run.clone()).filter(|_| !run.is_empty()) {
                    Some(ReformSkip::Lost) => {
                        // Acknowledged records are gone; say so once per log.
                        if !self
                            .reported_loss
                            .swap(true, std::sync::atomic::Ordering::Relaxed)
                        {
                            tracing::warn!(
                                from = run.start,
                                to = run.end,
                                "a reader passed offsets a re-form lost: they were committed, \
                                 and the copy the group re-formed from did not hold them"
                            );
                        }
                        felix_wire::SkipReason::LostInReform
                    }
                    Some(ReformSkip::Skipped) => felix_wire::SkipReason::SkippedByReform,
                    None => felix_wire::SkipReason::Removed,
                }
            }
        }
    }

    /// [`BrokerError::CursorTooOld`] for a read from `requested`, below
    /// `oldest`, with the headers of the trim that set the floor when one
    /// did.
    pub(crate) fn too_old(&self, oldest: Offset, requested: Offset) -> BrokerError {
        BrokerError::CursorTooOld {
            oldest,
            requested,
            trim_headers: self.head_trim().map(|trim| trim.headers),
        }
    }

    /// Whether the shard was closed under this handle; see
    /// [`DurableStorage::close_stream`].
    pub(crate) fn is_closed(&self) -> bool {
        on_log!(self, log => log.is_closed(), frames => frames.is_closed())
    }

    /// Run one retention pass now rather than waiting for the timer.
    ///
    /// Returns the number of segments deleted. Retention normally runs on its
    /// own schedule; this exists so an operator can reclaim space immediately,
    /// and so tests can observe a trim deterministically.
    pub async fn enforce_retention_now(&self) -> Result<usize> {
        // A frame log's segments go only by a Raft purge.
        self.disk()?
            .enforce_retention_now()
            .await
            .map(|outcome| outcome.segments_deleted)
            .map_err(BrokerError::from)
    }

    /// Exclusive bound on offsets that survive a crash right now.
    pub fn durable_offset(&self) -> Offset {
        on_log!(self, log => log.durable_offset(), frames => frames.durable_offset())
    }

    /// Bytes written but not yet flushed to the device.
    pub fn unsynced_bytes(&self) -> u64 {
        // A frame log does not count them.
        self.disk_log().map_or(0, DiskLog::unsynced_bytes)
    }

    /// How many flushes this log has issued. Group commit shows up as far
    /// fewer flushes than appends when appends arrive together.
    pub fn flushes(&self) -> u64 {
        self.disk_log().map_or(0, DiskLog::flushes)
    }

    /// Force a flush regardless of the configured policy.
    pub async fn sync(&self) -> Result<()> {
        match &self.log {
            Backend::Disk(log) => log.sync().await,
            #[cfg(feature = "raft")]
            Backend::Frames(frames) => frames.sync().await,
        }
        .map_err(BrokerError::from)
    }
}

/// One timestamp for the batch: the records were published together, and
/// reading the clock per record costs more than the precision is worth.
fn records(
    payloads: &[Bytes],
    marks: &[RecordMark],
    publishers: &[Option<Bytes>],
    headers: Option<&[Option<Bytes>]>,
    timestamp_micros: u64,
) -> Result<Vec<AppendRecord>> {
    if payloads.is_empty() {
        return Err(BrokerError::Storage(
            "cannot append an empty publish batch".to_string(),
        ));
    }
    let marks = marks
        .iter()
        .copied()
        .chain(std::iter::repeat(RecordMark::None));
    Ok(payloads
        .iter()
        .zip(marks)
        .enumerate()
        .map(|(index, (payload, mark))| AppendRecord {
            payload: payload.clone(),
            timestamp_micros,
            mark,
            publisher: publishers.get(index).cloned().flatten(),
            headers: headers
                .and_then(|headers| headers.get(index).cloned().flatten())
                .map(Box::new),
        })
        .collect())
}

/// The time an append made now stores: microseconds since the Unix epoch on
/// this broker's clock.
pub fn append_time_now() -> u64 {
    felix_common::clock::system_time()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0)
}

/// Whether a record at the end of a log may be a client record, for
/// [`StreamLog::event_end`]: data, and not a piece whose batch goes on.
fn holds_event(mark: RecordMark) -> bool {
    match mark {
        RecordMark::CondPiece(piece) => piece.is_last(),
        mark => mark.is_data(),
    }
}

fn read_error(err: felix_storage::StorageError) -> BrokerError {
    match err {
        felix_storage::StorageError::Trimmed {
            requested,
            oldest,
            trim_headers,
        } => BrokerError::CursorTooOld {
            oldest,
            requested,
            trim_headers,
        },
        other => BrokerError::from(other),
    }
}

#[cfg(test)]
pub(crate) mod tests;
