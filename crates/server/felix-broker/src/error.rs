//! The broker's error type.

/// Why a broker operation failed.
#[derive(thiserror::Error, Debug)]
pub enum BrokerError {
    #[error("topic capacity too large")]
    CapacityTooLarge,
    /// A read below where the shard's history now starts: retention removed
    /// it, or a head trim set a floor above it. `trim_headers` are the
    /// headers of the trim that set the floor, when one did, so a writer
    /// fenced by a newer trim can tell who trimmed past it.
    #[error("cursor too old (oldest {oldest}, requested {requested})")]
    CursorTooOld {
        oldest: u64,
        requested: u64,
        trim_headers: Option<bytes::Bytes>,
    },
    /// A resume asked to start past the end of the stream.
    ///
    /// Distinct from `CursorTooOld` because the remedy is the opposite: the
    /// client is ahead of the log, not behind it, and silently starting at the
    /// tail would deliver records it explicitly skipped past.
    #[error("cursor is past the tail (tail {tail}, requested {requested})")]
    CursorInFuture { requested: u64, tail: u64 },
    #[error("stream not found: tenant={tenant_id} namespace={namespace} stream={stream}")]
    StreamNotFound {
        tenant_id: String,
        namespace: String,
        stream: String,
    },
    #[error("stream handle {0} is no longer active")]
    StreamHandleInactive(u64),
    #[error(
        "changing stream durability requires removal and recreation: tenant={tenant_id} namespace={namespace} stream={stream} current={current} requested={requested}"
    )]
    DurabilityChangeRequiresRecreate {
        tenant_id: String,
        namespace: String,
        stream: String,
        current: bool,
        requested: bool,
    },
    #[error("tenant not found: {0}")]
    TenantNotFound(String),
    #[error("namespace not found: tenant={tenant_id} namespace={namespace}")]
    NamespaceNotFound {
        tenant_id: String,
        namespace: String,
    },
    /// Historical replay was requested for a stream that keeps no history on
    /// disk. Its records live only in the bounded in-memory replay ring, which
    /// is reachable through `subscribe_with_cursor`.
    #[error("stream {tenant_id}/{namespace}/{stream} is not durable and has no persisted history")]
    StreamNotDurable {
        tenant_id: String,
        namespace: String,
        stream: String,
    },
    /// The stream asks for durability but this broker has none configured.
    ///
    /// Separate from [`BrokerError::Storage`] because the two want opposite
    /// handling: this is a static misconfiguration that will not resolve on
    /// retry and affects only the stream naming it, while a storage failure
    /// means the disk is in an unknown state and must never be shrugged off.
    #[error(
        "stream {tenant_id}/{namespace}/{stream} is marked durable but this broker has no durable storage configured"
    )]
    DurableStorageNotConfigured {
        tenant_id: String,
        namespace: String,
        stream: String,
    },
    /// Durable storage refused or failed a write, or a log failed to recover.
    /// A publish that hits this is never acknowledged: the record is not on
    /// disk, so claiming otherwise would be the one failure mode durability
    /// exists to prevent.
    #[error("durable storage error: {0}")]
    Storage(String),
    /// The disk or quota under durable storage is full. Nothing was written,
    /// so the same request can succeed once space is freed.
    #[error("durable storage is full: {0}")]
    StorageFull(String),
    /// This broker takes no new data for the tenant, for the reason given.
    /// Refused before the write had any effect: no offset, no sequence and
    /// nothing in the log. Unlike [`BrokerError::StorageFull`], which reports
    /// a write the disk failed.
    #[error("{limit}; nothing was written")]
    StorageRefused { limit: crate::StorageLimit },
    /// The broker ran out of file descriptors opening a log. Nothing was
    /// opened, so the same request can succeed once files close.
    #[error("durable storage: {0}")]
    OpenFileLimit(String),
    /// A shard could not open because its tenant's encryption key is not held
    /// here, or the tenant's status is not known yet. Nothing was opened or
    /// written, and the shard's data is untouched; the open succeeds once the
    /// key arrives from the control plane.
    #[error("tenant encryption key unavailable: {0}")]
    TenantKeyUnavailable(String),
    /// A copied record names a writer generation below the one of the record
    /// before it in this log. Nothing was written. [`replication::apply`]
    /// answers it as a [`Divergence`](crate::replication::Divergence).
    ///
    /// [`replication::apply`]: crate::replication::apply
    #[error(
        "the record at {offset} was written at generation {generation}, below {floor}, the generation of the record before it"
    )]
    GenerationBelowFloor {
        offset: u64,
        generation: u64,
        floor: u64,
    },
    /// This log stamps each record with the generation that wrote it and the
    /// batch cannot say which that was. Nothing was written.
    #[error("cannot name the generation that wrote the records: {0}")]
    WriterUnknown(String),
    /// An idempotent batch skipped ahead of the sequence this broker expected.
    /// What was skipped is not here, so continuing past it would leave a hole
    /// the producer believes is filled.
    #[error("sequence gap: expected {expected}")]
    SequenceGap { expected: u64 },
    /// An idempotent batch from a producer this broker holds no sequence for,
    /// and not its first. Nothing can be checked against.
    #[error("unknown producer {producer_id}: nothing to check its sequence against")]
    UnknownProducer { producer_id: u64 },
    /// An idempotent batch re-sent from further back than this broker
    /// remembers, so whether it was appended cannot be told.
    #[error("sequence {sequence} is older than the window this broker keeps")]
    SequenceExpired { sequence: u64 },
    /// An idempotent batch under a sequence this broker already holds a
    /// different batch for. It is not a re-send, so it was not written, and
    /// answering it as a duplicate would report records as written that are
    /// not. Only returned to a caller that asked for [`SequenceReuse::Refuse`].
    ///
    /// [`SequenceReuse::Refuse`]: crate::SequenceReuse::Refuse
    #[error("sequence {sequence} already holds a batch with different payloads")]
    SequenceReused { sequence: u64 },
    /// A consumer settled a group offset this broker never handed out. `next`
    /// is the lowest offset not yet handed out; nothing at or above it can be
    /// acknowledged or handed back.
    #[error("offset {offset} was not handed out by this group (next is {next})")]
    GroupOffsetNotHandedOut { offset: u64, next: u64 },
    /// A consumer asked to extend a group claim that no longer stands: it
    /// lapsed, the record was handed out again, or the group's state was
    /// rebuilt since. The record is owed to the group, not to this consumer.
    #[error("the claim on offset {offset} no longer stands")]
    GroupClaimLapsed { offset: u64 },
    /// The shard's log was reset (this broker became a follower, or its log
    /// was rebuilt) while the publish waited for its turn. Nothing reached
    /// the ring or a subscriber, but the records were written to the old log,
    /// so whether they survive is unknown.
    #[error("the shard's log was reset before the publish at offset {first_offset} completed")]
    PublishSuperseded { first_offset: u64 },
    /// This broker cannot say what is committed on the shard, so it serves no
    /// read that depends on it. Retry: here once it can, or on the shard's
    /// owner.
    #[error("reads of {stream} shard {shard} are unavailable here: {reason}")]
    NotReadable {
        stream: String,
        shard: u32,
        reason: NotReadable,
    },
    /// A commit record's payload does not decode.
    #[error("malformed commit record: {0}")]
    MalformedCommit(String),
    /// A consumer group's Raft entry does not decode.
    #[error("malformed group entry: {0}")]
    MalformedGroupEntry(String),
    /// Commits and their state live in the shard's log, so a stream without
    /// one has nowhere to put them.
    #[error("an atomic commit needs a durable stream")]
    CommitNeedsDurableStream,
    /// A conditional publish or commit expected the shard's next offset to be
    /// `expected`, and it is `tail`. Nothing was written and no offset was
    /// consumed.
    #[error("expected the shard's next offset to be {expected}, but it is {tail}")]
    OffsetMismatch { expected: u64, tail: u64 },
    /// A conditional publish with no records. The check is made by writing,
    /// so an empty batch would check nothing.
    #[error("a conditional publish needs at least one record")]
    EmptyConditionalPublish,
    /// An expected offset needs offsets, and a stream with no log has none.
    #[error("an expected offset needs a durable stream")]
    ExpectedOffsetNeedsDurableStream,
    /// A head trim asked for a floor past the offset its own record would
    /// take, which would hide records written after it. Nothing was written.
    #[error("cannot trim below {before}: the trim record would land at {offset}")]
    TrimPastTail { before: u64, offset: u64 },
    /// A head trim on a stream with no log. Nothing was written.
    #[error("a head trim needs a durable stream")]
    TrimNeedsDurableStream,
    /// A head trim on a stream that holds atomic commits, whose state lives
    /// in the records a trim would remove. Nothing was written, and no later
    /// trim will be.
    #[error("a stream holding atomic commits cannot be trimmed")]
    TrimOnCommitStream,
    /// A head trim on a stream with an atomic commit whose outcome is not
    /// known yet. Nothing was written. If the commit lands, later trims are
    /// [`Self::TrimOnCommitStream`]; if it is refused, they go through.
    #[error("an atomic commit on the stream is still in flight, so it cannot be trimmed yet")]
    TrimBehindCommit,
    /// Head trims are not enabled here: the broker is in a cluster whose
    /// fleet has not finalized `head_trim`, or has not said yet whether it
    /// runs alone. Nothing was written.
    #[error("head trims are not enabled on this broker (finalize `{feature}`)")]
    HeadTrimNotEnabled {
        /// The fleet feature still to finalize: `head_trim`, or
        /// `raft_head_trim` for a shard on Raft.
        feature: &'static str,
    },
    /// A publish carried record headers and this broker does not accept
    /// them: the operator turned them off, or the broker is in a cluster
    /// whose fleet has not finalized `record_headers`, or, for a shard on
    /// Raft, `raft_record_headers`. Nothing was written.
    #[error("record headers are not enabled on this broker (finalize `{feature}`)")]
    RecordHeadersNotEnabled {
        /// The fleet feature still to finalize.
        feature: &'static str,
    },
    /// A head trim waited too long for the committed mark or the replay ring.
    /// A trim already claimed may still land; re-read the tail before retrying.
    #[error("the head trim at offset {offset} was not acknowledged in time")]
    TrimTimedOut { offset: u64 },
    /// The shard's state view could not be rebuilt because commits kept
    /// landing while it read. Retry.
    #[error("the shard's state is being rebuilt; retry")]
    StateViewBusy,
    /// The shard's state cannot be read here yet, for the reason given.
    #[error("the shard's state is not readable here: {0}")]
    StateNotReadable(NotReadable),
    /// Leading a shard again found a release of its held batches still
    /// running, most likely a fanout waiting on a slow subscriber. Nothing
    /// changed; retry.
    #[error("the shard's held batches are still being released; retry")]
    ReleaseInFlight,
    /// The stream's log belongs to its shard's engine (a shard on Raft),
    /// which does not take this kind of write. Nothing was written.
    #[error("a stream on Raft does not take {what}")]
    NotOnEngineStream { what: &'static str },
    /// Durable streams on this broker are opened by their shard's engine,
    /// and it has not opened this one here. Retry, here or on the shard's
    /// leader.
    #[error("stream {stream} shard {shard} is not open on this broker yet; retry")]
    ShardNotOpen { stream: String, shard: u32 },
    /// The engine has not settled the oldest batch handed to it within the
    /// time given, so it is taking no more: most likely a leader cut off
    /// from its majority. Nothing was written; retry.
    #[error("the shard's engine has not settled a batch for {waited:?}; retry")]
    ProposalsStalled { waited: std::time::Duration },
    /// The engine took the write but its wait for the commit ended without
    /// one: it may still commit, under this leader or the next. `timed_out`
    /// when the wait ran out rather than the leader stopping.
    #[error("the write was proposed and may still commit: {detail}")]
    WriteUnsettled { timed_out: bool, detail: String },
}

/// Why [`BrokerError::NotReadable`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum NotReadable {
    /// The shard was just taken and has no committed mark yet.
    #[error("no committed mark yet for this leadership")]
    Settling,
    /// The lease lapsed or the shard is led elsewhere.
    #[error("this broker is not serving the shard")]
    Refused,
    /// This read is served by the shard's leader: a follower here could
    /// start it below a head trim it has not heard of yet.
    #[error("this read is served by the shard's leader")]
    OnLeader,
}

/// Shorthand for results carrying a [`BrokerError`].
pub type Result<T> = std::result::Result<T, BrokerError>;

impl From<felix_storage::StorageError> for BrokerError {
    fn from(err: felix_storage::StorageError) -> Self {
        match err {
            felix_storage::StorageError::Full(_) => BrokerError::StorageFull(err.to_string()),
            _ if err.key_unavailable() => BrokerError::TenantKeyUnavailable(err.to_string()),
            _ if err.is_open_file_limit() => BrokerError::OpenFileLimit(err.to_string()),
            felix_storage::StorageError::GenerationBelowFloor {
                offset,
                generation,
                floor,
            } => BrokerError::GenerationBelowFloor {
                offset,
                generation,
                floor,
            },
            felix_storage::StorageError::WriterUnknown(detail) => {
                BrokerError::WriterUnknown(detail.to_string())
            }
            other => BrokerError::Storage(other.to_string()),
        }
    }
}

#[cfg(test)]
mod tests;
