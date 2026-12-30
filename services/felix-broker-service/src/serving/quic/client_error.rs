//! What a client is told when its request fails.
//!
//! Every failure site states a code through [`ClientError`], and the writer
//! decides per control stream how the code reaches the wire. Every client is
//! in the baseline and offers `FEATURE_ERROR_CODES`, so every client gets the
//! code. See the error-code table in `docs/protocol.md`.

use felix_broker::StorageLimit;
use felix_wire::{ErrorCode, ErrorDetail, Message, RetryClass};

use crate::serving::forward::ForwardError;
use crate::shards::lifecycle::fence::Fenced;
use crate::shards::routing::Reason;

/// What a `moving` refusal suggests waiting. A switch-over is normally tens of
/// milliseconds; a move still going after the hold window is not one that the
/// next millisecond will finish.
const MOVING_RETRY_AFTER_MS: u64 = 100;
/// `detail.reason` on an `overloaded` refusal caused by the tenant's quota
/// rather than the broker's own load.
pub(crate) const TENANT_QUOTA_REASON: &str = "tenant_quota";
/// `detail.reason` on an `overloaded` refusal because the publish queue had
/// no room for the tenant.
pub(crate) const QUEUE_FULL_REASON: &str = "publish_queue_full";
/// `detail.reason` on a `limit_exceeded` refusal of a cache put or counter
/// add because the cache shard's state is at its bound.
pub(crate) const CACHE_FULL_REASON: &str = "cache_full";
/// What a publish refused for a full queue is told to wait. Room comes back as
/// fast as claims run, so the hint is short; it is there so a client backs off
/// at all rather than resending into the same full queue.
const QUEUE_FULL_RETRY_AFTER_MS: u64 = 10;
/// What a write refused for a storage quota or a low disk is told to wait.
/// Room comes back when data is trimmed or retained away, not in moments, and
/// a client that will not wait this long hears about it at once.
const STORAGE_RETRY_AFTER_MS: u64 = 30_000;
/// Fixed client-facing sentences for storage errors so data-root paths and OS
/// details stay in the broker log rather than reaching clients (#3218).
const STORAGE_ERROR_MESSAGE: &str = "durable storage error";
const STORAGE_FULL_MESSAGE: &str = "durable storage is full";
const OPEN_FILE_LIMIT_MESSAGE: &str = "durable storage open file limit reached";
const TENANT_KEY_UNAVAILABLE_MESSAGE: &str = "tenant encryption key unavailable";

/// A failed request, as the client will see it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ClientError {
    code: ErrorCode,
    retry: RetryClass,
    detail: Option<ErrorDetail>,
    message: String,
}

impl ClientError {
    /// An error with the code's default retry class.
    pub(crate) fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            retry: code.default_retry(),
            code,
            detail: None,
            message: message.into(),
        }
    }

    pub(crate) fn unauthenticated(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unauthenticated, message)
    }

    /// The stream's credential, or the one presented, was revoked.
    pub(crate) fn revoked() -> Self {
        Self::new(ErrorCode::Revoked, "credential revoked")
    }

    pub(crate) fn forbidden(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Forbidden, message)
    }

    pub(crate) fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::NotFound, message)
    }

    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidRequest, message)
    }

    /// An `Auth` that did not offer the whole 0.8 baseline, naming what it
    /// lacked as `(flags, features, features_hi)`.
    pub(crate) fn below_baseline((flags, features, features_hi): (u16, u32, u32)) -> Self {
        Self::new(
            ErrorCode::BelowBaseline,
            format!(
                "client does not offer the 0.8 baseline: missing flags {flags:#06x}, \
                 features {features:#010x}, features_hi {features_hi:#010x}"
            ),
        )
    }

    pub(crate) fn overloaded(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Overloaded, message)
    }

    pub(crate) fn limit_exceeded(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::LimitExceeded, message)
    }

    /// A cache put or counter add refused because its shard holds as much
    /// as one can; nothing was written. `limit_exceeded` and `fatal`: the
    /// same write fails the same way until deletes or expiries of values
    /// free room (counters are never freed, #3243), which an older client already treats as a refusal, not an outage.
    pub(crate) fn cache_full(message: impl Into<String>) -> Self {
        Self::limit_exceeded(message).with_reason(CACHE_FULL_REASON)
    }

    /// A frame over the stream's frame limit; it was not read. The limit
    /// goes in the detail so a client can size its next request.
    pub(crate) fn frame_too_large(length: usize, limit: usize) -> Self {
        let mut error = Self::limit_exceeded(format!(
            "frame of {length} bytes exceeds the limit of {limit} bytes"
        ))
        .with_reason(felix_wire::limit_reason::FRAME_TOO_LARGE);
        error
            .detail
            .get_or_insert_with(ErrorDetail::default)
            .limit_bytes = Some(limit as u64);
        error
    }

    pub(crate) fn draining(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Draining, message)
    }

    /// The tenant is over its publish quota; nothing was queued. `overloaded`
    /// because that is what an older client already backs off on, with a
    /// reason and a wait for one that reads them.
    pub(crate) fn tenant_quota(wait: std::time::Duration) -> Self {
        let millis = (wait.as_millis() as u64).max(1);
        Self::overloaded(format!(
            "tenant publish quota exceeded; retry in {millis} ms"
        ))
        .with_reason(TENANT_QUOTA_REASON)
        .with_retry_after(millis)
    }

    /// The publish queue had no room for the tenant; nothing was queued.
    /// `overloaded`, which every client already backs off on and retries.
    /// Keeps the words "publish queue full" for clients that match on text.
    pub(crate) fn queue_full() -> Self {
        Self::overloaded(format!(
            "publish queue full; retry in {QUEUE_FULL_RETRY_AFTER_MS} ms"
        ))
        .with_reason(QUEUE_FULL_REASON)
        .with_retry_after(QUEUE_FULL_RETRY_AFTER_MS)
    }

    /// This broker takes no new data for the tenant; nothing was written. A
    /// quota is `limit_exceeded`, which an older client already treats as a
    /// refusal, with a retry class saying it can pass: a trim or retention
    /// makes room. A low disk is the operator's to fix, so it does not blame
    /// the tenant.
    pub(crate) fn storage_refused(limit: StorageLimit, message: impl Into<String>) -> Self {
        let error = match limit {
            StorageLimit::Tenant => {
                Self::limit_exceeded(message).with_reason(felix_wire::limit_reason::STORAGE_QUOTA)
            }
            StorageLimit::Namespace => Self::limit_exceeded(message)
                .with_reason(felix_wire::limit_reason::NAMESPACE_STORAGE_QUOTA),
            StorageLimit::Disk => {
                Self::overloaded(message).with_reason(felix_wire::overloaded_reason::DISK_LOW)
            }
        };
        error
            .with_retry(RetryClass::RetryAfter)
            .with_retry_after(STORAGE_RETRY_AFTER_MS)
    }

    /// A failure inside the broker whose effect on the request is unknown.
    /// Sites where nothing could have been applied say so with
    /// [`Self::with_retry`].
    pub(crate) fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    /// A durable storage failure. The raw detail goes to the broker log so
    /// filesystem paths and OS errors never reach the client (#3218).
    pub(crate) fn storage(detail: impl std::fmt::Display) -> Self {
        tracing::warn!(detail = %detail, "durable storage error on client request");
        Self::new(ErrorCode::Storage, STORAGE_ERROR_MESSAGE)
    }

    /// The shard cannot be served right now, and why.
    ///
    /// A shard that is moving has already been waited on for the hold window,
    /// so the client is told to pause briefly rather than retry at once.
    pub(crate) fn unavailable(reason: &Reason, message: impl Into<String>) -> Self {
        let error = Self::new(ErrorCode::ShardUnavailable, message).with_reason(reason.wire_name());
        match reason {
            Reason::Moving => error.with_retry_after(MOVING_RETRY_AFTER_MS),
            _ => error,
        }
    }

    /// Put `context` in front of the message, as `"{context}: {message}"`.
    pub(crate) fn prefixed(mut self, context: &str) -> Self {
        self.message = format!("{context}: {}", self.message);
        self
    }

    /// This broker's authority over the shard lapsed before it wrote anything.
    pub(crate) fn fenced(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::ShardUnavailable, message)
            .with_reason(felix_wire::shard_unavailable_reason::FENCED)
    }

    /// Keep the code, say it in `message`.
    pub(crate) fn reworded(mut self, message: impl Into<String>) -> Self {
        self.message = message.into();
        self
    }

    pub(crate) fn with_retry(mut self, retry: RetryClass) -> Self {
        self.retry = retry;
        self
    }

    fn with_reason(mut self, reason: &str) -> Self {
        self.detail.get_or_insert_with(ErrorDetail::default).reason = Some(reason.to_string());
        self
    }

    fn with_retry_after(mut self, millis: u64) -> Self {
        self.detail
            .get_or_insert_with(ErrorDetail::default)
            .retry_after_ms = Some(millis);
        self
    }

    pub(crate) fn code(&self) -> &ErrorCode {
        &self.code
    }

    pub(crate) fn retry(&self) -> RetryClass {
        self.retry
    }

    pub(crate) fn detail(&self) -> Option<&ErrorDetail> {
        self.detail.as_ref()
    }

    pub(crate) fn message(&self) -> &str {
        &self.message
    }

    /// Classify an error that came up from below the serving layer.
    ///
    /// Looks through the whole chain for a type that says what happened; what
    /// matches nothing is `internal`, whose retry class admits the request may
    /// have been applied. The message is always the error's own text, so a
    /// client without codes sees exactly what it saw before.
    pub(crate) fn from_anyhow(err: &anyhow::Error) -> Self {
        let message = err.to_string();
        for cause in err.chain() {
            if let Some(known) = cause.downcast_ref::<ClientError>() {
                return known.clone();
            }
            if let Some(refused) = cause.downcast_ref::<Fenced>() {
                return Self::from(*refused).reworded(message);
            }
            if let Some(broker) = cause.downcast_ref::<felix_broker::BrokerError>() {
                return Self::classify_broker(broker, message);
            }
            if let Some(quorum) = cause.downcast_ref::<felix_replication::engine::CommitError>() {
                let code = match quorum {
                    felix_replication::engine::CommitError::TimedOut { .. } => {
                        ErrorCode::QuorumTimeout
                    }
                    felix_replication::engine::CommitError::LeadershipLost { .. } => {
                        ErrorCode::LeadershipLost
                    }
                    // Refused before anything was appended: sent again, it
                    // cannot be written twice.
                    felix_replication::engine::CommitError::NotAppended { .. } => {
                        return Self::new(ErrorCode::ShardUnavailable, message)
                            .with_reason(felix_wire::shard_unavailable_reason::NOT_READY);
                    }
                    // A known refusal, as the hybrid's is.
                    felix_replication::engine::CommitError::OffsetMismatch { .. }
                    | felix_replication::engine::CommitError::TooLarge { .. }
                    | felix_replication::engine::CommitError::TooManyRecords { .. } => {
                        return Self::invalid(message).with_retry(RetryClass::Fatal);
                    }
                };
                return Self::new(code, message);
            }
            if let Some(forward) = cause.downcast_ref::<ForwardError>() {
                return Self::classify_forward(forward, message);
            }
        }
        Self::internal(message)
    }

    /// A publish that never reached the queue: the fence refused it at
    /// admission, or the queue had no room.
    pub(crate) fn not_enqueued(err: &anyhow::Error) -> Self {
        if let Some(known) = err.downcast_ref::<ClientError>() {
            return known.clone();
        }
        if let Some(refused) = err.downcast_ref::<felix_broker::BrokerError>() {
            return Self::from_broker(refused, refused.to_string());
        }
        match err.downcast_ref::<Fenced>() {
            Some(refused) => Self::from(*refused),
            None => Self::overloaded(err.to_string()),
        }
    }

    /// Classify a broker-core error, keeping the text the caller already chose.
    pub(crate) fn from_broker(err: &felix_broker::BrokerError, message: impl Into<String>) -> Self {
        Self::classify_broker(err, message.into())
    }

    fn classify_broker(err: &felix_broker::BrokerError, message: String) -> Self {
        use felix_broker::BrokerError as E;
        match err {
            E::StreamNotFound { .. }
            | E::TenantNotFound(_)
            | E::NamespaceNotFound { .. }
            // The stream was removed or replaced under a cached handle; looking
            // it up again is what the client's retry does.
            | E::StreamHandleInactive(_) => Self::not_found(message),
            E::CapacityTooLarge
            | E::CursorTooOld { .. }
            | E::CursorInFuture { .. }
            | E::DurabilityChangeRequiresRecreate { .. }
            | E::StreamNotDurable { .. }
            | E::SequenceGap { .. }
            | E::UnknownProducer { .. }
            | E::SequenceExpired { .. }
            | E::SequenceReused { .. }
            | E::GroupOffsetNotHandedOut { .. }
            | E::CommitNeedsDurableStream
            | E::ExpectedOffsetNeedsDurableStream
            | E::EmptyConditionalPublish => Self::invalid(message),
            E::TrimPastTail { .. } => {
                Self::invalid(message).with_reason(felix_wire::trim_reason::PAST_TAIL)
            }
            E::TrimNeedsDurableStream => {
                Self::invalid(message).with_reason(felix_wire::trim_reason::NOT_DURABLE)
            }
            E::TrimOnCommitStream => Self::new(ErrorCode::StreamHasCommits, message),
            // The commit may still be refused, and the trim goes through
            // then. `retry_after`, not `retry`: this broker leads the shard,
            // so the client's route is right.
            E::TrimBehindCommit => Self::new(ErrorCode::StreamHasCommits, message)
                .with_retry(RetryClass::RetryAfter)
                .with_reason(felix_wire::trim_reason::COMMIT_IN_FLIGHT),
            E::HeadTrimNotEnabled { .. } => Self::new(ErrorCode::FeatureNotEnabled, message)
                .with_reason(felix_wire::trim_reason::HEAD_TRIM),
            E::RecordHeadersNotEnabled { .. } => Self::new(ErrorCode::FeatureNotEnabled, message)
                .with_reason(felix_wire::feature_reason::RECORD_HEADERS),
            // Answered as `publish_refused` with the tail wherever the request
            // can carry it; this is only for a caller that cannot.
            E::OffsetMismatch { .. } => Self::invalid(message).with_retry(RetryClass::Fatal),
            // Retrying cannot bring the claim back; the record is owed to the
            // group and reaches whoever polls next.
            E::GroupClaimLapsed { .. } => {
                Self::new(ErrorCode::StaleClaim, message).with_retry(RetryClass::Fatal)
            }
            E::MalformedCommit(_) | E::MalformedGroupEntry(_) => Self::internal(message),
            E::StateViewBusy => Self::overloaded(message),
            // Only from leading a shard again, never a client request.
            E::ReleaseInFlight => Self::internal(message),
            // A broker configured without the storage the stream needs will
            // answer the same way until someone changes its configuration.
            E::DurableStorageNotConfigured { .. } => {
                Self::internal(message).with_retry(RetryClass::Fatal)
            }
            E::Storage(_) => Self::storage(&message),
            E::GenerationBelowFloor { .. } | E::WriterUnknown(_) => {
                Self::new(ErrorCode::Storage, message)
            }
            // Nothing was written, so the request can go again once space is freed.
            E::StorageFull(_) => {
                tracing::warn!(detail = %message, "durable storage full on client request");
                Self::overloaded(STORAGE_FULL_MESSAGE)
            }
            E::StorageRefused { limit } => Self::storage_refused(*limit, message),
            // Nothing was opened; it can go again once descriptors free up.
            E::OpenFileLimit(_) => {
                tracing::warn!(detail = %message, "durable storage open file limit on client request");
                Self::overloaded(OPEN_FILE_LIMIT_MESSAGE)
            }
            // Nothing was opened or written; the tenant's key is on its way
            // from the control plane.
            E::TenantKeyUnavailable(_) => {
                tracing::warn!(detail = %message, "tenant encryption key unavailable on client request");
                Self::new(ErrorCode::ShardUnavailable, TENANT_KEY_UNAVAILABLE_MESSAGE)
                    .with_reason(felix_wire::shard_unavailable_reason::NOT_READY)
            }
            // Written to a log that was then reset: it may or may not survive.
            E::PublishSuperseded { .. } => Self::new(ErrorCode::Unacknowledged, message),
            // The trim may still land, so the caller cannot assume it did not.
            E::TrimTimedOut { .. } => Self::new(ErrorCode::Unacknowledged, message)
                .with_reason(felix_wire::trim_reason::TIMED_OUT),
            // Nothing was read; the shard is served again here once a mark or
            // a lease comes back, or by its new owner.
            // The same request is refused until the stream leaves Raft.
            E::NotOnEngineStream { .. } => Self::invalid(message).with_retry(RetryClass::Fatal),
            // Its group has not opened the shard here; the leader may be
            // another broker.
            E::ShardNotOpen { .. } => Self::new(ErrorCode::ShardUnavailable, message)
                .with_reason(felix_wire::shard_unavailable_reason::NOT_READY),
            // The leader cannot commit, most likely cut off from its
            // majority. A retry lands once it can, or on the next leader.
            E::ProposalsStalled { .. } => Self::new(ErrorCode::ShardUnavailable, message)
                .with_reason(felix_wire::shard_unavailable_reason::NOT_READY),
            // Proposed, so it may commit: answered as the stream writes'
            // engine errors are.
            E::WriteUnsettled { timed_out: true, .. } => Self::new(ErrorCode::QuorumTimeout, message),
            E::WriteUnsettled { .. } => Self::new(ErrorCode::LeadershipLost, message),
            E::NotReadable { reason, .. } | E::StateNotReadable(reason) => {
                use felix_wire::shard_unavailable_reason as wire;
                let why = match reason {
                    // The subscribe handler redirects to the leader when
                    // it knows one; otherwise the client retries.
                    felix_broker::NotReadable::Settling | felix_broker::NotReadable::OnLeader => {
                        wire::NOT_READY
                    }
                    felix_broker::NotReadable::Refused => wire::FENCED,
                };
                Self::new(ErrorCode::ShardUnavailable, message).with_reason(why)
            }
        }
    }

    fn classify_forward(err: &ForwardError, message: String) -> Self {
        use felix_wire::internal::ErrorCode as Internal;
        use felix_wire::shard_unavailable_reason as reason;
        match err {
            ForwardError::Indeterminate { .. } => Self::new(ErrorCode::Unacknowledged, message),
            ForwardError::Refused { code, .. } => match code {
                Some(Internal::Overload) => Self::overloaded(message),
                Some(Internal::StaleRoute) => {
                    Self::new(ErrorCode::ShardUnavailable, message).with_reason(reason::STALE)
                }
                Some(Internal::FencedEpoch | Internal::StaleSet) => {
                    Self::new(ErrorCode::ShardUnavailable, message).with_reason(reason::FENCED)
                }
                Some(Internal::Unavailable) => {
                    Self::new(ErrorCode::ShardUnavailable, message).with_reason(reason::NOT_READY)
                }
                // The owner checks the client's own credential on a forward.
                Some(Internal::Unauthorized) => Self::forbidden(message),
                Some(Internal::StorageFailed) => Self::storage(&message),
                Some(Internal::CacheFull) => Self::cache_full(message),
                // One code for both quotas; the message says which it was.
                Some(Internal::StorageQuota) => {
                    Self::storage_refused(StorageLimit::Tenant, message)
                }
                Some(Internal::DiskLow) => Self::storage_refused(StorageLimit::Disk, message),
                // As a direct write of the same record is answered.
                Some(Internal::TooLarge) => Self::invalid(message).with_retry(RetryClass::Fatal),
                // The write may be in the log. `forward_publish` and
                // `forward_cache` report it as indeterminate before it gets
                // here; this arm is the same answer for any other path.
                Some(Internal::LeadershipLost) => Self::new(ErrorCode::Unacknowledged, message),
                Some(
                    Internal::ProtocolVersion
                    | Internal::Malformed
                    | Internal::UnsupportedKind
                    | Internal::LogGap
                    | Internal::LogConflict,
                ) => Self::internal(message).with_retry(RetryClass::Retry),
                // Unreachable, redirected in a loop, or out of budget before
                // anything was sent: the owner could not be reached.
                None => Self::new(ErrorCode::ShardUnavailable, message)
                    .with_reason(reason::OWNER_UNAVAILABLE),
            },
        }
    }

    /// As an `error` message, code included; the writer strips the code for a
    /// client that did not ask for it.
    pub(crate) fn into_message(self) -> Message {
        Message::Error {
            message: self.message,
            code: Some(self.code),
            retry: Some(self.retry),
            detail: self.detail,
        }
    }

    /// As a `publish_error` answering `request_id`.
    pub(crate) fn into_publish_error(self, request_id: u64) -> Message {
        Message::PublishError {
            request_id,
            message: self.message,
            code: Some(self.code),
            retry: Some(self.retry),
            detail: self.detail,
        }
    }
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ClientError {}

/// Nothing was written: the fence refuses before the claim, so the write is
/// safe to send again to the shard's new owner.
impl From<Fenced> for ClientError {
    fn from(refused: Fenced) -> Self {
        Self::fenced(refused.to_string())
    }
}

#[cfg(test)]
mod tests;
