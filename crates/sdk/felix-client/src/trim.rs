//! Head trims: hiding the oldest records of a durable stream shard.

/// What a conditional head trim did.
///
/// A stale expected offset is an answer, as it is for a conditional publish.
/// Every other refusal is an error: a [`crate::BrokerError`] whose code says
/// which (`feature_not_enabled`, `stream_has_commits`, `invalid_request`,
/// `forbidden`). `stream_has_commits` is final unless its reason is
/// [`felix_wire::trim_reason::COMMIT_IN_FLIGHT`]: then nothing was written, and
/// a [`crate::Client`] has already sent the trim as often as its policy allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConditionalTrim {
    /// The trim is durable (on a `Quorum` stream, on a majority). Reads of
    /// the shard below `oldest` are refused.
    Trimmed {
        /// The expected offset the trim was written at. The trim takes no
        /// offset of its own, so the shard's next record lands there too.
        /// `None` when the floor already stood at or past `before` and
        /// nothing was written.
        offset: Option<u64>,
        /// The oldest offset reads of the shard start at now.
        oldest: u64,
    },
    /// Not trimmed, because the shard's next offset is `tail`. Nothing was
    /// written. After a trim that timed out, this can mean the trim landed.
    Refused { tail: u64 },
}
