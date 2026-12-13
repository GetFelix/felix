//! What the broker and the Raft engine exchange: the errors a commit wait
//! refuses with, where a write landed, and the fence the broker gives the
//! engine. See `docs/replication-engine.md`.

use std::time::Duration;

mod host;

#[cfg(feature = "raft")]
pub(crate) use host::EngineHost;
#[cfg(feature = "raft")]
pub(crate) use host::Host;
pub use host::{HandOver, WriteFence};

/// Why the engine cannot say a write is committed. Unless the variant says
/// otherwise the leader may have written it, so the client is told the
/// outcome is unknown rather than that the write failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CommitError {
    /// No majority within the budget. This broker may not have written it.
    #[error("the {what} did not reach a majority within {timeout:?}")]
    TimedOut {
        what: &'static str,
        timeout: Duration,
    },
    /// This broker stopped leading the shard before a majority held the write.
    #[error("{detail} before the {what} could reach a quorum")]
    LeadershipLost {
        what: &'static str,
        detail: &'static str,
    },
    /// The Raft engine refused the write before it appended any of it: its
    /// lease had lapsed, or it no longer led the term the write was admitted
    /// at. Nothing was written, so the write can be sent again.
    #[error("the {what} was refused: {detail}")]
    NotAppended {
        what: &'static str,
        detail: &'static str,
    },
    /// A conditional write on a Raft shard was refused because the shard's
    /// next offset was not the expected one. Unlike the others this outcome
    /// is known: nothing was appended, and `tail` is the shard's next offset,
    /// committed.
    #[error("the shard's next offset was not the expected one; it is now {tail}")]
    OffsetMismatch { tail: u64 },
    /// A record larger than a Raft shard's appends can carry, refused before
    /// anything was proposed. Sending it again cannot succeed.
    #[error(
        "a record of {bytes} bytes is larger than a Raft shard takes ({max}); nothing was written"
    )]
    TooLarge { bytes: usize, max: usize },
    /// A batch of more records than one Raft proposal takes, refused before
    /// anything was proposed. Sending it again cannot succeed; sent as
    /// smaller batches it can.
    #[error(
        "a batch of {records} records is more than a Raft shard takes in one write ({max}); nothing was written"
    )]
    TooManyRecords { records: usize, max: usize },
}

/// Why a read bound is unavailable for a `Quorum` shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unreadable {
    /// This broker does not serve the shard.
    NotServed,
    /// This broker serves the shard but has no committed position for it yet.
    Settling,
}

/// Where a write landed: the offset one past its last record, and the
/// generation it was written at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Written {
    /// The offset of the write's first record; `end` for a write that took
    /// no offset, as a trim past the offset-rule marker takes none. A wait
    /// on a commit that names only an end sets it to `end`.
    pub first: u64,
    pub end: u64,
    pub generation: u64,
    /// The Raft index of the entry holding the last record, when the write
    /// came from a propose on this member. `None` for one rebuilt from an
    /// offset: an offset does not name an index, so such a write can wait
    /// for its commit but is never acknowledged before it.
    pub index: Option<u64>,
}

impl Written {
    /// Where the batch in `outcome`, written at `generation`, landed. `None`
    /// for an ephemeral stream, which has no offsets.
    pub fn of(outcome: &felix_broker::PublishOutcome, generation: u64) -> Option<Self> {
        let (first, last) = outcome.offsets?;
        Some(Self {
            first,
            end: last + 1,
            generation,
            index: None,
        })
    }
}

#[cfg(test)]
mod tests;
