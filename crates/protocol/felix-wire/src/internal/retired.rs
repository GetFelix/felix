//! Kind numbers and capability bits that are retired, and are never used
//! again.
//!
//! Deleting a variant makes its number look free. A peer built before the
//! deletion still reads that number the old way, so a new meaning for it
//! would be misparsed on that peer. The lists here keep the numbers taken,
//! and a test holds every live kind and bit off them. See "Retired numbers"
//! in `docs/internal-protocol.md`.

use super::{ErrorCode, ForwardPublishError, InternalMessage};

/// How a broker refused a retired kind before it was retired. A peer that
/// still sends one gets the same answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetiredRefusal {
    /// A replication request the engine refused: `Unavailable`.
    Unavailable,
    /// A kind that needed `ELECTION`, which no broker offered:
    /// `UnsupportedKind`.
    NeedsCapability,
    /// An answer sent as a request: `Malformed`.
    NotARequest,
}

/// A retired internal kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetiredKind {
    pub number: u16,
    pub name: &'static str,
    pub refusal: RetiredRefusal,
}

impl RetiredKind {
    /// The answer to a frame of this kind carrying `correlation_id`.
    pub fn refuse(&self, correlation_id: u64) -> InternalMessage {
        let (code, detail) = match self.refusal {
            RetiredRefusal::Unavailable => (
                ErrorCode::Unavailable,
                "replica handler not configured".to_string(),
            ),
            RetiredRefusal::NeedsCapability => (
                ErrorCode::UnsupportedKind,
                "this broker does not offer the capability this kind needs".to_string(),
            ),
            RetiredRefusal::NotARequest => (
                ErrorCode::Malformed,
                format!("{} is not a request", self.name),
            ),
        };
        InternalMessage::ForwardPublishError(ForwardPublishError {
            correlation_id,
            code,
            detail,
        })
    }
}

/// A retired peer capability bit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetiredBit {
    pub bit: u8,
    pub name: &'static str,
}

const fn kind(number: u16, name: &'static str, refusal: RetiredRefusal) -> RetiredKind {
    RetiredKind {
        number,
        name,
        refusal,
    }
}

use RetiredRefusal::{NeedsCapability, NotARequest, Unavailable};

/// The hybrid's replication, fence, election and seal kinds, retired with
/// it.
pub const RETIRED_KINDS: &[RetiredKind] = &[
    kind(7, "ReplicateRecords", Unavailable),
    kind(8, "ReplicateOk", NotARequest),
    kind(10, "ReplicateBootstrap", Unavailable),
    kind(14, "ReplicateCacheRecords", Unavailable),
    kind(15, "ReplicateCacheBootstrap", Unavailable),
    kind(16, "ReplicateGroupRecords", Unavailable),
    kind(17, "ReplicateGroupBootstrap", Unavailable),
    kind(18, "ReplicateDeadLetterRecords", Unavailable),
    kind(19, "ReplicateDeadLetterBootstrap", Unavailable),
    kind(20, "ReplicateCounterRecords", Unavailable),
    kind(21, "ReplicateCounterBootstrap", Unavailable),
    kind(24, "ReplicateRebuild", Unavailable),
    kind(25, "ReplicateMarkedRecords", Unavailable),
    kind(26, "ReplicateCommittedRecords", Unavailable),
    kind(29, "Fence", Unavailable),
    kind(30, "FenceOk", NotARequest),
    kind(31, "ReplicateFetch", Unavailable),
    kind(32, "ReplicateLabelledRecords", Unavailable),
    kind(33, "ReplicateLabelledFetch", Unavailable),
    kind(36, "ReplicateTimedRecords", Unavailable),
    kind(37, "ReplicateTimedFetch", Unavailable),
    kind(41, "ElectionFence", NeedsCapability),
    kind(42, "SetStamped", NeedsCapability),
    kind(43, "PreVote", NeedsCapability),
    kind(44, "PreVoteAnswer", NeedsCapability),
    kind(47, "ReplicateLearnerOk", NotARequest),
    kind(48, "ElectionKeptFence", NeedsCapability),
    kind(49, "ReplicateHeaderedRecords", Unavailable),
    kind(50, "ReplicateHeaderedFetch", Unavailable),
    kind(53, "FenceKeptOk", NotARequest),
    kind(54, "FenceAttestedOk", NotARequest),
    kind(55, "ReplicateStampedRecords", Unavailable),
    kind(56, "ReplicateStampedFetch", Unavailable),
    kind(59, "SealFence", Unavailable),
    kind(60, "SealFenceOk", NotARequest),
    kind(61, "SealAck", Unavailable),
    kind(62, "SealAckOk", NotARequest),
    kind(63, "FromCopy", Unavailable),
];

const fn bit(bit: u8, name: &'static str) -> RetiredBit {
    RetiredBit { bit, name }
}

/// The capability bits that offered the hybrid's replication, fence,
/// election and seal, and the replication batch layouts only it shipped.
pub const RETIRED_CAPABILITY_BITS: &[RetiredBit] = &[
    bit(0, "FENCE"),
    bit(1, "TAIL_FETCH"),
    bit(2, "GENERATION_LABELS"),
    bit(4, "CACHE_FENCE"),
    bit(5, "RECORD_TIMES"),
    bit(6, "BALLOTS"),
    bit(8, "GROUP_FENCE"),
    bit(9, "ELECTION"),
    bit(14, "HEAD_TRIM"),
    bit(15, "LEARNER_ACKS"),
    bit(16, "KEPT_SETS"),
    bit(20, "KEPT_BALLOTS"),
    bit(21, "UNIFIED_FENCE"),
    bit(22, "WRITER_GENERATIONS"),
    bit(24, "SWITCH_SEAL"),
];

/// The retired kind numbered `number`, if it is one.
pub fn retired_kind(number: u16) -> Option<&'static RetiredKind> {
    RETIRED_KINDS.iter().find(|kind| kind.number == number)
}
