//! The typed reasons an internal request can be refused.

use crate::error::{Error, Result};

/// Why a forwarded request could not be served.
///
/// Typed because each needs a different response from the requester — see the
/// table in `docs/internal-protocol.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u16)]
pub enum ErrorCode {
    /// The responder is behind the generation the requester named. It must not
    /// accept the write: it may no longer hold the shard.
    StaleRoute = 1,
    /// The owner cannot serve yet, e.g. still opening the shard.
    Unavailable = 2,
    /// The peer is not permitted. Not retryable.
    Unauthorized = 3,
    /// The owner is shedding load.
    Overload = 4,
    /// The peer spoke a version this broker does not know. Not retryable.
    ProtocolVersion = 5,
    /// The body did not decode. Not retryable.
    Malformed = 6,
    /// The owner accepted the request and the local write failed.
    StorageFailed = 7,
    /// A replication batch starts past the follower's tail. Applying it would
    /// leave a hole, and a log with a hole cannot be read back. The follower
    /// reports the offset it does want; the leader resumes there.
    LogGap = 8,
    /// A replication batch disagrees with bytes the follower has already
    /// stored. Records are never rewritten, so there is no repair for this:
    /// the two logs have diverged and progress stops here.
    LogConflict = 9,
    /// The sender named an epoch older than the responder's. It has been
    /// superseded and is no longer the leader, so its records must not be
    /// stored: it may have written them after losing the shard. Not retryable —
    /// the fence does not lift.
    FencedEpoch = 10,
    /// The responder does not know the kind that was sent, because it predates
    /// it. Not retryable against this peer, and not an error in the request:
    /// the feature simply is not there yet on the other side.
    UnsupportedKind = 11,
    /// The responder counts a newer replica set than the one the sender named;
    /// its generation is in `ReplicateError.expected_offset`. The sender's
    /// view of the shard is out of date, so it must not lead or stand at it.
    /// Not retryable. Sent only in answer to a fence or batch that carries a
    /// set, so only to a peer that offered `ELECTION`.
    StaleSet = 12,
    /// The owner wrote a sequenced forward and stopped leading the shard
    /// before a majority held it. The batch may be in the log; sent again
    /// under the same sequence, it is answered from whoever leads now. Sent
    /// in answer to a sequenced forward (`SequencedForwardPublish` or
    /// `PlainSequencedForwardPublish`), and to a cache write on a Raft shard,
    /// which has no sequence and whose outcome is simply unknown. Not
    /// retryable as a refusal.
    LeadershipLost = 13,
    /// The owner refused a cache put or counter add because the shard's
    /// Raft group is at its state bound. Nothing was written. Sent only in
    /// answer to a forwarded cache op on a Raft shard. Not retryable until
    /// deletes or expiries of values free room; counters are never freed
    /// (#3243).
    CacheFull = 14,
    /// The owner refused a forwarded cache write whose record is larger
    /// than its Raft group's appends carry. Nothing was written. Sent only
    /// in answer to a forwarded cache op on a Raft shard. Not retryable: it
    /// cannot fit later.
    TooLarge = 15,
    /// The owner refused a forwarded write because the tenant or the
    /// namespace is at its storage quota. Nothing was written. Not
    /// retryable: room comes back only once data is trimmed, retained away
    /// or deleted. Sent only once the fleet has finalized
    /// `storage_refusals`, since an older peer cannot decode it.
    StorageQuota = 16,
    /// The owner refused a forwarded write because its disk is below the
    /// reserve its operator set. Nothing was written. Not retryable, and
    /// sent under the same condition as [`Self::StorageQuota`].
    DiskLow = 17,
}

impl ErrorCode {
    /// Parse a wire code; an unknown one is an error rather than a guess.
    pub fn from_u16(value: u16) -> Result<Self> {
        match value {
            1 => Ok(ErrorCode::StaleRoute),
            2 => Ok(ErrorCode::Unavailable),
            3 => Ok(ErrorCode::Unauthorized),
            4 => Ok(ErrorCode::Overload),
            5 => Ok(ErrorCode::ProtocolVersion),
            6 => Ok(ErrorCode::Malformed),
            7 => Ok(ErrorCode::StorageFailed),
            8 => Ok(ErrorCode::LogGap),
            9 => Ok(ErrorCode::LogConflict),
            10 => Ok(ErrorCode::FencedEpoch),
            11 => Ok(ErrorCode::UnsupportedKind),
            12 => Ok(ErrorCode::StaleSet),
            13 => Ok(ErrorCode::LeadershipLost),
            14 => Ok(ErrorCode::CacheFull),
            15 => Ok(ErrorCode::TooLarge),
            16 => Ok(ErrorCode::StorageQuota),
            17 => Ok(ErrorCode::DiskLow),
            other => Err(Error::UnknownInternalErrorCode(other)),
        }
    }

    /// Whether a requester should try the same peer again.
    ///
    /// `LogGap` is retryable but not by re-sending the same batch: the follower
    /// names the offset it wants, and the leader resumes from there. `LogConflict`
    /// is absent deliberately — divergent logs do not converge by retrying.
    pub fn is_retryable(self) -> bool {
        matches!(
            self,
            ErrorCode::StaleRoute
                | ErrorCode::Unavailable
                | ErrorCode::Overload
                | ErrorCode::LogGap
        )
    }
}
