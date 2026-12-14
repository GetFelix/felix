//! A consumer group as its operations name it and are answered: which group
//! on which shard, what a poll hands out, and the settings a broker serves
//! groups with.

use std::time::Duration;

use super::entry::ClaimsSetting;

/// Payload bytes after which a poll stops reading and gives the rest of its
/// claim back. Well under the wire's frame limit; a single larger record is
/// still delivered, alone.
pub(crate) const MAX_POLL_BYTES: usize = 4 * 1024 * 1024;

/// Records one group may have in flight unless configured otherwise. Ten
/// times the most one poll takes, so a handful of consumers each holding a
/// full poll never meet it; a consumer that keeps polling without answering
/// does.
pub(crate) const DEFAULT_MAX_IN_FLIGHT: usize = 10_000;

/// How a broker serves consumer groups. A broker has these only when it
/// keeps durable storage; without it, it serves no groups at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupSettings {
    /// How long a claim stands before its record is handed out again.
    pub visibility: Duration,
    /// Deliveries of one record before it is dead-lettered.
    pub max_attempts: u32,
    /// Most records one group may have handed out and unsettled on a shard.
    /// A poll past it answers empty until acknowledgements or lapsed claims
    /// free room.
    pub max_in_flight: usize,
}

/// A group reading one shard of one stream.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GroupKey {
    pub tenant_id: String,
    pub namespace: String,
    pub stream: String,
    pub shard: u32,
    pub group: String,
}

/// What a seek did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Seek {
    /// Where the group now resumes on the shard.
    pub offset: u64,
    /// False when `if_new` found the group already there and left it alone.
    pub moved: bool,
}

/// Where one group stands on one shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupSnapshot {
    /// Everything below this is finished. `None` for a group with no cursor.
    pub committed: Option<u64>,
    /// Records handed out and not yet settled.
    pub in_flight: u64,
    /// Records owed again after a nack or a lapsed claim.
    pub owed: u64,
    /// Records the group gave up on.
    pub dead_letters: u64,
    /// How the group's claims are held on this shard.
    pub claims: ClaimsSetting,
}

/// One record handed to a consumer, with the offset it must acknowledge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claimed {
    pub offset: u64,
    pub payload: bytes::Bytes,
    /// How many times this record has been handed out, this delivery included.
    /// `1` is the first attempt; anything higher is a redelivery.
    pub attempts: u32,
    /// How many offsets directly below this one were settled without being
    /// delivered: generation-start records, and records retention removed
    /// before the group reached them. A gap with this count is not a record
    /// still to come.
    pub skipped_before: u64,
    /// Why those offsets were settled without being delivered.
    pub skipped_reason: felix_wire::SkipReason,
    /// The principal that published the record, when the log stored one.
    pub publisher: Option<bytes::Bytes>,
    /// When the record was appended, in microseconds since the Unix epoch.
    pub timestamp_micros: u64,
    /// The term of leading the shard this poll was served in.
    pub term: Option<u64>,
}
