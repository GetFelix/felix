//! The cap on how fast a shard's leader gives out offsets, enforced when it
//! proposes.
//!
//! The restore time line is safe only while a shard gives out at most
//! [`OFFSETS_PER_MILLI`] offsets per millisecond, plus a bounded burst. The
//! entry rate no longer bounds that once an entry can hold many records, so
//! the leader holds a publish back until its bucket allows it.
//! `docs/raft-batch-entries-design.md`, "The restore time line moves to
//! offsets".

use std::time::Duration;

use tokio::time::Instant;

use super::types::Command;

/// The rate the bucket fills at: half the restore line's slope
/// (`RESTORE_OFFSETS_PER_MILLI`, 2^14).
pub(crate) const OFFSETS_PER_MILLI: u64 = 1 << 13;

/// The most the bucket holds: 256 ms of the rate, and the most records one
/// proposal may hold, so a full bucket takes any proposal without debt.
pub(crate) const CAPACITY: u64 = 1 << 21;

/// How far a take may leave the bucket in debt, and where a new leader's
/// bucket starts. A predecessor may have left up to this much unpaid, and
/// starting there pays it back before the first take, so a leader change
/// adds nothing to the burst.
///
/// The design bounds the debt by one largest entry, which would hold every
/// new leader back for about 205 ms. A take larger than this waits instead
/// until the bucket covers all of it past this much, which keeps the same
/// bound with a smaller debt. A drain of several batches holds at most
/// this many records, so only one large batch waits past a positive bucket.
pub(crate) const DEBT: u64 = super::propose::DRAIN_RECORDS as u64;

const NANOS_PER_MILLI: u128 = 1_000_000;

/// One leader's bucket, in offsets. Only the propose task touches it.
#[derive(Debug)]
pub(crate) struct OffsetBucket {
    /// The term it was filled under. Another term starts it again.
    term: Option<u64>,
    tokens: i128,
    /// The time the tokens are counted to.
    filled_to: Instant,
}

impl OffsetBucket {
    pub(crate) fn new(now: Instant) -> Self {
        Self {
            term: None,
            tokens: -i128::from(DEBT),
            filled_to: now,
        }
    }

    /// How long a take of `count` offsets at `term` waits from `now`, or
    /// `None` when it may go. A term it has not filled under starts the
    /// bucket in debt by [`DEBT`].
    pub(crate) fn wait(&mut self, term: u64, count: u64, now: Instant) -> Option<Duration> {
        if self.term != Some(term) {
            *self = Self::new(now);
            self.term = Some(term);
        }
        self.fill(now);
        let need = i128::from(needed(count));
        if self.tokens >= need {
            return None;
        }
        let short = u128::try_from(need - self.tokens).unwrap_or(u128::MAX);
        let nanos = (short * NANOS_PER_MILLI).div_ceil(u128::from(OFFSETS_PER_MILLI));
        Some(Duration::from_nanos(
            u64::try_from(nanos).unwrap_or(u64::MAX),
        ))
    }

    /// Take `count` offsets, once [`Self::wait`] said it may go.
    pub(crate) fn take(&mut self, count: u64) {
        self.tokens -= i128::from(count);
    }

    /// Add what the time since `filled_to` earned, up to [`CAPACITY`]. The
    /// time is moved on only by what the whole tokens took, rounded up, so
    /// rounding never earns more than the rate.
    fn fill(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.filled_to).as_nanos();
        let earned = elapsed * u128::from(OFFSETS_PER_MILLI) / NANOS_PER_MILLI;
        if earned == 0 {
            return;
        }
        let spent = (earned * NANOS_PER_MILLI).div_ceil(u128::from(OFFSETS_PER_MILLI));
        self.filled_to += Duration::from_nanos(u64::try_from(spent).unwrap_or(u64::MAX));
        let earned = i128::try_from(earned).unwrap_or(i128::MAX);
        self.tokens = self.tokens.saturating_add(earned).min(i128::from(CAPACITY));
    }

    #[cfg(test)]
    pub(crate) fn tokens(&self) -> i128 {
        self.tokens
    }
}

/// What the bucket must hold before a take of `count` goes: positive, and
/// enough that the take leaves it at most [`DEBT`] short. Capped at
/// [`CAPACITY`], which a take never needs more than: a proposal of more
/// records is refused before it is queued
/// ([`super::propose::MAX_BATCH_RECORDS`]).
fn needed(count: u64) -> u64 {
    count.saturating_sub(DEBT).clamp(1, CAPACITY)
}

/// The offsets `commands` take: one per record, so a batch entry takes its
/// count. Trims, group writes and the offset-rule marker hold none, and
/// never wait.
pub(crate) fn offsets_taken(commands: &[Command]) -> u64 {
    commands
        .iter()
        .filter(|command| !command.offset_rule && command.trim.is_none() && !command.group)
        .map(|command| u64::from(command.records()))
        .sum()
}

#[cfg(test)]
mod tests;
