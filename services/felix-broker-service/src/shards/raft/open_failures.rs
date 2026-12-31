//! Copies here that could not be opened: why, and when each may be tried
//! again. Every open is awaited on the shard feed's pass and can read the
//! whole log, so a damaged copy tried on each pass would hold up every
//! other shard's assignment.

use std::time::Duration;

use felix_common::random::HashMap;
use tokio::time::Instant;

use crate::shards::ShardKey;
use crate::shards::watch::ShardAssignment;

/// The longest a copy that failed quickly waits between tries.
const MAX_QUICK_WAIT: Duration = Duration::from_secs(60);

/// A copy waits this many times what its failed open took, so opens of a
/// damaged one take about a tenth of the feed's time, up to [`MAX_WAIT`].
const TIMES_THE_COST: u32 = 10;

/// The longest any copy waits, so one mended by hand is not left for hours.
const MAX_WAIT: Duration = Duration::from_secs(600);

#[derive(Default)]
pub(super) struct OpenFailures(HashMap<ShardKey, Failure>);

struct Failure {
    error: String,
    /// The incarnation and epoch it failed under. A new one is a new copy,
    /// or a re-form that may have mended this one, and is tried at once.
    tried: (u64, u64),
    /// Tries in a row that backed off.
    tries: u32,
    not_before: Option<Instant>,
    /// Placement names this broker, so the copy is missed.
    placed: bool,
}

fn part_of(assignment: &ShardAssignment) -> (u64, u64) {
    (assignment.incarnation, assignment.group_epoch())
}

impl OpenFailures {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Opening `assignment`'s copy failed, and is tried again on the next
    /// pass.
    pub(super) fn failed(&mut self, assignment: &ShardAssignment, error: String) {
        self.0.insert(
            assignment.key.clone(),
            Failure {
                error,
                tried: part_of(assignment),
                tries: 0,
                not_before: None,
                placed: true,
            },
        );
    }

    /// The open that failed last ran for `took`, and trying again soon is
    /// likely to end the same way: wait longer each time.
    pub(super) fn back_off(&mut self, assignment: &ShardAssignment, tries: u32, took: Duration) {
        if let Some(failure) = self.0.get_mut(&assignment.key) {
            failure.tries = tries.saturating_add(1);
            let wait = Duration::from_secs(1 << tries.min(6)).min(MAX_QUICK_WAIT);
            let cost = took.saturating_mul(TIMES_THE_COST);
            failure.not_before = Some(Instant::now() + wait.max(cost).min(MAX_WAIT));
        }
    }

    /// How many tries in a row have backed off.
    pub(super) fn tries(&self, assignment: &ShardAssignment) -> u32 {
        self.0
            .get(&assignment.key)
            .filter(|failure| failure.tried == part_of(assignment))
            .map_or(0, |failure| failure.tries)
    }

    pub(super) fn opened(&mut self, key: &ShardKey) {
        self.0.remove(key);
    }

    /// Whether `assignment`'s copy may be tried now. `placed` says whether
    /// placement names this broker for it. A shard that moved away and came
    /// back starts over: it may have been mended in between.
    pub(super) fn due(&mut self, assignment: &ShardAssignment, placed: bool) -> bool {
        let Some(failure) = self.0.get_mut(&assignment.key) else {
            return true;
        };
        if placed && !failure.placed {
            failure.tries = 0;
            failure.not_before = None;
        }
        failure.tried != part_of(assignment)
            || failure.not_before.is_none_or(|at| Instant::now() >= at)
    }

    /// Why `key`'s copy could not be opened, if placement still wants it.
    pub(super) fn error(&self, key: &ShardKey) -> Option<&str> {
        let failure = self.0.get(key).filter(|failure| failure.placed)?;
        Some(&failure.error)
    }

    /// Settle a pass: `placed` says whether placement names this broker for
    /// a shard, or `None` to forget it. Returns how many copies placement
    /// wants here and could not get. One it moved away from keeps its wait
    /// while it is away, as its group may still name it and every pass would
    /// try it.
    pub(super) fn settle(&mut self, placed: impl Fn(&ShardKey) -> Option<bool>) -> usize {
        self.0.retain(|key, failure| match placed(key) {
            Some(placed) => {
                failure.placed = placed;
                true
            }
            None => false,
        });
        self.0.values().filter(|failure| failure.placed).count()
    }

    #[cfg(test)]
    pub(super) fn not_before(&self, key: &ShardKey) -> Option<Instant> {
        self.0.get(key).and_then(|failure| failure.not_before)
    }
}

#[cfg(test)]
mod tests;
