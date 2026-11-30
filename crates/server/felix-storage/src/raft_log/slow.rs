//! A warning when one of openraft's calls into the log outlasts a
//! heartbeat. openraft runs them on its core, so a slow one stops the
//! member's heartbeats and writes for as long.

use std::time::{Duration, Instant};

use crate::metrics_names;

/// The least time between two warnings of one log.
const WARN_EVERY: Duration = Duration::from_secs(10);

#[derive(Default)]
pub(super) struct SlowCalls {
    /// Set by [`super::RaftLog::warn_slow_calls`]; nothing is timed before.
    threshold: std::sync::OnceLock<Duration>,
    pub(super) warned: parking_lot::Mutex<Option<Instant>>,
}

impl SlowCalls {
    pub(super) fn set(&self, threshold: Duration) {
        let _ = self.threshold.set(threshold);
    }

    /// Time `call` until the returned guard drops.
    pub(super) fn time<'a>(&'a self, label: &'a str, call: &'static str) -> Timed<'a> {
        Timed {
            slow: self,
            label,
            call,
            began: Instant::now(),
            write: None,
        }
    }
}

pub(super) struct Timed<'a> {
    slow: &'a SlowCalls,
    label: &'a str,
    call: &'static str,
    began: Instant,
    write: Option<WriteTimes>,
}

/// Where an append's write went, for its warning. Each field is this
/// append's own, summed over its batches and tries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct WriteTimes {
    /// From the first try to the last answer, polled.
    pub(super) waited: Duration,
    /// Waiting for the append thread (or a blocking-pool thread) to start.
    /// Near zero for a write made on the caller's thread.
    pub(super) started_after: Duration,
    /// Writing, on that thread.
    pub(super) wrote: Duration,
    /// Sleeping between tries of a write the log refused.
    pub(super) backed_off: Duration,
}

impl WriteTimes {
    pub(super) fn of(
        waited: Duration,
        clock: &crate::disk_log::WriteClock,
        backed_off: Duration,
    ) -> Self {
        let (started_after, wrote) = clock.read();
        Self {
            waited,
            started_after,
            wrote,
            backed_off,
        }
    }

    /// What is left of `waited` once the rest is taken out: answers that
    /// were in but not yet polled, so the caller's thread was busy.
    pub(super) fn polled_late(&self) -> Duration {
        self.waited
            .saturating_sub(self.started_after + self.wrote + self.backed_off)
    }
}

impl Timed<'_> {
    pub(super) fn write(&mut self, times: WriteTimes) {
        self.write = Some(times);
    }
}

impl Drop for Timed<'_> {
    fn drop(&mut self) {
        let Some(&threshold) = self.slow.threshold.get() else {
            return;
        };
        let took = self.began.elapsed();
        if took <= threshold {
            return;
        }
        metrics::counter!(metrics_names::RAFT_LOG_SLOW_CALLS_TOTAL, "call" => self.call)
            .increment(1);
        let mut warned = self.slow.warned.lock();
        if warned.is_some_and(|at| at.elapsed() < WARN_EVERY) {
            return;
        }
        *warned = Some(Instant::now());
        drop(warned);
        match self.write {
            // Split so a write the kernel held, a busy append thread and a
            // group thread too busy to poll the answer read apart.
            Some(write) => tracing::warn!(
                shard = %self.label,
                call = self.call,
                ?took,
                ?threshold,
                write_waited = ?write.waited,
                started_after = ?write.started_after,
                wrote = ?write.wrote,
                backed_off = ?write.backed_off,
                polled_late = ?write.polled_late(),
                "a Raft log call held the Raft core for longer than a heartbeat"
            ),
            None => tracing::warn!(
                shard = %self.label,
                call = self.call,
                ?took,
                ?threshold,
                "a Raft log call held the Raft core for longer than a heartbeat"
            ),
        }
    }
}
