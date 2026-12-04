//! A subscriber's place against the pass over an engine's log.
//!
//! The pass hands a follower's subscribers everything its member applied
//! since the last pass, so after the member lagged a whole backlog arrives at
//! once. A subscriber whose queue fills on it leaves the pass and reads the
//! rest from the log on a task of its own, at its own pace, then rejoins at
//! the live tail. See `broker/publish/completion/catch_up.rs`.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Where one subscriber stands: served by the pass, or catching up.
#[derive(Debug, Default)]
pub(crate) struct CatchUp {
    /// The pass offers this subscriber only batches starting here or later.
    /// `u64::MAX` while it catches up. Moved only under the ring lock, which
    /// is also where a batch takes its offsets, so every batch is either
    /// below it (the catch-up's) or not (the pass's).
    live_from: AtomicU64,
    /// While catching up, every offset below this was queued or reported
    /// skipped. Stored before the batch that reaches it is sent.
    cursor: AtomicU64,
    /// The subscriber left the registry; its catch-up stops waiting.
    gone: AtomicBool,
    left: tokio::sync::Notify,
}

impl CatchUp {
    /// Whether the pass hands this subscriber a batch starting at `first`.
    /// A batch with no offset is on a stream that never catches up.
    pub(crate) fn takes(&self, first: Option<u64>) -> bool {
        first.is_none_or(|first| first >= self.live_from.load(Ordering::Acquire))
    }

    /// Leave the pass, with every offset below `cursor` queued. Only the
    /// pass calls this, between two batches it offers in order.
    pub(crate) fn leave_pass(&self, cursor: u64) {
        self.cursor.store(cursor, Ordering::Release);
        self.live_from.store(u64::MAX, Ordering::Release);
    }

    pub(crate) fn catching_up(&self) -> bool {
        self.live_from.load(Ordering::Acquire) == u64::MAX
    }

    pub(crate) fn cursor(&self) -> u64 {
        self.cursor.load(Ordering::Acquire)
    }

    pub(crate) fn advance(&self, cursor: u64) {
        self.cursor.store(cursor, Ordering::Release);
    }

    /// Rejoin the pass at `next_seq`. The caller holds the ring lock.
    pub(crate) fn rejoin_at(&self, next_seq: u64) {
        self.live_from.store(next_seq, Ordering::Release);
    }

    pub(crate) fn is_gone(&self) -> bool {
        self.gone.load(Ordering::Acquire)
    }

    /// Wakes when the subscriber leaves the registry. Enable it before
    /// checking [`Self::is_gone`].
    pub(crate) fn left(&self) -> tokio::sync::futures::Notified<'_> {
        self.left.notified()
    }

    pub(crate) fn leave(&self) {
        self.gone.store(true, Ordering::Release);
        self.left.notify_waiters();
    }
}
