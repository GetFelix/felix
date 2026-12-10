//! Segment removal behind a purge.
//!
//! A purge returns once its id is on disk. The sealed segments wholly below
//! the new first index are unlinked behind it, oldest first, each unlink
//! made durable before the next, one removal at a time. Until then they hold
//! only records below the log's first index, which no read returns as
//! entries, so a removal a crash cut short leaves a longer log and never a
//! gap. Leftovers below the purged id are ignored at open and removed by
//! the next purge. An open does not remove them: a re-formed or switched
//! copy keeps its base's records below its purged id on purpose, and an
//! open cannot tell those from a removal's leftovers. An unlink that fails
//! stops the log, because its segment is off the list by then and a later
//! reset would leave it beside the new base.

use std::sync::Arc;

use tokio::sync::watch;

use super::RaftStore;
use crate::StorageError;
use crate::log::Offset;

pub(super) struct Removals {
    /// Removals asked for and not yet finished.
    pending: Arc<watch::Sender<usize>>,
    /// Taken by each removal, so they run one at a time in the order asked.
    turn: Arc<tokio::sync::Mutex<()>>,
}

impl Default for Removals {
    fn default() -> Self {
        Self {
            pending: Arc::new(watch::channel(0).0),
            turn: Arc::new(tokio::sync::Mutex::new(())),
        }
    }
}

impl Removals {
    /// Remove `log`'s sealed segments wholly below `before`, behind the
    /// caller. A failed unlink stops the log, since the segments are off its
    /// list by then; one that never started is left for the next purge.
    pub(super) fn behind(&self, log: &impl RaftStore, label: Arc<str>, before: Offset) {
        self.pending.send_modify(|pending| *pending += 1);
        let settle = Settle(Arc::clone(&self.pending));
        let turn = Arc::clone(&self.turn);
        let log = log.clone();
        tokio::spawn(async move {
            let _settle = settle;
            // Dropped before `_settle`, so a drain that returns leaves no
            // clone holding the directory and a reopen can take it.
            let log = log;
            let _turn = turn.lock().await;
            match log.trim_before(before).await {
                Ok(()) | Err(StorageError::Closed(_)) => {}
                Err(err) => tracing::warn!(
                    shard = %label,
                    before,
                    error = %err,
                    "removing a purged Raft log's segments failed"
                ),
            }
        });
    }

    /// Returns once every removal asked for so far has finished.
    pub(super) async fn settled(&self) {
        let mut pending = self.pending.subscribe();
        // The sender is `self.pending`, so this cannot fail.
        let _ = pending.wait_for(|pending| *pending == 0).await;
    }
}

/// Counts a removal finished however its task ends, dropped unpolled
/// included.
struct Settle(Arc<watch::Sender<usize>>);

impl Drop for Settle {
    fn drop(&mut self) {
        self.0
            .send_modify(|pending| *pending = pending.saturating_sub(1));
    }
}
