//! Connections [`Nodes`] has replaced and `finish` still has to answer for.
//!
//! A replaced connection can hold unacknowledged publishes in its queues, and
//! can still be published on by whoever kept it, such as a cached shard owner.
//! It is kept until no one else can reach it, then finished in the background.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use anyhow::Result;
use tokio::task::{JoinError, JoinSet};

use super::Nodes;
use crate::AckLost;
use crate::client::Connection;

/// Publishing through this [`crate::Client`] was ended by
/// [`crate::Client::finish`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("this client was finished; nothing was sent")]
pub(crate) struct ClientFinished;

/// How often replaced connections are looked at again.
const SWEEP: Duration = Duration::from_millis(500);

#[derive(Default)]
pub(super) struct Retired {
    /// Replaced, and perhaps still being published on.
    waiting: Mutex<Vec<Arc<Connection>>>,
    /// Held by [`Nodes::finish`] throughout, so the sweeper moves nothing
    /// out from under it.
    flushing: tokio::sync::Mutex<Flushing>,
    sweeping: AtomicBool,
    finished: AtomicBool,
}

#[derive(Default)]
struct Flushing {
    tasks: JoinSet<Result<()>>,
    /// The first flush that failed. Every later `finish` reports it, since
    /// those records stay unaccounted for.
    failed: Option<String>,
}

impl Flushing {
    fn note(&mut self, joined: Result<Result<()>, JoinError>) {
        let why = match joined {
            Ok(Ok(())) => return,
            Ok(Err(err)) => format!("{err:#}"),
            Err(join) => format!("finish task failed: {join}"),
        };
        tracing::warn!(
            error = %why,
            "publishes on a replaced connection could not be flushed; their outcome is unknown"
        );
        self.failed.get_or_insert(why);
    }
}

impl Retired {
    pub(super) fn add(self: &Arc<Self>, connection: Arc<Connection>) {
        self.waiting
            .lock()
            .expect("retired connections")
            .push(connection);
        if !self.sweeping.swap(true, Ordering::AcqRel) {
            tokio::spawn(sweeper(Arc::downgrade(self)));
        }
    }

    /// Finish, or just drop, each connection no one else can publish on.
    /// Whether there is nothing left to look at.
    fn sweep(&self) -> bool {
        let Ok(mut flushing) = self.flushing.try_lock() else {
            return false;
        };
        while let Some(joined) = flushing.tasks.try_join_next() {
            flushing.note(joined);
        }
        let mut waiting = self.waiting.lock().expect("retired connections");
        waiting.retain(|connection| {
            if !connection.is_unreachable_to_publishers() {
                return true;
            }
            // Acked publishes told their callers how they went.
            if connection.sent_unacked() {
                flushing.tasks.spawn(finish_one(Arc::clone(connection)));
            }
            false
        });
        waiting.is_empty() && flushing.tasks.is_empty()
    }

    #[cfg(test)]
    pub(super) async fn len(&self) -> usize {
        let flushing = self.flushing.lock().await.tasks.len();
        flushing + self.waiting.lock().expect("retired connections").len()
    }
}

async fn sweeper(retired: Weak<Retired>) {
    loop {
        tokio::time::sleep(SWEEP).await;
        let Some(retired) = retired.upgrade() else {
            return;
        };
        if retired.sweep() {
            retired.sweeping.store(false, Ordering::Release);
            // One added between the sweep and the store found a sweeper
            // still marked as running.
            let none = retired
                .waiting
                .lock()
                .expect("retired connections")
                .is_empty();
            if none || retired.sweeping.swap(true, Ordering::AcqRel) {
                return;
            }
        }
    }
}

async fn finish_one(connection: Arc<Connection>) -> Result<()> {
    // The shard publisher finishes the pooled streams and the shard streams
    // this client's publishes go on.
    let finished = connection.publisher_handle().finish().await;
    finished.map_err(|err| err.context(format!("finish publishing to {}", connection.dialled())))
}

impl Nodes {
    /// Flush and close the publish streams of every connection held, and of
    /// every replaced one that took unacknowledged publishes. Returns the
    /// first failure after trying them all.
    pub(in crate::cluster) async fn finish(&self) -> Result<()> {
        let mut flushing = self.retired.flushing.lock().await;
        // All at once, so brokers that stall cost one `finish_timeout` between
        // them rather than one each.
        let mut held = JoinSet::new();
        for client in self.clients().await {
            held.spawn(finish_one(client));
        }
        // After the held ones are listed: one replaced in between is then
        // here.
        self.retired
            .waiting
            .lock()
            .expect("retired connections")
            .retain(|connection| {
                let unacked = connection.sent_unacked();
                if unacked {
                    flushing.tasks.spawn(finish_one(Arc::clone(connection)));
                }
                !unacked
            });
        let mut first = None;
        while let Some(joined) = held.join_next().await {
            match joined {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    first.get_or_insert(err);
                }
                Err(join) => {
                    first.get_or_insert(anyhow::anyhow!("finish task failed: {join}"));
                }
            }
        }
        // `join_next` leaves the tasks in place if this call is cancelled.
        while let Some(joined) = flushing.tasks.join_next().await {
            flushing.note(joined);
        }
        self.retired.finished.store(true, Ordering::Release);
        if let Some(why) = &flushing.failed {
            first.get_or_insert_with(|| {
                anyhow::Error::new(AckLost {
                    reason: why.clone(),
                })
                .context("outcome of publishes on a replaced connection is unknown")
            });
        }
        first.map_or(Ok(()), Err)
    }

    /// Fails once [`Self::finish`] has run: publishing has ended, on
    /// connections dialled since as well.
    pub(in crate::cluster) fn ensure_publishing(&self) -> Result<()> {
        if self.retired.finished.load(Ordering::Acquire) {
            return Err(anyhow::Error::new(ClientFinished));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::cluster) async fn retired_count(&self) -> usize {
        self.retired.len().await
    }
}
