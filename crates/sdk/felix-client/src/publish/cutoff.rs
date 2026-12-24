//! When one publish has to be over, and who hears of what it leaves behind.
//!
//! A publish cut off by its deadline either sent nothing or handed its batch to
//! a stream. The caller is told which. A stream open or an answer it was
//! waiting for goes on without it, because a broker that never answers either
//! has to be noticed by somebody.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::Result;
use tokio::time::Instant;

use super::{AckOutcome, Acked, Publisher};
use crate::answer::{self, Answer};
use crate::cluster::{CutShort, too_late, until};
use crate::publish::send::CancelledAfterEnqueue;

/// Told how something a cut-off publish left behind failed.
type Late = Arc<dyn Fn(anyhow::Error) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

#[derive(Clone)]
pub(crate) struct Cutoff {
    at: Instant,
    late: Late,
}

impl Cutoff {
    pub(crate) fn new(at: Instant, late: Late) -> Self {
        Self { at, late }
    }

    /// Let `rest` finish by itself, reporting it if it fails.
    pub(super) fn leave(&self, rest: impl Future<Output = Result<()>> + Send + 'static) {
        let late = Arc::clone(&self.late);
        tokio::spawn(async move {
            if let Err(err) = rest.await {
                late(err).await;
            }
        });
    }
}

/// When a publish under `cutoff` has to be over.
pub(super) fn deadline(cutoff: Option<&Cutoff>) -> Option<Instant> {
    cutoff.map(|cutoff| cutoff.at)
}

impl Publisher {
    /// This publisher for one publish that has to be over by `cutoff`.
    pub(crate) fn cut_off_by(mut self, cutoff: Option<Cutoff>) -> Self {
        self.cutoff = cutoff;
        self
    }

    /// A step that comes before the batch is handed to a stream. Cut off here,
    /// the publish sent nothing.
    pub(super) async fn before_sending<T>(
        &self,
        step: &str,
        work: impl Future<Output = Result<T>> + Unpin,
    ) -> Result<T> {
        until(deadline(self.cutoff.as_ref()), work)
            .await
            .unwrap_or_else(|| Err(too_late(step)))
    }

    /// The answer to a batch that was handed to a stream. Cut off here, its
    /// outcome is unknown.
    pub(super) async fn answered(&self, mut answer: Answer<Acked>) -> AckOutcome {
        let cancelled = CancelledAfterEnqueue::armed();
        let Some(outcome) = until(deadline(self.cutoff.as_ref()), &mut answer).await else {
            if let Some(cutoff) = &self.cutoff {
                cutoff.leave(async move { answer.await.map(drop) });
            }
            let unanswered = answer::lost("the broker had not answered");
            return Err(unanswered.context(CutShort::new("the reconnect deadline passed")));
        };
        cancelled.answered();
        outcome
    }
}
