//! One request's answer, from the task that owns the stream it goes out on.
//!
//! Such a task can stop without answering: it is aborted, or its stream fails.
//! A write it was handed may be on the broker by then. The channel is private
//! here so that a wait cannot report that as a plain error.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use anyhow::Result;
use tokio::sync::oneshot;

use crate::AckLost;

/// Where the task reports a request's outcome.
pub(crate) struct Reply<T>(oneshot::Sender<Result<T>>);

impl<T> Reply<T> {
    /// Hands the outcome back if the caller no longer waits for it.
    pub(crate) fn send(self, outcome: Result<T>) -> Result<(), Result<T>> {
        self.0.send(outcome)
    }
}

/// The caller's side: resolves to the outcome.
pub(crate) struct Answer<T> {
    outcome: oneshot::Receiver<Result<T>>,
    stopped: &'static str,
    write: bool,
}

impl<T> Future for Answer<T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let outcome = ready!(Pin::new(&mut self.outcome).poll(cx));
        Poll::Ready(outcome.unwrap_or_else(|_| {
            Err(if self.write {
                lost(self.stopped)
            } else {
                anyhow::anyhow!(self.stopped)
            })
        }))
    }
}

/// The two sides of a request that may change something on the broker. If the
/// task stops without answering, the outcome is an [`AckLost`] saying
/// `stopped`.
pub(crate) fn for_write<T>(stopped: &'static str) -> (Reply<T>, Answer<T>) {
    pair(stopped, true)
}

/// The two sides of a request that changes nothing on the broker.
pub(crate) fn for_read<T>(stopped: &'static str) -> (Reply<T>, Answer<T>) {
    pair(stopped, false)
}

fn pair<T>(stopped: &'static str, write: bool) -> (Reply<T>, Answer<T>) {
    let (reply, outcome) = oneshot::channel();
    let answer = Answer {
        outcome,
        stopped,
        write,
    };
    (Reply(reply), answer)
}

/// A write that went out and was not answered.
pub(crate) fn lost(reason: impl Into<String>) -> anyhow::Error {
    AckLost {
        reason: reason.into(),
    }
    .into()
}
