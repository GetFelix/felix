//! Blocking group polls that a signal interrupted.
//!
//! The broker does not learn that a caller stopped waiting, so an abandoned
//! long poll still claims the next record. A program that caught
//! `KeyboardInterrupt` and polled again would leave one behind each time, and
//! together they can use up a record's delivery attempts. So the poll runs on a
//! task of its own, and the next call for the same group takes it over.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::task::{JoinError, JoinHandle};

/// How long a claim is taken to stand when the poll did not say.
pub(crate) const DEFAULT_CLAIM: Duration = Duration::from_secs(30);

/// Which calls can take over an interrupted poll.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct PollKey {
    pub(crate) tenant_id: String,
    pub(crate) namespace: String,
    pub(crate) stream: String,
    pub(crate) shard: u32,
    pub(crate) group: String,
    pub(crate) consumer: Option<String>,
    pub(crate) max_records: u32,
}

type Records<T> = anyhow::Result<Vec<T>>;

struct Parked<T> {
    poll: JoinHandle<Records<T>>,
    since: Instant,
    /// Past this the broker has stopped waiting and any claim has lapsed.
    keep: Duration,
}

pub(crate) struct ParkedPolls<T> {
    parked: Mutex<HashMap<PollKey, Parked<T>>>,
}

impl<T: Send + 'static> ParkedPolls<T> {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            parked: Mutex::new(HashMap::new()),
        })
    }

    /// The records of the poll interrupted earlier for `key`, or of `start`
    /// when there is none or it came back with nothing.
    pub(crate) async fn poll<F>(
        self: Arc<Self>,
        key: PollKey,
        keep: Duration,
        start: F,
    ) -> Records<T>
    where
        F: Future<Output = Records<T>> + Send + 'static,
    {
        let parked = self.lock().remove(&key);
        if let Some(parked) = parked
            && parked.since.elapsed() <= parked.keep
        {
            // An error or an empty answer is old news: ask again.
            if let Ok(Ok(records)) = self.wait(&key, parked.poll, parked.keep).await
                && !records.is_empty()
            {
                return Ok(records);
            }
        }
        self.wait(&key, tokio::spawn(start), keep).await?
    }

    async fn wait(
        &self,
        key: &PollKey,
        poll: JoinHandle<Records<T>>,
        keep: Duration,
    ) -> Result<Records<T>, JoinError> {
        let mut waiting = Waiting {
            polls: self,
            key,
            keep,
            poll: Some(poll),
        };
        let answer = waiting.poll.as_mut().expect("set above").await;
        waiting.poll = None;
        answer
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<PollKey, Parked<T>>> {
        self.parked.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// A call waiting on a poll, which parks it if the call is dropped.
struct Waiting<'a, T: Send + 'static> {
    polls: &'a ParkedPolls<T>,
    key: &'a PollKey,
    keep: Duration,
    poll: Option<JoinHandle<Records<T>>>,
}

impl<T: Send + 'static> Drop for Waiting<'_, T> {
    fn drop(&mut self) {
        if let Some(poll) = self.poll.take() {
            let parked = Parked {
                poll,
                since: Instant::now(),
                keep: self.keep,
            };
            self.polls.lock().insert(self.key.clone(), parked);
        }
    }
}

#[cfg(test)]
mod tests;
