//! Heartbeats sent together: every group's heartbeat for members on one
//! broker that is handed off within a short window goes in one message,
//! and the answer holds one result per heartbeat, in order. Appends that
//! carry entries, heartbeats a read waits on, and every other message, go on
//! their own at once. See
//! `docs/per-shard-raft.md`, "Heartbeats sent together".

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use felix_common::random::HashMap;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use tokio::sync::oneshot;

use super::RuntimeConfig;
use super::network::{Addressee, RaftReply, RaftRequest, RaftTransport, Refused, Request};
use super::wire::MAX_BEATS;

type Answer = Result<RaftReply, Refused>;

/// A [`RaftTransport`] that holds each heartbeat for up to its window and
/// sends the ones for each broker together.
pub(crate) struct Beats {
    inner: Arc<dyn RaftTransport>,
    window: Duration,
    /// How long the receiver waits for the rest once one has answered.
    wait: Duration,
    queued: Arc<parking_lot::Mutex<Queued>>,
    /// Where a batch's timer and send run: the transport's runtime, never
    /// the group thread of whichever heartbeat opened the batch. There a
    /// busy thread would hold up every other group's heartbeat in the batch,
    /// a cache's behind a stream's (#3503). Nor the broker runtime when the
    /// transport has its own: stream groups can keep that one busy (#3808).
    home: Option<tokio::runtime::Handle>,
}

#[derive(Default)]
struct Queued {
    batches: HashMap<Arc<str>, Batch>,
    /// Numbers the batches, so a window's timer sends only its own.
    next: u64,
}

struct Batch {
    id: u64,
    beats: Vec<RaftRequest>,
    waiters: Vec<oneshot::Sender<Answer>>,
}

impl Beats {
    /// `inner`, with heartbeats held for up to `window`, and the receiver
    /// told to wait up to `wait` for the rest once one has answered. A zero
    /// window sends each on its own, as `inner` does.
    #[cfg(test)]
    pub(crate) fn wrap(
        inner: Arc<dyn RaftTransport>,
        window: Duration,
        wait: Duration,
    ) -> Arc<dyn RaftTransport> {
        Self::wrap_on(inner, window, wait, None)
    }

    /// [`Self::wrap`], with batches timed and sent on `home`, or on the
    /// current runtime without one.
    pub(crate) fn wrap_on(
        inner: Arc<dyn RaftTransport>,
        window: Duration,
        wait: Duration,
        home: Option<tokio::runtime::Handle>,
    ) -> Arc<dyn RaftTransport> {
        if window.is_zero() {
            return inner;
        }
        Arc::new(Self {
            inner,
            window,
            wait,
            queued: Arc::default(),
            home: home.or_else(|| tokio::runtime::Handle::try_current().ok()),
        })
    }

    /// `inner` wrapped as `config` says: its `beat_window`, and a wait of
    /// [`straggler_wait`], with batches sent from `home`.
    pub(crate) fn for_config(
        inner: Arc<dyn RaftTransport>,
        config: &RuntimeConfig,
        home: Option<tokio::runtime::Handle>,
    ) -> Arc<dyn RaftTransport> {
        Self::wrap_on(inner, config.beat_window, straggler_wait(config), home)
    }
}

/// How long a receiver waits for the rest of a batch once one heartbeat has
/// answered: a quarter of the heartbeat, never under the window. When the
/// whole broker stalls, its members come back a few milliseconds apart, and a
/// member answered slow fails that heartbeat's ack, so a read-index round
/// gets no quorum and goes again. A quarter heartbeat covers that spread and
/// still answers well before the next heartbeat is due.
pub(crate) fn straggler_wait(config: &RuntimeConfig) -> Duration {
    (config.heartbeat / 4).max(config.beat_window)
}

/// Run `work` on `home`, or on the current runtime without one.
fn spawn(home: Option<&tokio::runtime::Handle>, work: impl Future<Output = ()> + Send + 'static) {
    drop(match home {
        Some(home) => home.spawn(work),
        None => tokio::spawn(work),
    });
}

/// Send `batch` and hand each heartbeat its answer.
fn flush(
    home: Option<&tokio::runtime::Handle>,
    inner: &Arc<dyn RaftTransport>,
    wait: Duration,
    batch: Batch,
) {
    let inner = Arc::clone(inner);
    // On its own task, so a caller that stops waiting does not take the
    // other groups' heartbeats with it.
    spawn(home, async move {
        let count = batch.beats.len();
        let mut answers = inner.send_beats(batch.beats, wait).await.into_iter();
        for waiter in batch.waiters {
            let answer = answers.next().unwrap_or_else(|| {
                Err(Refused::Unreachable(format!(
                    "the transport answered fewer than {count} heartbeats"
                )))
            });
            let _ = waiter.send(answer);
        }
    });
}

fn is_beat(request: &RaftRequest) -> bool {
    matches!(&request.body, Request::Append(rpc) if rpc.entries.is_empty())
}

#[async_trait]
impl RaftTransport for Beats {
    async fn send(&self, request: RaftRequest) -> Answer {
        let diag_cache = is_beat(&request) && request.group.shard.kind == crate::ShardKind::Cache;
        let diag_alone = request.beat.alone;
        let diag_at = std::time::Instant::now();
        let answer = self.send_inner(request).await;
        if diag_cache {
            tracing::info!(
                took_us = diag_at.elapsed().as_micros() as u64,
                alone = diag_alone,
                ok = answer.is_ok(),
                "diag3808 cache beat"
            );
        }
        answer
    }

    async fn send_beats(&self, beats: Vec<RaftRequest>, wait: Duration) -> Vec<Answer> {
        self.inner.send_beats(beats, wait).await
    }
}

impl Beats {
    async fn send_inner(&self, request: RaftRequest) -> Answer {
        // A heartbeat a read waits on is answered whenever its member
        // answers, not cut short by another group's answer in the batch.
        if !is_beat(&request) || request.beat.alone {
            return self.inner.send(request).await;
        }
        let broker = Arc::clone(&request.to().broker);
        let (waiter, answer) = oneshot::channel();
        let (full, timer) = {
            let mut queued = self.queued.lock();
            let Queued { batches, next } = &mut *queued;
            let batch = batches.entry(Arc::clone(&broker)).or_insert_with(|| {
                *next += 1;
                Batch {
                    id: *next,
                    beats: Vec::new(),
                    waiters: Vec::new(),
                }
            });
            let first = batch.beats.is_empty();
            batch.beats.push(request);
            batch.waiters.push(waiter);
            match batch.beats.len() >= MAX_BEATS {
                true => (batches.remove(&broker), None),
                false => (None, first.then_some(batch.id)),
            }
        };
        let home = self.home.as_ref();
        if let Some(full) = full {
            flush(home, &self.inner, self.wait, full);
        } else if let Some(id) = timer {
            let queued = Arc::clone(&self.queued);
            let inner = Arc::clone(&self.inner);
            let (window, wait) = (self.window, self.wait);
            let timer_home = self.home.clone();
            spawn(home, async move {
                tokio::time::sleep(window).await;
                let batch = {
                    let mut queued = queued.lock();
                    match queued.batches.get(&broker) {
                        Some(batch) if batch.id == id => queued.batches.remove(&broker),
                        // Sent when it filled up; a newer batch has its own timer.
                        _ => None,
                    }
                };
                if let Some(batch) = batch {
                    flush(timer_home.as_ref(), &inner, wait, batch);
                }
            });
        }
        answer.await.unwrap_or_else(|_| {
            Err(Refused::Unreachable(
                "the heartbeat was dropped before it was sent".into(),
            ))
        })
    }
}

/// Answer each heartbeat with `handle`, all at once, in their order. A
/// member still silent `wait` after the first answer is answered
/// [`Refused::Slow`], so it holds the others up by no more than that. Until
/// the first answer every member is as slow, and all wait: the broker is
/// slow, not one member.
///
/// Nor does the wait for the rest run past the sender's `deadline` (counted
/// from now, zero for none) less one `wait` for the trip back: a late first
/// answer must not turn the whole batch into timeouts.
pub(crate) async fn answer_each<F, Fut>(
    beats: Vec<RaftRequest>,
    wait: Duration,
    deadline: Duration,
    handle: F,
) -> Vec<Answer>
where
    F: Fn(RaftRequest) -> Fut,
    Fut: Future<Output = Answer>,
{
    let addressees: Vec<Addressee> = beats
        .iter()
        .map(|beat| Addressee {
            group: beat.group.clone(),
            to: beat.to.clone(),
        })
        .collect();
    let received = tokio::time::Instant::now();
    let mut answers: Vec<Option<Answer>> = (0..beats.len()).map(|_| None).collect();
    let mut pending: FuturesUnordered<_> = beats
        .into_iter()
        .enumerate()
        .map(|(at, beat)| handle(beat).map(move |answer| (at, answer)))
        .collect();
    if let Some((at, answer)) = pending.next().await {
        answers[at] = Some(answer);
    }
    let mut cut = tokio::time::Instant::now() + wait;
    if !deadline.is_zero() {
        cut = cut.min(received + deadline.saturating_sub(wait));
    }
    while let Ok(Some((at, answer))) = tokio::time::timeout_at(cut, pending.next()).await {
        answers[at] = Some(answer);
    }
    answers
        .into_iter()
        .zip(addressees)
        .map(|(answer, to)| answer.unwrap_or_else(|| Err(Refused::Slow(Box::new(to)))))
        .collect()
}

#[cfg(test)]
mod tests;
