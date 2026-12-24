//! Cache and counter requests through a [`Connection`].
//!
//! Each goes to one of the client's cache workers, round-robin; see
//! `crate::cache` for how a worker carries it.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use felix_wire::{CacheCondition, Message};
use tokio::sync::watch;
use tokio::time::Instant;

use super::Connection;
use super::cache_streams::open_cache_worker;
use crate::AuthError;
use crate::answer::{self, Reply};
use crate::cache::{
    CacheConditionResult, CacheRequest, CacheWorker, LeaseWrite, StreamState, Unsent,
    VersionedValue, is_write,
};

/// How long a request waits for a stream that is being opened again.
const STREAM_WAIT: Duration = Duration::from_secs(1);

impl Connection {
    /// Cache requests in flight on each cache connection, for metrics.
    ///
    /// Approximate: the count is raised after a request is queued and lowered
    /// by the worker that answers it, and the two can race.
    pub fn cache_conn_counts(&self) -> Vec<usize> {
        self.cache_conn_counts
            .iter()
            .map(|count| count.load(Ordering::Relaxed))
            .collect()
    }

    /// Store `value` under `key`, expiring after `ttl_ms` when one is given.
    pub async fn cache_put(
        &self,
        tenant_id: &str,
        namespace: &str,
        cache: &str,
        key: &str,
        value: Bytes,
        ttl_ms: Option<u64>,
    ) -> Result<()> {
        // Cache ops are delegated to a pool of single-writer cache workers.
        let request_id = self.cache_request_counter.fetch_add(1, Ordering::Relaxed);
        let message = Message::CachePut {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            cache: cache.to_string(),
            key: key.to_string(),
            value,
            request_id: Some(request_id),
            ttl_ms,
        };
        self.cache_exchange(message, |message, response| CacheRequest::Put {
            request_id,
            message,
            response,
        })
        .await
    }

    /// The value stored under `key`, or `None` when there is none.
    pub async fn cache_get(
        &self,
        tenant_id: &str,
        namespace: &str,
        cache: &str,
        key: &str,
    ) -> Result<Option<Bytes>> {
        // Cache ops are delegated to a pool of single-writer cache workers.
        let request_id = self.cache_request_counter.fetch_add(1, Ordering::Relaxed);
        let message = Message::CacheGet {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            cache: cache.to_string(),
            key: key.to_string(),
            request_id: Some(request_id),
        };
        self.cache_exchange(message, |message, response| CacheRequest::Get {
            request_id,
            message,
            response,
        })
        .await
    }

    /// Remove a key, reporting the value it held.
    ///
    /// `Ok(None)` means the key was not there. Both are answers: a delete is not
    /// an error just because there was nothing to remove.
    pub async fn cache_delete(
        &self,
        tenant_id: &str,
        namespace: &str,
        cache: &str,
        key: &str,
    ) -> Result<Option<Bytes>> {
        let request_id = self.cache_request_counter.fetch_add(1, Ordering::Relaxed);
        let message = Message::CacheDelete {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            cache: cache.to_string(),
            key: key.to_string(),
            request_id: Some(request_id),
        };
        self.cache_exchange(message, |message, response| CacheRequest::Get {
            request_id,
            message,
            response,
        })
        .await
    }

    /// The value stored under `key` with its version, or `None` when there is
    /// none. Pass the version to [`Self::cache_put_if`] or
    /// [`Self::cache_delete_if`] to write only if nothing changed since.
    pub async fn cache_get_versioned(
        &self,
        tenant_id: &str,
        namespace: &str,
        cache: &str,
        key: &str,
    ) -> Result<Option<VersionedValue>> {
        let request_id = self.cache_request_counter.fetch_add(1, Ordering::Relaxed);
        let message = Message::CacheGet {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            cache: cache.to_string(),
            key: key.to_string(),
            request_id: Some(request_id),
        };
        self.cache_exchange(message, |message, response| CacheRequest::Versioned {
            request_id,
            message,
            response,
        })
        .await
    }

    /// Store `value` under `key` only if the key's current entry meets
    /// `condition`: absent (never written, deleted, or expired), or at
    /// exactly the given version.
    ///
    /// The check and the write are atomic on the key's owner. A refusal is an
    /// answer, not an error: `applied` is false and `version` is the key's
    /// current version. Applied, `version` is the one this put wrote.
    #[allow(clippy::too_many_arguments)]
    pub async fn cache_put_if(
        &self,
        tenant_id: &str,
        namespace: &str,
        cache: &str,
        key: &str,
        value: Bytes,
        ttl_ms: Option<u64>,
        condition: CacheCondition,
    ) -> Result<CacheConditionResult> {
        let request_id = self.cache_request_counter.fetch_add(1, Ordering::Relaxed);
        self.conditional(
            Message::CachePutIf {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                cache: cache.to_string(),
                key: key.to_string(),
                value,
                ttl_ms,
                condition,
                request_id,
                lease_token: false,
            },
            request_id,
        )
        .await
        .map(|answer| answer.result)
    }

    /// [`Self::cache_put_if`] on a lease cache, asking for a lease token if
    /// the write applies.
    ///
    /// Winning the write is what makes the caller the lease's holder, so only
    /// an applied write gets a token, granting what the caller's lease
    /// templates name for `key`. A renewal (a put at the held version) gets a
    /// fresh one. The token lasts as long as the entry's TTL, capped by the
    /// broker and by the caller's own token. Present it with
    /// [`Self::with_identity_token`]; streams opened with it end when it
    /// expires.
    ///
    /// Fails without writing anything when the broker did not advertise
    /// [`felix_wire::FEATURE_LEASE_TOKEN`], or when it refuses the mint: the
    /// caller's token is itself a lease or delegated token, holds no template
    /// naming this cache, or `key` cannot be part of a name.
    #[allow(clippy::too_many_arguments)]
    pub async fn cache_put_if_lease(
        &self,
        tenant_id: &str,
        namespace: &str,
        cache: &str,
        key: &str,
        value: Bytes,
        ttl_ms: Option<u64>,
        condition: CacheCondition,
    ) -> Result<LeaseWrite> {
        if !felix_wire::supports_feature(self.server_features_hi, felix_wire::FEATURE_LEASE_TOKEN) {
            return Err(anyhow::anyhow!("this broker does not mint lease tokens"));
        }
        let request_id = self.cache_request_counter.fetch_add(1, Ordering::Relaxed);
        self.conditional(
            Message::CachePutIf {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                cache: cache.to_string(),
                key: key.to_string(),
                value,
                ttl_ms,
                condition,
                request_id,
                lease_token: true,
            },
            request_id,
        )
        .await
    }

    /// Remove `key` only if its current version is `version`, atomically as
    /// [`Self::cache_put_if`] checks. Refused, `version` in the answer is the
    /// key's current one.
    pub async fn cache_delete_if(
        &self,
        tenant_id: &str,
        namespace: &str,
        cache: &str,
        key: &str,
        version: u64,
    ) -> Result<CacheConditionResult> {
        let request_id = self.cache_request_counter.fetch_add(1, Ordering::Relaxed);
        self.conditional(
            Message::CacheDeleteIf {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                cache: cache.to_string(),
                key: key.to_string(),
                version,
                request_id,
            },
            request_id,
        )
        .await
        .map(|answer| answer.result)
    }

    async fn conditional(&self, message: Message, request_id: u64) -> Result<LeaseWrite> {
        self.cache_exchange(message, |message, response| CacheRequest::Conditional {
            request_id,
            message,
            response,
        })
        .await
    }

    /// Hand `message` to a cache worker, as the request `build` makes of it,
    /// and wait for the answer.
    ///
    /// A worker that lost its stream before writing the request hands it back,
    /// and another takes it. A request that was written is never sent again
    /// here, whatever became of it.
    async fn cache_exchange<T>(
        &self,
        message: Message,
        build: impl Fn(Message, Reply<T>) -> CacheRequest,
    ) -> Result<T> {
        const STOPPED: &str = "the cache stream was stopped before the broker answered";
        // Boxed: once per client, on a path every request takes.
        let workers = self
            .cache_workers
            .opened
            .get_or_try_init(|| Box::pin(self.open_cache_workers()))
            .await?;
        // Spent only while waiting for a stream, not in a worker's queue.
        let mut patience = STREAM_WAIT;
        let mut message = message;
        loop {
            let turn = self.cache_worker_rr.fetch_add(1, Ordering::Relaxed);
            let worker = with_stream(workers, turn, &mut patience).await?;
            let (response, answer) = if is_write(&message) {
                answer::for_write(STOPPED)
            } else {
                answer::for_read(STOPPED)
            };
            // Its queue closes only once the worker has stopped.
            if let Err(unsent) = self.enqueue_cache(worker, build(message, response)).await {
                message = unsent.into_message();
                continue;
            }
            match answer.await {
                Err(err) if err.is::<Unsent>() => {
                    message = *err.downcast::<Unsent>()?.0;
                }
                outcome => return outcome,
            }
        }
    }

    /// Hand a request to `worker` and count it as in flight. The request comes
    /// back if the worker has stopped.
    async fn enqueue_cache(
        &self,
        worker: &CacheWorker,
        request: CacheRequest,
    ) -> Result<(), Box<CacheRequest>> {
        let conn_index = worker.conn_index;
        let sent = worker.tx.send(request).await;
        sent.map_err(|back| Box::new(back.0))?;
        let current = self.cache_conn_counts[conn_index].fetch_add(1, Ordering::Relaxed) + 1;
        t_gauge!("felix_client_cache_conn_ops", "conn" => conn_index.to_string())
            .set(current as f64);
        t_counter!(
            "felix_client_cache_conn_ops_total",
            "conn" => conn_index.to_string()
        )
        .increment(1);
        Ok(())
    }

    /// Add a signed delta to a counter, answering with the sum including it.
    ///
    /// A counter is scoped exactly as a cache key is — same registered cache
    /// scope, same key-to-shard routing, same owner — but lives beside the
    /// cache, not in it: a counter and a cache value may share a key and are
    /// unrelated. **Delivery is at least once**: a retry after a lost
    /// acknowledgement counts twice, because deltas carry no dedupe identity.
    /// An application that cannot tolerate that keeps its own idempotency key
    /// outside the counter.
    ///
    /// Fails without sending anything when the broker did not advertise
    /// [`felix_wire::FEATURE_COUNTERS`], which it does only with a counter
    /// log: an unrecognised message type is fatal to a broker's control loop.
    pub async fn counter_add(
        &self,
        tenant_id: &str,
        namespace: &str,
        cache: &str,
        key: &str,
        delta: i64,
    ) -> Result<i64> {
        if !felix_wire::supports_feature(self.server_features, felix_wire::FEATURE_COUNTERS) {
            return Err(anyhow::anyhow!("this broker does not support counters"));
        }
        let request_id = self.cache_request_counter.fetch_add(1, Ordering::Relaxed);
        let message = Message::CounterAdd {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            cache: cache.to_string(),
            key: key.to_string(),
            delta,
            request_id,
        };
        self.counter_round_trip(message, request_id)
            .await?
            .context("an add always answers with the sum it produced")
    }

    /// Read a counter's sum. `Ok(None)` means the counter has never been
    /// written — a different answer from a sum of zero, exactly as a cache
    /// miss differs from a stored empty value.
    pub async fn counter_get(
        &self,
        tenant_id: &str,
        namespace: &str,
        cache: &str,
        key: &str,
    ) -> Result<Option<i64>> {
        if !felix_wire::supports_feature(self.server_features, felix_wire::FEATURE_COUNTERS) {
            return Err(anyhow::anyhow!("this broker does not support counters"));
        }
        let request_id = self.cache_request_counter.fetch_add(1, Ordering::Relaxed);
        let message = Message::CounterGet {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            cache: cache.to_string(),
            key: key.to_string(),
            request_id,
        };
        self.counter_round_trip(message, request_id).await
    }

    async fn counter_round_trip(&self, message: Message, request_id: u64) -> Result<Option<i64>> {
        self.cache_exchange(message, |message, response| CacheRequest::Counter {
            request_id,
            message,
            response,
        })
        .await
    }

    /// Each open cache worker's stream state.
    #[cfg(test)]
    pub(crate) fn cache_streams(&self) -> Vec<watch::Receiver<StreamState>> {
        let workers = self.cache_workers.opened.get();
        let workers = workers.map(Vec::as_slice).unwrap_or_default();
        workers.iter().map(|worker| worker.stream.clone()).collect()
    }

    async fn open_cache_workers(&self) -> Result<Vec<CacheWorker>> {
        // Not tracked for `is_usable`, which only judges clients that open
        // their workers up front.
        let mut connections = Vec::new();
        let mut workers = Vec::with_capacity(self.cache_workers.on_demand);
        for _ in 0..self.cache_workers.on_demand {
            workers.push(
                open_cache_worker(
                    &self.cache_node,
                    &self.credentials,
                    &self.cache_conn_counts,
                    &mut connections,
                    self.runtime_config,
                )
                .await?,
            );
        }
        Ok(workers)
    }
}

/// The first of `workers` that has a stream, starting from the one whose
/// `turn` it is.
///
/// When none has, and some worker is still on its first try at another, the
/// first to get one is waited for, for as long as `patience` lasts: that is
/// a round trip or two. Past it, or when every worker's tries are failing,
/// the request fails with nothing sent.
///
/// Tries that fail for want of a token are up to 30 s apart, and a `Client`
/// does not reconnect for them. So the request has one worker try at once, and
/// waits for that. It costs a call to the token source, like any stream open.
async fn with_stream<'a>(
    workers: &'a [CacheWorker],
    turn: usize,
    patience: &mut Duration,
) -> Result<&'a CacheWorker> {
    let start = turn % workers.len();
    let in_turn = || workers[start..].iter().chain(&workers[..start]);
    let mut waited = false;
    let mut before = None;
    loop {
        let mut waiting = Vec::new();
        let mut reopening = false;
        let mut down = None;
        for worker in in_turn() {
            // A worker whose task was dropped never said it stopped.
            if worker.tx.is_closed() {
                continue;
            }
            // Cloned so a change after this look is one `changed` reports.
            let mut stream = worker.stream.clone();
            let state = stream.borrow_and_update().clone();
            match state {
                StreamState::Open => return Ok(worker),
                StreamState::Reopening => reopening = true,
                StreamState::Down(why) => {
                    down.get_or_insert((worker, why));
                }
                StreamState::Stopped => continue,
            }
            waiting.push(stream);
        }
        if let Some((worker, why)) = &down
            && !reopening
            && !waited
            && why.is::<AuthError>()
        {
            worker.try_now.notify_one();
            before = Some(Arc::clone(why));
            reopening = true;
        }
        if reopening {
            waited = true;
            let since = Instant::now();
            let changed = tokio::time::timeout(*patience, any_changed(waiting)).await;
            *patience = patience.saturating_sub(since.elapsed());
            if changed.is_ok() {
                continue;
            }
        }
        return Err(match down.map(|(_, why)| why).or(before) {
            Some(why) => no_cache_stream(&format!("{why:#}"), why.downcast_ref().cloned()),
            None if reopening => no_cache_stream("still opening another", None),
            None => no_cache_stream("the connection to the broker was lost", None),
        });
    }
}

/// Wait until one of `streams` changes state.
async fn any_changed(mut streams: Vec<watch::Receiver<StreamState>>) {
    let mut changes: Vec<_> = streams
        .iter_mut()
        .map(|stream| Box::pin(stream.changed()))
        .collect();
    std::future::poll_fn(|cx| {
        for change in &mut changes {
            if change.as_mut().poll(cx).is_ready() {
                return Poll::Ready(());
            }
        }
        Poll::Pending
    })
    .await;
}

/// The error for a request no cache worker can take. An authentication failure
/// behind it stays the error's type, so a caller can tell a bad token from a
/// broker in trouble.
fn no_cache_stream(why: &str, auth: Option<AuthError>) -> anyhow::Error {
    let said = format!("no cache stream to the broker is open ({why}); nothing was sent");
    match auth {
        Some(auth) => anyhow::Error::new(auth).context(said),
        None => anyhow::anyhow!(said),
    }
}

/// A client's cache workers: opened at connect, or on its first cache
/// request, so a client that never uses the cache holds no cache connections.
pub(super) struct CacheWorkers {
    opened: tokio::sync::OnceCell<Vec<CacheWorker>>,
    /// How many to open on first use, when none were opened up front.
    on_demand: usize,
}

impl CacheWorkers {
    pub(super) fn opened(workers: Vec<CacheWorker>) -> Self {
        Self {
            opened: tokio::sync::OnceCell::new_with(Some(workers)),
            on_demand: 0,
        }
    }

    pub(super) fn on_demand(count: usize) -> Self {
        Self {
            opened: tokio::sync::OnceCell::new(),
            on_demand: count.max(1),
        }
    }

    pub(super) fn opens_on_demand(&self) -> bool {
        self.on_demand > 0
    }
}

#[cfg(test)]
mod tests;
