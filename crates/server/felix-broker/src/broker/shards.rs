//! Resolving a stream shard to its live state, opening it on first use.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::Broker;
use super::keys::{StreamKeyRef, TopicKey, TopicKeyRef};
use super::metadata::{ConsistencyLevel, StreamMetadata};
use super::publish::LogDelivery;
use crate::durable::StreamLog;
use crate::error::{BrokerError, NotReadable, Result};
use crate::stream::{ReadBound, StreamState};

/// Byte ceiling on the replay ring refill at startup.
///
/// The record count is already capped by the ring's capacity; this bounds the
/// payload bytes a single pathological stream can pull in while a broker is
/// starting, so one stream of very large records cannot stall registration of
/// every other stream behind it.
const HYDRATE_MAX_BYTES: usize = 64 * 1024 * 1024;

/// How long [`Broker::lead_from_tail`] waits for a discarded hold's release
/// task to end. Without a stuck fanout that takes one scheduling turn; the
/// callers retry on a later pass.
const RELEASE_SETTLE_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

/// The logs an engine opened itself and gave to
/// [`Broker::open_stream_on_engine_log`]. The storage provider does not
/// know them, so it cannot close them when their stream goes.
pub trait EngineLogs: Send + Sync + std::fmt::Debug {
    /// Stop the engine's members of every shard of the stream at
    /// incarnation `through` or an earlier one, and close their logs. The
    /// broker closes or deletes those directories as soon as this returns.
    fn close_through<'a>(
        &'a self,
        tenant_id: &'a str,
        namespace: &'a str,
        stream: &'a str,
        through: u64,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

    /// [`Self::close_through`] for a cache's shards, on a log or in memory. A
    /// stream of the same name keeps its own members.
    fn close_cache_through<'a>(
        &'a self,
        tenant_id: &'a str,
        namespace: &'a str,
        cache: &'a str,
        through: u64,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        let _ = (tenant_id, namespace, cache, through);
        Box::pin(std::future::ready(()))
    }
}

/// Asked before a read of a stream on its engine's log. A follower's log
/// may not hold a trim the leader has already answered, and a deposed
/// leader that has not heard its successor may not either, so the engine
/// first brings the member up to a read index the current leader gave, or
/// refuses the read.
pub trait FollowerReads: Send + Sync + std::fmt::Debug {
    /// Ok when this broker may serve the read now. `tail` is a read that
    /// starts at the committed tail, a `Latest` or plain subscribe: a
    /// leader serves it at once and answers `Some` of the term it leads, a
    /// follower still applies the read index, since its own tail can be
    /// below a floor the leader answered. Live delivery is never asked.
    #[allow(clippy::type_complexity)]
    fn before_read<'a>(
        &'a self,
        tenant_id: &'a str,
        namespace: &'a str,
        stream: &'a str,
        shard: u32,
        tail: bool,
    ) -> std::pin::Pin<
        Box<dyn Future<Output = std::result::Result<Option<u64>, NotReadable>> + Send + 'a>,
    >;

    /// After a tail subscriber that [`FollowerReads::before_read`] let
    /// through on a leader's `term` is registered. Ok when the member still
    /// leads `term`, so a later deposal ends the subscriber. Otherwise a
    /// retryable refusal, and the caller drops the registration: a barrier
    /// after registering cannot cover what was delivered before it.
    fn after_tail_join<'a>(
        &'a self,
        tenant_id: &'a str,
        namespace: &'a str,
        stream: &'a str,
        shard: u32,
        term: u64,
    ) -> std::pin::Pin<Box<dyn Future<Output = std::result::Result<(), NotReadable>> + Send + 'a>>;
}

/// A record's payload and headers block, the bytes the replay ring holds for it.
fn record_bytes(record: &felix_storage::log::LogRecord) -> usize {
    record.payload.len() + record.headers.as_deref().map_or(0, bytes::Bytes::len)
}

/// Where a stream's sequence may stand: its log's tail, or for a stream on
/// its engine's log what the engine says is committed, `None` while it
/// cannot say.
async fn visible_end(state: &StreamState, log: &StreamLog) -> Result<Option<u64>> {
    let tail = log.tail_offset().await?;
    if !state.engine_log {
        return Ok(Some(tail));
    }
    Ok(match state.read_bound() {
        ReadBound::Committed(end) => Some(end.min(tail)),
        _ => None,
    })
}

impl Broker {
    /// Resolve a stream shard to a handle, opening the shard if this broker
    /// has not served it before.
    pub async fn resolve_stream_handle(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> Result<StreamHandle> {
        let state = self
            .get_stream_state(tenant_id, namespace, stream, shard)
            .await?;
        if !state.active.load(Ordering::Acquire) {
            return Err(BrokerError::StreamHandleInactive(state.handle_id));
        }
        Ok(StreamHandle {
            state,
            namespace: Arc::from(namespace),
            stream: Arc::from(stream),
            shard,
        })
    }

    /// The log of a stream shard this broker already serves, whatever
    /// incarnation it was opened at. `None` without opening anything.
    pub async fn served_stream_log(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> Option<StreamLog> {
        self.topics
            .read()
            .await
            .get(&TopicKeyRef::new(tenant_id, namespace, stream, shard))
            .and_then(|state| state.durable.clone())
    }

    /// End every subscription this broker serves on one stream shard.
    ///
    /// Each subscriber still receives what was already queued for it; its feed
    /// then ends, which is how a client learns to resubscribe elsewhere once
    /// the shard has moved. With a `handoff`, each feed also records where the
    /// shard went and the exact offset to resume from, which
    /// [`crate::SubscriptionReceiver::moved`] reports once the feed is drained.
    /// Returns how many ended.
    pub async fn end_subscriptions(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        handoff: Option<crate::ShardHandoff>,
    ) -> usize {
        self.topics
            .read()
            .await
            .get(&TopicKeyRef::new(tenant_id, namespace, stream, shard))
            .map_or(0, |state| {
                state.end_subscribers(handoff.map(crate::handoff::Ending::Moved))
            })
    }

    /// End every subscription this broker serves on one stream shard it
    /// has stopped leading, telling each reader the shard moved so it
    /// subscribes again wherever the shard is led now. Unlike a move, no
    /// resume offset is given: the reader resumes after the last record it
    /// saw. Returns how many ended.
    pub async fn end_deposed_subscriptions(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> usize {
        self.topics
            .read()
            .await
            .get(&TopicKeyRef::new(tenant_id, namespace, stream, shard))
            .map_or(0, |state| {
                state.end_subscribers(Some(crate::handoff::Ending::Deposed))
            })
    }

    /// Drop the batches one stream shard holds back from readers, and its
    /// replay ring. For a shard this broker has stopped leading: what it
    /// held was never committed under its leadership. Returns how many
    /// batches were dropped.
    ///
    /// Nothing is dropped from a stream on its engine's log
    /// ([`Self::open_stream_on_engine_log`]): what it holds was committed.
    pub async fn discard_uncommitted(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> usize {
        self.topics
            .read()
            .await
            .get(&TopicKeyRef::new(tenant_id, namespace, stream, shard))
            .map_or(0, |state| state.discard_held())
    }

    /// Bring a durable stream shard's tail up to its log's, for a broker
    /// about to lead it. A hold dropped by [`Self::discard_uncommitted`]
    /// leaves records on disk that the stream never took in; the next
    /// generation commits them, and a state read has to include them once
    /// readers can see them. A no-op for a shard not opened here yet, which
    /// starts from its log's tail when it is.
    ///
    /// A stream on its engine's log is brought up to what the engine says is
    /// committed, never to the log's tail, which may hold entries a later
    /// leader cuts. Call it once the engine can say (the leader's first
    /// entry is committed) and before the first publish of the new term is
    /// handed over: a batch committed below the new tail and delivered
    /// after it would reach a resuming reader twice.
    ///
    /// Returns whether the stream now starts at that bound. False when
    /// nothing could be moved to: the shard is not open here, its engine
    /// cannot say what is committed yet, or batches are still held.
    ///
    /// [`BrokerError::ReleaseInFlight`], with nothing changed, if a release
    /// of the shard's held batches is still running after a short wait.
    pub async fn lead_from_tail(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> Result<bool> {
        self.lead_from_tail_if(tenant_id, namespace, stream, shard, || true)
            .await
    }

    /// [`Self::lead_from_tail`] for a caller whose hold on the shard can end
    /// while this runs. `still_led` is asked once the stream is at the
    /// tail, with delivery from an engine's log locked out; only if it says
    /// yes is the stream marked as led, and true returned. A stream marked
    /// after its term ended would deliver nothing to its subscribers.
    pub async fn lead_from_tail_if(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        still_led: impl FnOnce() -> bool,
    ) -> Result<bool> {
        let state = self
            .topics
            .read()
            .await
            .get(&TopicKeyRef::new(tenant_id, namespace, stream, shard))
            .cloned();
        let Some(state) = state else {
            return Ok(false);
        };
        let Some(log) = &state.durable else {
            return Ok(false);
        };
        // A hold just discarded reads as busy until its release task runs,
        // and `lead_from` skips a busy hold. Bounded because that task may be
        // in a `Block` fanout to a slow subscriber, and callers hold the shard
        // closed meanwhile; they retry on the error instead.
        if tokio::time::timeout(RELEASE_SETTLE_WAIT, state.held.settled())
            .await
            .is_err()
        {
            return Err(BrokerError::ReleaseInFlight);
        }
        // On an engine's log, what the log delivered while this broker
        // followed is finished first, so its subscribers stay. The pass is
        // locked out until the stream is marked as led. A pass stuck on a
        // full `Block` subscriber is told to end it; the wait is bounded
        // anyway, since a long catch-up read holds the lock too.
        let _wanted = state.engine_log.then(|| LeadWanted::new(&state));
        let _pass = match state.engine_log {
            true => match tokio::time::timeout(RELEASE_SETTLE_WAIT, state.log_pass.lock()).await {
                Ok(pass) => Some(pass),
                Err(_) => return Err(BrokerError::ReleaseInFlight),
            },
            false => None,
        };
        if state.engine_log {
            let handle = StreamHandle {
                state: Arc::clone(&state),
                namespace: Arc::from(namespace),
                stream: Arc::from(stream),
                shard,
            };
            if super::publish::deliver_from_log(&handle).await? == LogDelivery::Waiting {
                return Ok(false);
            }
        }
        let Some(tail) = visible_end(&state, log).await? else {
            return Ok(false);
        };
        if tail > state.tail_seq() {
            let run = tail - log.event_end(0, tail).await?;
            state.lead_from(tail, run, || super::shard_logs::accepted_leader(&state));
        } else if state.jumped() && tail == state.tail_seq() {
            // An unwatched pass jumped to the tail without counting the
            // generation-start records below it; the first publish reports them.
            let run = tail - log.event_end(0, tail).await?;
            state.set_generation_start_run(tail, run);
            state.clear_jumped();
        }
        // `lead_from` leaves a stream with held batches where it is.
        if state.tail_seq() < tail {
            return Ok(false);
        }
        // Marked before asking, with the pass locked out: a deposal that
        // lands after the answer clears the mark, and is not overwritten.
        // An earlier term's deposal cannot clear it in between, since
        // `follow_engine_log` takes the pass lock too. A stale term's retry
        // clears only a mark it set itself, never one a later term holds.
        let marked = state.engine_log && !state.leads_engine_log.swap(true, Ordering::AcqRel);
        let led = still_led();
        if !led && marked {
            state.leads_engine_log.store(false, Ordering::Release);
        }
        Ok(led)
    }

    /// This broker stopped leading a shard on its engine's log: its
    /// subscribers are served from the log again, once the batches the
    /// deposed term was handed have settled. A no-op for any other shard.
    ///
    /// Waits for a term that is opening in [`Self::lead_from_tail_if`] to be
    /// answered first, so the mark is never cleared between that term
    /// setting it and being told it leads.
    pub async fn follow_engine_log(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) {
        let state = self
            .topics
            .read()
            .await
            .get(&TopicKeyRef::new(tenant_id, namespace, stream, shard))
            .cloned();
        let Some(state) = state.filter(|state| state.engine_log) else {
            return;
        };
        // A pass stuck on a full `Block` subscriber holds the lock. The
        // caller ends the deposed term's subscribers next, so the pass is
        // told to end that one now.
        let _wanted = LeadWanted::new(&state);
        let _pass = state.log_pass.lock().await;
        state.leads_engine_log.store(false, Ordering::Release);
    }

    pub(super) async fn get_stream_state(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> std::result::Result<Arc<StreamState>, BrokerError> {
        #[cfg(feature = "perf_debug")]
        let lock_wait_start = std::time::Instant::now();
        let found = {
            let guard = self.topics.read().await;
            #[cfg(feature = "perf_debug")]
            {
                let wait_ns = lock_wait_start.elapsed().as_nanos() as u64;
                metrics::histogram!("felix_perf_topics_read_lock_wait_ns").record(wait_ns as f64);
            }
            guard
                .get(&TopicKeyRef::new(tenant_id, namespace, stream, shard))
                .cloned()
        };
        if let Some(state) = found {
            return Ok(state);
        }
        // A shard this broker has not opened yet. Registration opens shard 0;
        // any other arrives here the first time the broker is asked to serve
        // it, because ownership is decided by the control plane long after the
        // stream was registered and a broker may hold any subset.
        self.open_stream_shard(tenant_id, namespace, stream, shard)
            .await
    }

    /// Build, hydrate and install the state for one shard.
    ///
    /// Hydration happens **before** the state is visible, for the same reason
    /// registration does it in that order: a durable shard that is publishable
    /// with an empty replay ring answers `CursorTooOld` for every pre-existing
    /// cursor, and nothing upstream would know it was never initialised.
    async fn open_stream_shard(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> std::result::Result<Arc<StreamState>, BrokerError> {
        let metadata = self
            .registered_stream(tenant_id, namespace, stream, shard)
            .await?;
        if shard >= metadata.shards.max(1) {
            // Asking for a shard the stream does not have is a routing bug, and
            // opening a log for it would create a directory nothing will ever
            // read.
            return Err(BrokerError::StreamNotFound {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                stream: format!("{stream} (shard {shard} of {})", metadata.shards),
            });
        }

        if metadata.durable && self.engines_open_durable_streams() {
            return Err(BrokerError::ShardNotOpen {
                stream: stream.to_string(),
                shard,
            });
        }
        let durable = self
            .open_durable_log(tenant_id, namespace, stream, shard, &metadata)
            .await?;
        let state = self.build_stream_state(
            tenant_id, namespace, stream, shard, durable, &metadata, false,
        );
        self.install_stream_state(tenant_id, namespace, stream, shard, state, false)
            .await
    }

    /// Open a durable stream shard over `log`, which belongs to the shard's
    /// engine (a member of its Raft group) and is never appended to here.
    ///
    /// Every publish to the stream goes through
    /// [`Self::propose_publish`]; an ordinary publish, a conditional or
    /// idempotent one, an atomic commit and a head trim are refused with
    /// [`BrokerError::NotOnEngineStream`]. Readers at every consistency
    /// level stop at the broker's read bound for the shard, and the stream
    /// starts from that bound, not from the log's tail: entries past it may
    /// be cut by a later leader. Its commit hold survives
    /// [`Self::discard_uncommitted`].
    ///
    /// Refused if the stream is not registered as durable here, or if the
    /// shard is already open: its state would be over another log.
    pub async fn open_stream_on_engine_log(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        log: StreamLog,
    ) -> Result<StreamHandle> {
        let metadata = self
            .registered_stream(tenant_id, namespace, stream, shard)
            .await?;
        if !metadata.durable {
            return Err(BrokerError::StreamNotDurable {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                stream: stream.to_string(),
            });
        }
        let state = self.build_stream_state(
            tenant_id,
            namespace,
            stream,
            shard,
            Some(log),
            &metadata,
            true,
        );
        let state = self
            .install_stream_state(tenant_id, namespace, stream, shard, state, true)
            .await?;
        Ok(StreamHandle {
            state,
            namespace: Arc::from(namespace),
            stream: Arc::from(stream),
            shard,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn build_stream_state(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        durable: Option<StreamLog>,
        metadata: &StreamMetadata,
        engine_log: bool,
    ) -> Arc<StreamState> {
        let topic = TopicKey::new(tenant_id, namespace, stream, shard);
        let handle_id = self.next_stream_handle.fetch_add(1, Ordering::Relaxed);
        let mut state = StreamState::new(
            handle_id,
            self.topic_capacity,
            self.subscriber_queue_policy,
            self.subscriber_queue_bytes.clone(),
            &self.ring_bytes,
            durable,
            metadata.consistency,
        )
        .of_tenant(tenant_id)
        .of_incarnation(metadata.incarnation);
        if engine_log {
            state = state.on_engine_log();
        }
        self.bind_reads(&state, &topic);
        Arc::new(state)
    }

    /// Hydrate `state` and make it the shard's. With `only`, a shard that
    /// is already open is an error instead of the answer.
    pub(super) async fn install_stream_state(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        state: Arc<StreamState>,
        only: bool,
    ) -> std::result::Result<Arc<StreamState>, BrokerError> {
        let topic = TopicKey::new(tenant_id, namespace, stream, shard);
        self.hydrate_durable_stream(&state).await?;

        // Registry lock order: streams before topics.
        let streams = self.streams.read().await;
        let registered = streams.get(&StreamKeyRef::new(tenant_id, namespace, stream));
        // Deleted, or created again, while this was opening. The state would
        // stand for a stream that is gone.
        let Some(registered) =
            registered.filter(|metadata| metadata.incarnation == state.incarnation)
        else {
            return Err(BrokerError::Storage(format!(
                "stream {stream} was deleted while shard {shard} was opening"
            )));
        };
        // The level may have changed since `state` was built; `streams` is
        // held until the shard is where the next change will find it.
        state.set_consistency(registered.consistency);
        let mut topics = self.topics.write().await;
        // No retry loop: a caller that lost the race takes the winner's state
        // rather than building another, so there is nothing to go round for.
        if let Some(existing) = topics.get(&topic) {
            if only {
                return Err(BrokerError::Storage(format!(
                    "stream {stream} shard {shard} is already open over another log"
                )));
            }
            return Ok(Arc::clone(existing));
        }
        // `close_stream_shard` closed the log while this was hydrating, and
        // clears `topics` only after that, so it may already have passed.
        // Installing this would leave the shard unwritable until the next
        // close; the caller retries into a fresh open instead.
        if state.durable.as_ref().is_some_and(StreamLog::is_closed) {
            return Err(BrokerError::Storage(format!(
                "stream {stream} shard {shard} was closed while opening"
            )));
        }
        topics.insert(topic, Arc::clone(&state));
        Ok(state)
    }

    /// Let go of everything this broker holds open for a stream shard it no
    /// longer has any role in: its log and its in-memory state.
    ///
    /// Anything still holding a handle fails with a storage error from here
    /// on; the next request for the shard opens it afresh from disk. Readers
    /// still attached are ended, told the shard moved when there is a
    /// `handoff`. Every part is attempted, and the first failure is returned.
    pub async fn close_stream_shard(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        handoff: Option<crate::ShardHandoff>,
    ) -> Result<()> {
        // Logs before `topics`: an open racing this either installs its state
        // before the removal below, or sees its log closed and backs off.
        let mut closed = Ok(());
        if let Some(storage) = &self.durable_storage {
            closed = closed.and(
                storage
                    .close_stream(tenant_id, namespace, stream, shard)
                    .await,
            );
        }
        let removed = self
            .topics
            .write()
            .await
            .remove(&TopicKeyRef::new(tenant_id, namespace, stream, shard));
        if let Some(state) = removed {
            state.deactivate();
            state.end_subscribers(handoff.map(crate::handoff::Ending::Moved));
        }
        closed
    }

    /// [`Self::close_stream_shard`] for a cache shard: its log and the
    /// counters that ride its replica set.
    pub async fn close_cache_shard(
        &self,
        tenant_id: &str,
        namespace: &str,
        cache: &str,
        shard: u32,
    ) -> Result<()> {
        let mut closed = self
            .cache
            .close_shard(tenant_id, namespace, cache, shard)
            .await
            .map_err(BrokerError::from);
        if let Some(counters) = &self.counters {
            closed = closed.and(
                counters
                    .close_shard(tenant_id, namespace, cache, shard)
                    .await
                    .map_err(BrokerError::from),
            );
        }
        closed
    }

    /// Open the disk log for a stream, or `None` when it is not durable.
    pub(super) async fn open_durable_log(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        metadata: &StreamMetadata,
    ) -> Result<Option<StreamLog>> {
        if !metadata.durable {
            return Ok(None);
        }
        let Some(storage) = &self.durable_storage else {
            return Err(BrokerError::DurableStorageNotConfigured {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                stream: stream.to_string(),
            });
        };
        // One log per shard. Shard 0 keeps the directory a single-shard stream
        // has always had, so nothing needs migrating; every other shard gets its
        // own, which is what the replication driver has always opened.
        Ok(Some(
            storage
                .open_stream_off_runtime(tenant_id, namespace, stream, shard)
                .await?,
        ))
    }

    /// Refill a durable stream's replay ring from disk before it is published.
    ///
    /// A durable stream that recovered records keeps counting cursors from
    /// where the log left off, so a subscriber's pre-restart cursor still
    /// resolves to the same records.
    ///
    /// The ring must end at the tail. A single read is bounded by the storage
    /// layer's per-read record and byte caps, so asking for the ring's worth of
    /// history can come back short — and keeping that *earliest* prefix while
    /// still advancing `next_seq` to the real tail leaves a hole. A cursor
    /// pointing into the hole is then above the ring's oldest entry, so it is
    /// accepted rather than rejected, and replay answers with silence: the
    /// subscriber reads "you are caught up" while records are missing. Losing
    /// history loudly is fine; losing it quietly is not.
    ///
    /// So this pages forward to the tail and keeps the newest `log_capacity`
    /// records, dropping older ones as it goes. Memory stays bounded by the
    /// ring, and whatever the ring ends up holding is contiguous with
    /// `next_seq`. If the budget cannot cover even part of the window the ring
    /// is left empty, and every pre-restart cursor gets `CursorTooOld` — the
    /// honest answer.
    pub(super) async fn hydrate_durable_stream(&self, state: &Arc<StreamState>) -> Result<()> {
        let Some(log) = &state.durable else {
            return Ok(());
        };
        let capacity = self.log_capacity;
        // Entries past what the engine committed may be cut by a later
        // leader, so the stream must not count them, and the engine may not
        // be able to say yet. The ring starts empty and readers are served
        // from the log; `lead_from_tail` moves the sequence up once this
        // broker leads.
        if state.engine_log {
            let committed = visible_end(state, log).await?.unwrap_or(0);
            state.hydrate(Vec::new(), committed, capacity);
            return Ok(());
        }
        let tail = log.tail_offset().await?;
        // A `Quorum` ring holds only committed records, and a tail past the
        // commit offset may be a dead generation's that a new leader replaces.
        // A ring stopping at the commit offset would leave a hole before the
        // tail, so it starts empty and readers are served from disk.
        // `generation_start_run` stays unset here; the promotion's own
        // generation-start record sets it before this broker serves.
        if state.consistency() == ConsistencyLevel::Quorum && log.commit_offset() < tail {
            state.hydrate(Vec::new(), tail, capacity);
            return Ok(());
        }
        let mut cursor = tail
            .saturating_sub(capacity as u64)
            .max(log.readable_base());
        let mut window: VecDeque<felix_storage::log::LogRecord> = VecDeque::new();
        let mut bytes = 0usize;
        // Offsets directly before `cursor` that hold records that are not
        // data. They never go in the ring, so the window reaches the tail
        // when the read does, not when its last client record does.
        let mut run = 0u64;

        while cursor < tail {
            let page = log.read_log_from(cursor, HYDRATE_MAX_BYTES).await?;
            if page.next <= cursor {
                // The tail moved out from under the read. Stop with what is
                // in hand rather than spinning.
                break;
            }
            // Trim records are skipped by the read, so they show as offsets
            // between the records returned, or past the last one.
            let mut expected = cursor;
            cursor = page.next;
            for record in page.records {
                run += record.offset - expected;
                expected = record.offset + 1;
                if !record.mark.is_data() {
                    run += 1;
                    continue;
                }
                run = 0;
                bytes += record_bytes(&record);
                window.push_back(record);
                // Keep the *newest* end of the window under both bounds.
                while window.len() > capacity || (bytes > HYDRATE_MAX_BYTES && window.len() > 1) {
                    if let Some(dropped) = window.pop_front() {
                        bytes -= record_bytes(&dropped);
                    }
                }
            }
            run += cursor - expected;
        }

        // Only hand over a window that actually reaches the tail. Anything else
        // would reintroduce the hole this method exists to avoid.
        let reaches_tail = cursor == tail
            && window
                .back()
                .is_some_and(|last| last.offset + 1 + run == tail);
        let contiguous = if reaches_tail {
            window.into_iter().collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        state.hydrate(contiguous, tail, capacity);
        if run > 0 && cursor == tail {
            // The first publish at `tail` follows offsets that hold no event.
            state.set_generation_start_run(tail, run);
        }
        Ok(())
    }
}

/// Counts a caller waiting to lead a stream on its engine's log, or to stop
/// leading it, for as long as it lives. See `StreamState::leads_wanted`.
struct LeadWanted<'a>(&'a StreamState);

impl<'a> LeadWanted<'a> {
    fn new(state: &'a StreamState) -> Self {
        state.leads_wanted.fetch_add(1, Ordering::SeqCst);
        state.lead_wanted.notify_waiters();
        Self(state)
    }
}

impl Drop for LeadWanted<'_> {
    fn drop(&mut self) {
        self.0.leads_wanted.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A resolved stream shard, held by the publish path so it does not look the
/// stream up again.
#[derive(Clone, Debug)]
pub struct StreamHandle {
    pub(super) state: Arc<StreamState>,
    pub(super) namespace: Arc<str>,
    pub(super) stream: Arc<str>,
    pub(super) shard: u32,
}

impl StreamHandle {
    /// Hold releases just before their ring append, for tests outside `broker`.
    #[cfg(test)]
    pub(crate) fn stall_releases(&self, stalled: bool) {
        self.state.stall_release.set(stalled);
    }

    /// Whether a release is held by [`Self::stall_releases`].
    #[cfg(test)]
    pub(crate) fn release_stalled(&self) -> bool {
        self.state.stall_release.holds()
    }

    /// The stream's sequence, for tests outside `broker`.
    #[cfg(test)]
    pub(crate) fn tail_seq(&self) -> u64 {
        self.state.tail_seq()
    }

    /// What an acknowledgement of a publish through this handle means.
    pub fn consistency(&self) -> ConsistencyLevel {
        self.state.consistency()
    }

    /// Whether a publish through this handle waits on a device flush.
    ///
    /// The transport uses it to decide which publishes are worth splitting into
    /// a claim and a completion: only a durable stream has a flush to overlap.
    pub fn is_durable(&self) -> bool {
        self.state.durable.is_some()
    }

    pub fn id(&self) -> u64 {
        self.state.handle_id
    }

    /// The incarnation of the stream this handle is for. A stream created
    /// again under the name has handles of its own.
    pub fn incarnation(&self) -> u64 {
        self.state.incarnation
    }

    pub fn is_active(&self) -> bool {
        self.state.active.load(Ordering::Acquire)
    }

    /// The shard's disk log, for a durable stream.
    ///
    /// For readers that address records by offset. Everything
    /// [`StreamLog::read_from`] returns is at or below the log's tail, which is
    /// the same bound a resumed subscription replays to.
    pub fn log(&self) -> Option<&StreamLog> {
        self.state.durable.as_ref()
    }

    /// Notified after every durable publish to this shard commits.
    ///
    /// To wait for new records without missing one, create the
    /// `notified_owned()` future and `enable()` it *before* reading the tail.
    pub fn appended(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.state.appended)
    }

    /// How far readers of this shard may see; see [`crate::ReadBound`].
    pub fn read_bound(&self) -> crate::ReadBound {
        self.state.read_bound()
    }

    /// Bound this shard's readers at every consistency level, not only
    /// `Quorum`: for a shard whose engine acknowledges and delivers nothing
    /// before it is committed (Raft). Fanout, cursor replay and history
    /// reads then stop at the service's [`crate::ReadBounds`] answer.
    pub fn bound_every_level(&self) {
        self.state.held.bound_every_level();
    }

    /// Deliver the records this shard's engine committed since the last
    /// call, from its log, to the subscribers registered here. For a stream
    /// on its engine's log whose broker does not lead the shard; a no-op
    /// while it leads, and for any other stream. One pass runs at a time.
    pub async fn deliver_from_log(&self) -> Result<super::publish::LogDelivery> {
        let _pass = self.state.log_pass.lock().await;
        super::publish::deliver_from_log(self).await
    }

    /// End every subscriber registered here. Each drains what is queued and
    /// then sees its feed close, which tells its client to resubscribe.
    pub fn end_subscribers(&self) -> usize {
        self.state.end_subscribers(None)
    }

    /// Bring a stream that follows its engine's log up to what is committed,
    /// when nobody reads it yet, so a tail-only reader joins at the end and
    /// not at old records. That is a jump, not a read. On a task
    /// of its own: a pass cancelled half way would leave a batch in the ring
    /// that was never fanned out.
    pub(crate) async fn catch_up_unwatched(&self) {
        let state = &self.state;
        if !state.engine_log
            || state.leads_engine_log.load(Ordering::Acquire)
            || state.has_subscribers()
        {
            return;
        }
        let handle = self.clone();
        let pass = tokio::spawn(async move {
            // A pass already running is bringing it up anyway.
            let Ok(_pass) = handle.state.log_pass.try_lock() else {
                return;
            };
            let _ = super::publish::deliver_from_log(&handle).await;
        });
        let _ = pass.await;
    }

    /// Look at the committed mark again and release the held batches it now
    /// covers. For whoever moves the mark; cheap when nothing is held.
    pub fn release_committed(&self) {
        if self.state.held.kick() {
            super::publish::spawn_release(self);
        }
    }
}

impl Broker {
    /// Counted storage bytes (`max(log + snapshot, 1 MiB)`) for one open
    /// durable stream shard, if currently open on a Raft frame log.
    pub async fn stream_counted_storage_bytes(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> Option<u64> {
        let topics = self.topics.read().await;
        let state = topics.get(&TopicKeyRef::new(tenant_id, namespace, stream, shard))?;
        state.durable.as_ref()?.counted_storage_bytes()
    }

    /// Non-blocking version of [`Self::stream_counted_storage_bytes`].
    pub fn try_stream_counted_storage_bytes(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> Option<u64> {
        let topics = self.topics.try_read().ok()?;
        let state = topics.get(&TopicKeyRef::new(tenant_id, namespace, stream, shard))?;
        state.durable.as_ref()?.counted_storage_bytes()
    }
}

#[cfg(test)]
mod tests;
