//! Publishing through a [`Client`]: once, at least once, or
//! idempotently. See the parent module for why the first two differ.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use felix_wire::{AckMode, RecordHeaders};
use tokio::time::Instant;

use super::retry::{Pace, expired, finishing, too_late, until};
use super::{
    Attempt, Client, Doubts, Next, Retrying, ShardKey, lost_only_a_listener, next_step,
    wants_reconnect,
};
use crate::client::Connection;
use crate::publish::{AckOutcome, Blocks, IdempotentProducer, Width, split_records};

impl Client {
    /// Publish, reconnecting if the broker in use has gone.
    ///
    /// **A record that may have landed is not sent again.** A failure is
    /// returned to the caller with the connection already replaced, so the next
    /// publish goes to a live broker. See [`Self::publish_at_least_once`] for
    /// the other choice.
    ///
    /// A record a broker refused before applying is sent again: its retry
    /// class (`shard_unavailable`, `draining`, `not_leader`, `overloaded`,
    /// `not_found`) says nothing was written. A cached shard owner that
    /// refuses is forgotten and the record goes at once through the entry
    /// broker, which routes by the current assignment. A refusal from the
    /// entry broker, as while a shard is between leaders, is retried under
    /// the [`super::ReconnectPolicy`]'s attempts, backoff and deadline.
    ///
    /// A retried publish can land after one made later, so await a publish
    /// before the next when their order matters.
    ///
    /// Returns the record's log offset. `None` when the broker acknowledged
    /// before writing it, the stream has no log, the broker predates
    /// `FLAG_BINARY_PUBLISH_ACK_OFFSET`, or `ack` is `AckMode::None`.
    ///
    /// A broker acknowledges before writing only when it owns the shard of a
    /// `Leader` stream and either the stream is in memory or the broker runs
    /// with `FELIX_ACK_ON_COMMIT=0`; every other ack comes after the write. A publish forwarded through another broker is one of
    /// those, so the same stream can give an offset for one record and `None`
    /// for the next, depending on which broker answered. An offset is never
    /// reported before the write, and is as durable as the broker's fsync
    /// policy makes the write.
    pub async fn publish(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        payload: Vec<u8>,
        ack: AckMode,
    ) -> Result<Option<u64>> {
        // An unkeyed publish has nothing to hash, so it always resolves to
        // shard 0 -- no width lookup needed.
        let shard: ShardKey = (
            tenant_id.to_string(),
            namespace.to_string(),
            stream.to_string(),
            0,
        );
        self.publish_to_shard(
            shard,
            vec![payload],
            Routing::Unkeyed,
            ack,
            None,
            Instant::now(),
        )
        .await
    }

    /// Publish one payload with a key and headers.
    ///
    /// The key in `headers` belongs to the record and does not route: the
    /// record goes where [`Self::publish`] sends it, with the same retries.
    /// An empty `headers` publishes a plain record. Returns the record's log
    /// offset, when there is one; see [`Self::publish`].
    ///
    /// Fails with [`crate::RecordHeadersError`] and sends nothing when a
    /// header name is empty or starts with `felix.` (reserved for the
    /// broker), or the broker did not accept record headers; no retry would
    /// change that. Routing keys and idempotent producers do not carry
    /// headers.
    pub async fn publish_with_headers(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        headers: RecordHeaders,
        payload: Vec<u8>,
        ack: AckMode,
    ) -> Result<Option<u64>> {
        self.publish_batch_with_headers(tenant_id, namespace, stream, vec![(headers, payload)], ack)
            .await
    }

    /// Publish an unkeyed batch whose records carry keys and headers, one
    /// [`RecordHeaders`] per payload; an empty one leaves that record plain.
    ///
    /// The batch goes to shard 0's owner as one frame, as with
    /// [`Self::publish_batch`], and returns the first record's log offset
    /// when there is one. Errors are those of [`Self::publish_with_headers`].
    pub async fn publish_batch_with_headers(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        records: Vec<(RecordHeaders, Vec<u8>)>,
        ack: AckMode,
    ) -> Result<Option<u64>> {
        let (payloads, blocks) = split_records(records)?;
        let Some(blocks) = blocks else {
            return self
                .publish_batch(tenant_id, namespace, stream, payloads, ack)
                .await;
        };
        let shard: ShardKey = (
            tenant_id.to_string(),
            namespace.to_string(),
            stream.to_string(),
            0,
        );
        self.publish_to_shard(
            shard,
            payloads,
            Routing::Blocks(blocks),
            ack,
            None,
            Instant::now(),
        )
        .await
    }

    /// Publish with a routing key, which decides the shard.
    ///
    /// Without a key every record lands on shard 0, which makes a multi-shard
    /// stream behave like a single-shard one — the shards exist and only one
    /// is ever written to. The key is what spreads records, and records
    /// sharing a key share a shard and therefore stay ordered with respect to
    /// each other.
    ///
    /// Returns the record's log offset, when there is one; see [`Self::publish`].
    pub async fn publish_keyed(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        payload: Vec<u8>,
        key: bytes::Bytes,
        ack: AckMode,
    ) -> Result<Option<u64>> {
        self.publish_batch_keyed(tenant_id, namespace, stream, key, vec![payload], ack)
            .await
    }

    /// Publish to `shard` of the stream, rather than the shard a key would
    /// hash to, owner-direct. See [`Self::publish_batch_on_shard`].
    pub async fn publish_on_shard(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        payload: Vec<u8>,
        ack: AckMode,
    ) -> Result<Option<u64>> {
        self.publish_batch_on_shard(tenant_id, namespace, stream, shard, vec![payload], ack)
            .await
    }

    /// Publish a batch to `shard` of the stream, rather than the shard a key
    /// would hash to.
    ///
    /// The named shard picks the owner the way a key's shard does for
    /// [`Self::publish_keyed`], so the batch goes straight to the broker that
    /// owns it, with the same retries. A shard the stream does not have is
    /// refused with `invalid_request`.
    /// See [`crate::Publisher::publish_batch_on_shard`].
    pub async fn publish_batch_on_shard(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        payloads: Vec<Vec<u8>>,
        ack: AckMode,
    ) -> Result<Option<u64>> {
        if payloads.is_empty() {
            return Ok(None);
        }
        let shard: ShardKey = (
            tenant_id.to_string(),
            namespace.to_string(),
            stream.to_string(),
            shard,
        );
        self.publish_to_shard(shard, payloads, Routing::Named, ack, None, Instant::now())
            .await
    }

    /// Publish, reconnecting *and sending the record again* if the broker in
    /// use has gone.
    ///
    /// **This can produce duplicates.** A publish that failed after the broker
    /// had written the record will leave it in the stream twice, and nothing in
    /// the broker can tell the two apart — only the application holds an
    /// identity that would make deduplication possible. Use it for streams
    /// whose consumers tolerate that, which is what `AtLeastOnce` means.
    ///
    /// Returns the log offset of the attempt that was acknowledged, when there
    /// is one; see [`Self::publish`]. When every attempt fails and any of them
    /// may have been written, the error is one [`crate::outcome_unknown`]
    /// accepts, whatever the last attempt failed with.
    pub async fn publish_at_least_once(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        payload: Vec<u8>,
        ack: AckMode,
    ) -> Result<Option<u64>> {
        let mut pace = Pace::new(&self.policy);
        let mut doubts = Doubts::default();
        let mut retrying = Retrying::default();
        let mut client = self.client().await;

        let last = 'attempts: loop {
            let sent = publish_once(&client, tenant_id, namespace, stream, payload.clone(), ack);
            let mut last = match until(pace.deadline(), sent).await {
                Some(Ok(acked)) => return Ok(acked.offset),
                Some(Err(err)) => doubts.failed(err),
                None => doubts.failed(unanswered()),
            };
            let attempt = Attempt {
                resend_ambiguous: true,
                ..Attempt::default()
            };
            let at_least = match retrying.next(&last, attempt) {
                Next::Fail => return Err(doubts.settle(last).context("not retried")),
                // Never produced: this path does not use the owner cache.
                Next::Reroute => Duration::ZERO,
                Next::Backoff { at_least } => at_least,
            };
            loop {
                if !pace.wait(&last, at_least).await {
                    break 'attempts last;
                }
                if lost_only_a_listener(&client, &last).await {
                    break;
                }
                match self.reconnect_by(&client, pace.deadline()).await {
                    Some(Ok(())) => break,
                    Some(Err(err)) => last = doubts.failed(err.context("no broker answered")),
                    // The deadline is spent, so `last` is the answer.
                    None => break 'attempts last,
                }
            }
            client = self.client().await;
        };

        Err(doubts.settle(last).context(format!(
            "gave up after {} attempt(s) over {:?} across {} endpoints",
            pace.made(),
            pace.elapsed(),
            self.endpoints.read().await.len()
        )))
    }

    /// A producer whose publishes land once, however many times they are
    /// sent, re-sent across reconnects like [`Self::publish_at_least_once`]
    /// and without the duplicate. See [`crate::IdempotentProducer`].
    ///
    /// The producer keeps a handle on this client, so it can be stored or
    /// moved into a task of its own.
    pub async fn idempotent_producer(self: &Arc<Self>) -> Result<IdempotentProducer> {
        let producer_id = self.client().await.producer_init().await?;
        Ok(IdempotentProducer::for_cluster(
            Arc::clone(self),
            producer_id,
        ))
    }

    /// Wait until every publish already handed to this client has been
    /// written and, if it asked for one, acknowledged, then close the publish
    /// streams.
    ///
    /// Call it before exiting after `AckMode::None` publishes, which return
    /// once queued: without it, records still queued are lost with the
    /// process. It covers every broker this client holds a connection to, and
    /// on each both the pooled streams and the per-shard streams, so
    /// publishes that went straight to a shard's owner are flushed as well as
    /// those sent through the entry broker.
    ///
    /// This ends publishing through this client, as [`Publisher::finish`]
    /// does for one broker: later publishes fail. Every broker is finished
    /// even when one fails, and the first failure is returned.
    ///
    /// [`Publisher::finish`]: crate::Publisher::finish
    pub async fn finish(&self) -> Result<()> {
        let mut first: Option<anyhow::Error> = None;
        // All at once, so brokers that stall cost one `finish_timeout` between
        // them rather than one each.
        let mut finishing = tokio::task::JoinSet::new();
        for client in self.nodes.clients().await {
            finishing.spawn(async move {
                // The shard publisher finishes the pooled streams and the shard
                // streams this client's publishes go on.
                let finished = client.publisher_handle().finish().await;
                finished.map_err(|err| {
                    err.context(format!("finish publishing to {}", client.dialled()))
                })
            });
        }
        while let Some(joined) = finishing.join_next().await {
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
        first.map_or(Ok(()), Err)
    }

    /// One publish to one shard, sent again under the client's
    /// [`super::ReconnectPolicy`] while a broker refuses it without applying
    /// anything.
    ///
    /// A shard between leaders (a Raft hand-over, an election, a move)
    /// refuses before it proposes, and says so with its retry class. Sending
    /// that batch again cannot write it twice. Anything that may have landed
    /// is returned as it came.
    ///
    /// The policy's deadline counts from `started`, so a call that sends
    /// several batches, or one batch by several routes, has one deadline. A
    /// batch with no answer by then has an unknown outcome.
    pub(super) async fn publish_to_shard(
        &self,
        shard: ShardKey,
        payload: Vec<Vec<u8>>,
        routing: Routing,
        ack: AckMode,
        width: Option<Arc<Width>>,
        started: Instant,
    ) -> Result<Option<u64>> {
        let mut pace = Pace::since(&self.policy, started);
        let mut retrying = Retrying::default();
        loop {
            let err = match self
                .publish_to_shard_once(&shard, &payload, &routing, ack, &width, pace.deadline())
                .await
            {
                Ok(offset) => return Ok(offset),
                Err(err) => err,
            };
            let Some(at_least) = refused_unapplied(&err, &mut retrying) else {
                return Err(err);
            };
            if !pace.wait(&err, at_least).await {
                return Err(pace.gave_up(err, at_least));
            }
            self.publish_resends
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::debug!(
                error = %format!("{err:#}"),
                "the broker applied nothing; publishing again",
            );
        }
    }

    /// One attempt: through the shard's cached owner when there is one, else
    /// through the entry broker, which forwards.
    async fn publish_to_shard_once(
        &self,
        shard: &ShardKey,
        payload: &[Vec<u8>],
        routing: &Routing,
        ack: AckMode,
        width: &Option<Arc<Width>>,
        deadline: Option<Instant>,
    ) -> Result<Option<u64>> {
        // The first publish to a stream asks the cluster who owns its shards
        // (and the ones racing it wait), so a batch with no ack to learn from
        // still reaches its owner. See `discovery`.
        let stream_key: super::StreamKey = (shard.0.clone(), shard.1.clone(), shard.2.clone());
        let state = self.discovery.state(&stream_key).await;
        match deadline {
            None => self.discovery.ensure(&stream_key, &state).await,
            Some(at) => {
                let discovery = self.discovery.clone();
                let (stream_key, state) = (stream_key.clone(), Arc::clone(&state));
                finishing(at, async move {
                    discovery.ensure(&stream_key, &state).await;
                })
                .await
                .ok_or_else(|| too_late("finding the shard's owner"))?;
            }
        }
        let routed = match self.discovery.route(shard, &state).await {
            None => None,
            Some(owner) => {
                let connected = match deadline {
                    None => self.discovery.connect_owner(shard, &owner).await,
                    Some(at) => {
                        let discovery = self.discovery.clone();
                        let (shard, owner) = (shard.clone(), Arc::clone(&owner));
                        finishing(
                            at,
                            async move { discovery.connect_owner(&shard, &owner).await },
                        )
                        .await
                        .ok_or_else(|| too_late("connecting to the shard's owner"))?
                    }
                };
                connected.map(|client| (client, owner.node_id.clone(), owner.width))
            }
        };
        // An owner learned under another width, or under none, owns a shard of
        // the stream as it was or as nobody checked: dropped, and the batch
        // goes through the entry broker.
        let routed = match (routed, width) {
            (Some((_, _, learned)), Some(width))
                if learned != Some((width.shards, width.routing)) =>
            {
                self.owners.write().await.remove(shard);
                self.discovery.mark_stale(&stream_key);
                None
            }
            (routed, _) => routed.map(|(client, node_id, _)| (client, node_id)),
        };
        // An unkeyed publish learns shard 0's owner under the stream's width too
        // when it is known, so keyed and unkeyed publishes share one entry.
        let learned = match width {
            Some(width) => Some((width.shards, width.routing)),
            None => {
                let (_, w) = self
                    .width_by(deadline, &shard.0, &shard.1, &shard.2, &Bytes::new())
                    .await
                    .ok_or_else(|| too_late("asking for the stream's width"))?;
                w.learned.then_some((w.shards, w.routing))
            }
        };
        if expired(deadline) {
            return Err(too_late("finding where to send the batch"));
        }
        if let Some((owner, node_id)) = routed {
            let sent = publish_once_to(&owner, shard, payload, routing.clone(), ack, width.clone());
            let err = match until(deadline, sent).await {
                Some(Ok(acked)) => {
                    if let Some(owner) = acked.forwarded_to {
                        let remember = self.remember_owner(shard.clone(), owner, learned);
                        until(deadline, remember).await;
                    }
                    return Ok(acked.offset);
                }
                Some(Err(err)) => err,
                None => unanswered(),
            };
            let attempt = Attempt {
                routed: true,
                ..Attempt::default()
            };
            let reroute = next_step(&err, attempt) == Next::Reroute;
            let err = self.forget_owner(shard, node_id, err).await;
            if !reroute || expired(deadline) {
                return Err(err);
            }
            tracing::debug!(
                error = %format!("{err:#}"),
                "the cached owner applied nothing; sending through the entry broker",
            );
        }

        let client = self.client().await;
        let sent = publish_once_to(&client, shard, payload, routing.clone(), ack, width.clone());
        // The broker may only be slow, and it is still settling this batch. If
        // it is gone, the next publish through this client fails and says so.
        let Some(sent) = until(deadline, sent).await else {
            return Err(unanswered());
        };
        match sent {
            Ok(acked) => {
                if let Some(owner) = acked.forwarded_to {
                    let remember = self.remember_owner(shard.clone(), owner, learned);
                    until(deadline, remember).await;
                }
                Ok(acked.offset)
            }
            // The refusal ended the publish stream, and a client's fixed pool
            // does not open another. The broker is fine, so the error stays as
            // it is.
            Err(err) if ended_publish_stream(&err) => {
                let _ = self.reconnect_by(&client, deadline).await;
                Err(err)
            }
            Err(err) if !wants_reconnect(&err) => Err(err),
            // Replacing the client would leave the other shards' publishes in
            // flight on the old one, to be overtaken by later ones.
            Err(err) if lost_only_a_listener(&client, &err).await => Err(err),
            Err(err) => {
                // Reconnect before returning, so the caller's next publish does
                // not repeat this failure against the same dead broker.
                match self.reconnect_by(&client, deadline).await {
                    Some(Ok(())) => {
                        Err(err.context("publish failed; reconnected to another broker"))
                    }
                    Some(Err(reconnect_err)) => Err(err.context(format!(
                        "publish failed and no other broker answered: {reconnect_err:#}"
                    ))),
                    None => Err(err.context(
                        "publish failed; still reconnecting when the reconnect deadline passed",
                    )),
                }
            }
        }
    }
}

/// The error for a publish the deadline cut off. It was handed to a stream, so
/// the broker may have it.
fn unanswered() -> anyhow::Error {
    crate::answer::lost("the reconnect deadline passed before the broker answered")
}

/// Whether the broker refused a frame for its size, which closes the stream
/// the frame came on.
fn ended_publish_stream(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<crate::BrokerError>()
        .is_some_and(|refusal| refusal.reason() == Some(felix_wire::limit_reason::FRAME_TOO_LARGE))
}

/// How long to wait before sending a refused publish again, or `None` when
/// it must not be sent again.
///
/// Only a coded refusal counts: its retry class is the broker saying it
/// applied nothing. An error without one may follow a write. `stale_width`
/// is left to the caller, which has to route the batch again first.
fn refused_unapplied(err: &anyhow::Error, retrying: &mut Retrying) -> Option<Duration> {
    let broker = err.downcast_ref::<crate::BrokerError>()?;
    if broker.code == felix_wire::ErrorCode::StaleWidth {
        return None;
    }
    match retrying.next(err, Attempt::default()) {
        Next::Fail => None,
        Next::Reroute => Some(Duration::ZERO),
        Next::Backoff { at_least } => Some(at_least),
    }
}

async fn publish_once(
    client: &Connection,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    payload: Vec<u8>,
    ack: AckMode,
) -> AckOutcome {
    let publisher = client.publisher_handle();
    publisher
        .publish_reporting_owner(tenant_id, namespace, stream, payload, ack)
        .await
}

/// One publish to `shard`, on that shard's own stream when the client has
/// room for one.
async fn publish_once_to(
    client: &Connection,
    shard: &ShardKey,
    payload: &[Vec<u8>],
    routing: Routing,
    ack: AckMode,
    width: Option<Arc<Width>>,
) -> AckOutcome {
    let (tenant_id, namespace, stream, shard) = (&shard.0, &shard.1, &shard.2, shard.3);
    let publisher = client.publisher_handle();
    match routing {
        Routing::Named => {
            publisher
                .publish_on_shard_reporting_owner(tenant_id, namespace, stream, shard, payload, ack)
                .await
        }
        Routing::Keyed(key) => {
            publisher
                .publish_keyed_batch_reporting_owner(
                    tenant_id, namespace, stream, key, shard, width, payload, ack,
                )
                .await
        }
        Routing::Blocks(blocks) => {
            publisher
                .publish_blocks_reporting_owner(tenant_id, namespace, stream, payload, blocks, ack)
                .await
        }
        // Unkeyed is shard 0, which is what the publisher assumes.
        Routing::Unkeyed => {
            publisher
                .publish_batch_reporting_owner(tenant_id, namespace, stream, payload, ack)
                .await
        }
    }
}

/// How a batch to one shard says which shard it is for.
#[derive(Clone)]
pub(super) enum Routing {
    /// No key: shard 0.
    Unkeyed,
    /// A key, which the broker hashes to the shard.
    Keyed(bytes::Bytes),
    /// The shard itself, sent as `shard`.
    Named,
    /// No key, so shard 0, and each record's encoded key-and-headers block.
    Blocks(Blocks),
}
