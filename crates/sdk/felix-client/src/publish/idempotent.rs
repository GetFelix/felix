//! A producer whose publishes land once, however many times they are sent.
//!
//! The broker hands out a producer id; the producer numbers its batches on
//! each shard from zero and sends the number with the batch. An unkeyed
//! batch goes to shard 0; a keyed one to the shard its key routes to. The shard's
//! leader appends the number it expects and answers a re-send of one it
//! already holds, so a batch the producer never got an answer for can be
//! sent again without a second copy landing. On a durable stream the numbers
//! are stored in the shard's log, so that holds across a failover or a move
//! too: the producer keeps re-sending through the leader change and the new
//! leader answers from the records it holds. That is the whole
//! contract, and it is what `retry.ambiguous_outcomes_are_not_silently_retried`
//! could not offer: with a sequence the ambiguous outcome is not ambiguous
//! any more.
//!
//! The sequence advances only on an acknowledgement. A publish that fails
//! for any reason but a typed refusal leaves it where it was and holds on to
//! the batch, because the batch may have landed under that number. The next
//! call on the stream must be that same batch, re-sent; a different one is
//! refused rather than sent. A leader that advertises
//! `FEATURE_SEQUENCE_REUSED` would refuse it too (`sequence_reused`), but an
//! older one answers it from memory and reports success without appending
//! it, so the check stays here. A single batch refused for want of storage
//! (a tenant's quota, or a broker low on disk) is known not to have landed
//! when no attempt before it is in doubt, so it leaves its sequence to
//! whatever batch comes next. A typed refusal ends the
//! producer on that stream, because a gap or a forgotten producer is not
//! something a re-send can mend. A forgotten producer is not started
//! again under a new id here: whether its last batch landed is exactly what
//! the shard can no longer say, so the caller has to decide.
//!
//! The cursors belong to one task the producer spawns, and a call is a
//! request to it. That is what makes a dropped call harmless: the task still
//! learns what happened to the batch, so a cursor never points at a sequence
//! whose fate was lost with a future.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result};
use bytes::Bytes;
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;

use super::routing::{StreamKey as RoutingStreamKey, StreamKeyRef as RoutingStreamKeyRef};
use super::{StreamWidths, Width};
use crate::answer::{self, Answer, Reply};
use crate::client::Connection;
use crate::cluster::{
    Attempt, Client, ClientFinished, Doubt, Doubts, Next, Pace, Retrying, last_attempt,
    lost_only_a_listener,
};
use crate::{PublishRefusalReason, PublishRefused};

/// Publishes that can wait for the driver before a caller waits to submit.
const QUEUED: usize = 32;

/// A producer whose batches are appended once, however many times they are
/// sent. See the module documentation.
///
/// One sequence per shard, so a producer may publish to several streams and,
/// with keys, to several shards of one; calls are serialised, since each
/// sequence has to be. A batch
/// of any size takes one sequence. [`Self::publish_batches`] keeps several
/// batches of one call in flight at once.
///
/// The producer owns its client and sends from a task of its own, in the
/// order calls were made. A call hands its batches to that task and waits
/// for the answer, so dropping the call's future does not stop the publish:
/// the batches still go out under their sequences and the producer stays
/// usable. Dropping the producer lets the publishes already handed to it
/// finish; [`Self::close`] waits for them.
pub struct IdempotentProducer {
    producer_id: u64,
    numbered_by: NumberedBy,
    requests: mpsc::Sender<Request>,
    driver: JoinHandle<Result<()>>,
}

impl IdempotentProducer {
    pub(crate) fn for_client(client: Arc<Connection>, producer_id: u64) -> Self {
        Self::start(Source::Single(client), producer_id)
    }

    pub(crate) fn for_cluster(cluster: Arc<Client>, producer_id: u64) -> Self {
        Self::start(Source::Cluster(cluster), producer_id)
    }

    fn start(source: Source, producer_id: u64) -> Self {
        let (requests, queued) = mpsc::channel(QUEUED);
        let numbered_by: NumberedBy = Arc::new(std::sync::Mutex::new(
            hashbrown::HashMap::with_hasher(ahash::RandomState::new()),
        ));
        let driver = Driver {
            source,
            producer_id,
            leaders: Mutex::new(HashMap::new()),
            widths: None,
            numbered_by: Arc::clone(&numbered_by),
        };
        Self {
            producer_id,
            numbered_by,
            requests,
            driver: tokio::spawn(driver.run(queued)),
        }
    }

    /// The id the broker assigned this producer, which its batches go out
    /// under unless a stream has been given one of its own; see
    /// [`Self::producer_id_for`].
    pub fn producer_id(&self) -> u64 {
        self.producer_id
    }

    /// Give up on the stream's batches in doubt, and number the stream from
    /// 0 under a fresh producer id.
    ///
    /// For a stream that cannot settle them: one deleted and created again
    /// at another width while a batch was in doubt is refused every re-send
    /// under the width it was numbered by. **A batch given up may land
    /// twice**: it may have been appended before, and sent again it is a new
    /// record under the fresh id. Every cursor on the stream starts again,
    /// not only the ones in doubt, since the fresh id has no sequences.
    pub async fn abandon_in_doubt(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
    ) -> Result<()> {
        self.hand_off_abandon(tenant_id, namespace, stream)
            .await?
            .done()
            .await
    }

    /// The id this producer's batches to `stream` go out under. The first
    /// id, unless the stream was created again at another width: it is then
    /// numbered afresh under an id of its own, so its new sequences never
    /// meet ones a leader still holds.
    pub fn producer_id_for(&self, tenant_id: &str, namespace: &str, stream: &str) -> u64 {
        self.numbered_by
            .lock()
            .expect("numbered by")
            .get(&RoutingStreamKeyRef::new(tenant_id, namespace, stream))
            .map_or(self.producer_id, |(_, producer_id)| *producer_id)
    }

    /// Publish one payload, once, returning its log offset when the leader
    /// reported one. See [`Self::publish_batch`].
    pub async fn publish(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        payload: Vec<u8>,
    ) -> Result<Option<u64>> {
        self.publish_batch(tenant_id, namespace, stream, vec![payload])
            .await
    }

    /// Publish a batch, once. The batch takes one sequence whatever its size.
    ///
    /// Returns once the leader has acknowledged it, which under `Quorum`
    /// means a majority holds it. On any error but a typed refusal the
    /// sequence is not advanced and the batch is in doubt: calling again with
    /// the same payloads re-sends it and cannot duplicate it, and calling with
    /// different payloads fails without sending anything, because the leader
    /// may already hold the first batch under that sequence and would
    /// acknowledge the second without appending it. Re-send until it succeeds,
    /// or replace the producer. A batch refused because the tenant's storage
    /// quota or the broker's disk is used up is not in doubt when that was the
    /// only answer it ever got: the next call may send anything.
    /// A [`PublishRefused`] ends this producer on the
    /// stream: every later call fails with the same reason, because the
    /// broker no longer knows where this producer is. When an earlier attempt
    /// may have appended the batch, [`crate::outcome_unknown`] is true of the
    /// refusal too.
    ///
    /// Returns the log offset of the batch's first record, from the ack that
    /// settled it; a re-send the leader already held reports where the batch
    /// landed the first time. `None` when the leader reported no offset
    /// (it predates `FLAG_BINARY_PUBLISH_ACK_OFFSET`, or the stream has no
    /// log), or when an earlier call had already settled this batch and
    /// nothing was sent.
    ///
    /// **Dropping this future does not cancel the publish.** Once handed to
    /// the producer the batch is sent and answered whether or not anyone is
    /// waiting, so racing this against a timeout is safe, but the batch may
    /// still land after the timeout fires: do not publish it again. If it
    /// ends in doubt with nobody waiting, the producer re-sends it under the
    /// same sequence before the next batch on that shard, and that next call
    /// fails without sending if the re-send fails too. The future is only
    /// dropped before the hand-off while the producer's queue is full, and
    /// then nothing was sent.
    pub async fn publish_batch(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        payloads: Vec<Vec<u8>>,
    ) -> Result<Option<u64>> {
        let offsets = self
            .submit(tenant_id, namespace, stream, None, vec![payloads])
            .await?;
        Ok(offsets.first().copied().flatten())
    }

    /// [`Self::publish`] with a routing key, which decides the shard as it
    /// does for [`Publisher::publish_keyed`](crate::Publisher::publish_keyed).
    pub async fn publish_keyed(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        key: Bytes,
        payload: Vec<u8>,
    ) -> Result<Option<u64>> {
        self.publish_batch_keyed(tenant_id, namespace, stream, key, vec![payload])
            .await
    }

    /// [`Self::publish_batch`] with a routing key, which decides the shard.
    ///
    /// The leader numbers batches per shard, so this producer keeps a
    /// sequence per shard: keys that share a shard share its sequence, and
    /// the rules of [`Self::publish_batch`] apply to that shard. A batch in
    /// doubt is re-sent only with the same key as well as the same payloads.
    ///
    /// The shard is worked out here from the stream's width and mapping,
    /// asked of the broker once, so this needs one that advertises
    /// `FEATURE_STREAM_SHARDS` and fails without sending anything otherwise.
    /// If the stream's width changed after it was asked, a batch can reach a
    /// shard whose sequence it does not continue; the leader refuses that as
    /// a gap, which ends the producer on that shard rather than misplacing a
    /// record.
    pub async fn publish_batch_keyed(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        key: Bytes,
        payloads: Vec<Vec<u8>>,
    ) -> Result<Option<u64>> {
        let offsets = self
            .submit(tenant_id, namespace, stream, Some(key), vec![payloads])
            .await?;
        Ok(offsets.first().copied().flatten())
    }

    /// Publish several batches, once each, under consecutive sequences.
    ///
    /// Against a broker that pipelines publishes (`FEATURE_PUBLISH_PIPELINE`)
    /// the batches go out without waiting for each other's answers, up to the
    /// publish window and never more than 64 at once; against any other
    /// broker they go one at a time. Either way the result is the same as
    /// calling [`Self::publish_batch`] for each in turn: every batch is
    /// appended once, in order, or the call fails.
    ///
    /// On failure the batches that were acknowledged stay acknowledged, and
    /// the rest are in doubt together. Making the same call again re-sends
    /// only those; a call may also start with the batches in doubt, in the
    /// same order, and carry more after them. A call that starts with
    /// anything else is refused without sending. The other
    /// rules of [`Self::publish_batch`] apply unchanged, including that
    /// dropping the call's future does not cancel it.
    pub async fn publish_batches(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        batches: Vec<Vec<Vec<u8>>>,
    ) -> Result<()> {
        self.submit(tenant_id, namespace, stream, None, batches)
            .await
            .map(|_| ())
    }

    /// Wait for every publish already handed to this producer to be
    /// answered, settle any cancelled batch left in doubt, then stop it.
    ///
    /// Returns an error if a cancelled batch could not be settled and stays in
    /// doubt.
    pub async fn close(self) -> Result<()> {
        drop(self.requests);
        self.driver
            .await
            .context("the producer's task failed before it finished")?
    }

    /// [`Self::close`], giving up after `timeout`. The producer's task is then
    /// stopped where it is: nothing more is sent or re-sent, and a batch it
    /// had already sent may or may not land.
    pub async fn close_within(self, timeout: std::time::Duration) -> Result<()> {
        drop(self.requests);
        let mut driver = self.driver;
        match tokio::time::timeout(timeout, &mut driver).await {
            Ok(joined) => joined.context("the producer's task failed before it finished")?,
            Err(_) => {
                driver.abort();
                anyhow::bail!("the producer had not finished after {timeout:?}, so it was stopped")
            }
        }
    }

    /// Hand a call to the driver and wait for its answer: the offsets of the
    /// batches it sent, in order.
    async fn submit(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        routing_key: Option<Bytes>,
        batches: Vec<Vec<Vec<u8>>>,
    ) -> Result<Vec<Option<u64>>> {
        self.hand_off(tenant_id, namespace, stream, routing_key, batches, false)
            .await?
            .answer()
            .await
    }

    /// [`Self::publish_batch`] up to the hand-off: returns once the batch is
    /// queued for the producer's task, without waiting for the leader.
    ///
    /// For a caller that must keep calls in order but not wait for each
    /// answer: calls handed off one after another are sent in that order,
    /// which concurrent `publish_batch` futures do not promise. The answer
    /// is [`Handed::offset`]. As with `publish_batch`, the batch is sent
    /// whether or not the answer is awaited.
    pub async fn hand_off_batch(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        key: Option<Bytes>,
        payloads: Vec<Vec<u8>>,
    ) -> Result<Handed> {
        self.hand_off(tenant_id, namespace, stream, key, vec![payloads], false)
            .await
    }

    /// [`Self::publish_batches`] up to the hand-off; see
    /// [`Self::hand_off_batch`]. The answer is [`Handed::done`].
    pub async fn hand_off_batches(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        batches: Vec<Vec<Vec<u8>>>,
    ) -> Result<Handed> {
        self.hand_off(tenant_id, namespace, stream, None, batches, false)
            .await
    }

    /// [`Self::abandon_in_doubt`] up to the hand-off; see
    /// [`Self::hand_off_batch`]. The answer is [`Handed::done`].
    pub async fn hand_off_abandon(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
    ) -> Result<Handed> {
        self.hand_off(tenant_id, namespace, stream, None, Vec::new(), true)
            .await
    }

    async fn hand_off(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        routing_key: Option<Bytes>,
        batches: Vec<Vec<Vec<u8>>>,
        abandon: bool,
    ) -> Result<Handed> {
        let (answer, answered) = answer::for_write(
            "this producer's task stopped before the batch was answered; \
             call producer_init for a fresh producer",
        );
        let unheard = Unheard::default();
        let request = Request {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
            routing_key,
            batches,
            abandon,
            answer,
            unheard: Arc::clone(&unheard.flag),
        };
        self.requests
            .send(request)
            .await
            .map_err(|_| anyhow::anyhow!("this producer's task has stopped; nothing was sent"))?;
        Ok(Handed { answered, unheard })
    }
}

/// A call the producer's task has been handed, not yet answered. Dropping it
/// does not stop the call. A batch left in doubt whose answer was never read,
/// here or in a wait that was dropped, is settled by the producer itself
/// before the shard's next batch.
pub struct Handed {
    answered: Answer<Vec<Option<u64>>>,
    unheard: Unheard,
}

/// Raises its flag when dropped, unless the answer was read. The answer's
/// channel cannot say this: a send into it succeeds although the wait on the
/// other side is dropped before it looks.
#[derive(Default)]
struct Unheard {
    flag: Arc<AtomicBool>,
    heard: bool,
}

impl Drop for Unheard {
    fn drop(&mut self) {
        if !self.heard {
            self.flag.store(true, Ordering::Release);
        }
    }
}

impl Handed {
    /// The log offset of a single batch's first record, as
    /// [`IdempotentProducer::publish_batch`] returns it.
    pub async fn offset(self) -> Result<Option<u64>> {
        Ok(self.answer().await?.first().copied().flatten())
    }

    /// Whether the call succeeded.
    pub async fn done(self) -> Result<()> {
        self.answer().await.map(|_| ())
    }

    async fn answer(mut self) -> Result<Vec<Option<u64>>> {
        let outcome = (&mut self.answered).await;
        self.unheard.heard = true;
        outcome
    }
}

/// One call, as handed to the driver.
struct Request {
    tenant_id: String,
    namespace: String,
    stream: String,
    routing_key: Option<Bytes>,
    batches: Vec<Vec<Vec<u8>>>,
    /// Give up on the stream's batches in doubt instead of sending any.
    abandon: bool,
    answer: Reply<Vec<Option<u64>>>,
    /// Raised if the caller goes away without reading the answer.
    unheard: Arc<AtomicBool>,
}

/// The task that sends a producer's batches and owns its sequences.
///
/// Only it moves a cursor, and it finishes every call it takes whether or not
/// the caller still waits, so a cursor never points at a batch whose outcome
/// was lost with a dropped future.
struct Driver {
    source: Source,
    producer_id: u64,
    /// The broker a refusal named as the leader of a shard, kept so the next
    /// batch goes straight there rather than being refused again.
    leaders: Mutex<HashMap<ShardKey, Arc<Connection>>>,
    /// Each keyed stream's width and mapping. Asked again on the client's
    /// cadence against a broker that checks declared widths, and dropped on
    /// `stale_width` or `not_found`. Set when the driver starts.
    widths: Option<Arc<StreamWidths>>,
    /// Per stream: the width its keyed cursors number by, and the producer
    /// id its batches go out under. A different width resets the stream's
    /// cursors under a fresh id: its shards are not the shards they counted,
    /// and a leader may still hold this id's sequences for them (a width
    /// that flapped back, or a log that outlived the stream).
    numbered_by: NumberedBy,
}

/// Per stream, the width its keyed cursors number by and the producer id its
/// batches go out under. Shared with the producer, which reports the id.
type NumberedBy = Arc<
    std::sync::Mutex<
        hashbrown::HashMap<RoutingStreamKey, (Option<Arc<Width>>, u64), ahash::RandomState>,
    >,
>;

impl Driver {
    /// Serve calls in the order they were made until the producer is dropped
    /// and its queue is empty, then settle any cancelled batches left in doubt.
    async fn run(mut self, mut requests: mpsc::Receiver<Request>) -> Result<()> {
        self.widths = Some(self.stream_widths().await);
        // Per shard, because that is what the leader numbers. An unkeyed
        // batch is shard 0's.
        let mut cursors: HashMap<ShardKey, Cursor> = HashMap::new();
        while let Some(request) = requests.recv().await {
            let Request {
                tenant_id,
                namespace,
                stream,
                routing_key,
                batches,
                abandon,
                answer,
                unheard,
            } = request;
            if abandon {
                let result = self
                    .abandon(&mut cursors, &tenant_id, &namespace, &stream)
                    .await
                    .map(|()| Vec::new());
                let _ = answer.send(result);
                continue;
            }
            let (shard, width) = match self
                .shard_for(&tenant_id, &namespace, &stream, routing_key.as_deref())
                .await
            {
                Ok(shard) => shard,
                Err(err) => {
                    let _ = answer.send(Err(err));
                    continue;
                }
            };
            // The width the stream is numbered by, which is not the one just
            // learned while a batch on the stream is in doubt.
            let shard = match (width, routing_key.as_deref()) {
                (Some(width), Some(routing_key)) => {
                    match self
                        .number_by(&mut cursors, &tenant_id, &namespace, &stream, width)
                        .await
                    {
                        Ok(numbered) => felix_wire::routing::shard_for_routing(
                            numbered.routing,
                            numbered.shards,
                            Some(routing_key),
                        ),
                        Err(err) => {
                            let _ = answer.send(Err(err));
                            continue;
                        }
                    }
                }
                _ => shard,
            };
            let key = (tenant_id, namespace, stream, shard);
            let result = self
                .publish_on_shard(&mut cursors, &key, routing_key, batches, &unheard)
                .await;
            let result = result.map_err(|err| {
                if super::routing::width_went_stale(last_attempt(&err))
                    && in_doubt_on(&cursors, &key)
                {
                    err.context(
                        "the stream's width changed while a batch on it was in doubt, so it \
                         was not re-sent: under the new width it could not be told apart from \
                         a new record. To go on, call abandon_in_doubt for this stream or use \
                         a new producer; either way the batch may land twice if it is sent \
                         again. Or re-send it once the width is back to the one it was \
                         numbered by",
                    )
                } else {
                    err
                }
            });
            let _ = answer.send(result);
        }

        // Any batch left in doubt with nobody waiting has no caller left to
        // re-send it. Settle each shard's unheard run before stopping so
        // `close()` never returns `Ok` while a cancelled batch stays in doubt.
        let mut first_err: Option<anyhow::Error> = None;
        let keys: Vec<ShardKey> = cursors.keys().cloned().collect();
        for key in keys {
            if let Err(err) = self.settle_unheard(&mut cursors, &key).await {
                first_err.get_or_insert_with(|| {
                    err.context(format!(
                        "a cancelled batch on {}/{}/{} shard {} is still in doubt",
                        key.0, key.1, key.2, key.3
                    ))
                });
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    /// Re-send the leading run of batches in doubt on `key` whose callers went
    /// away before hearing they are in doubt.
    async fn settle_unheard(
        &self,
        cursors: &mut HashMap<ShardKey, Cursor>,
        key: &ShardKey,
    ) -> Result<()> {
        // Nobody heard that these are in doubt, so nobody will re-send them.
        // Only the leading run of such batches: the ones behind it may belong
        // to a caller that did hear, and will send them itself.
        let Some(Cursor::InDoubt {
            unheard: owners,
            routing_key: pending_key,
            batches: pending,
            settled,
            ..
        }) = cursors.get_mut(key)
        else {
            return Ok(());
        };
        let count = owners
            .iter()
            .take_while(|owner| owner.load(Ordering::Acquire))
            .count();
        if count == 0 {
            return Ok(());
        }
        let unheard = Arc::clone(&owners[0]);
        let (pending_key, pending) = (pending_key.clone(), pending[..count].to_vec());
        // A re-send of exactly the batches in doubt; a settled prefix
        // from their own call would be mistaken for part of it.
        settled.clear();
        self.publish_batches_at(cursors, key, pending_key, pending, &unheard)
            .await
            .map(|_| ())
    }

    /// Settle any batches on the shard left in doubt with nobody waiting,
    /// then publish the call's.
    async fn publish_on_shard(
        &self,
        cursors: &mut HashMap<ShardKey, Cursor>,
        key: &ShardKey,
        routing_key: Option<Bytes>,
        batches: Vec<Vec<Vec<u8>>>,
        unheard: &Arc<AtomicBool>,
    ) -> Result<Vec<Option<u64>>> {
        self.settle_unheard(cursors, key).await.context(
            "an earlier batch on this shard, whose caller stopped waiting, is still in \
             doubt and was re-sent without an answer, so this one was not sent",
        )?;
        self.publish_batches_at(cursors, key, routing_key, batches, unheard)
            .await
    }

    /// The call's batches under the shard's next sequences, or the batches in
    /// doubt again. Returns the offsets of the batches this call sent, in
    /// order.
    async fn publish_batches_at(
        &self,
        cursors: &mut HashMap<ShardKey, Cursor>,
        key: &ShardKey,
        routing_key: Option<Bytes>,
        batches: Vec<Vec<Vec<u8>>>,
        unheard: &Arc<AtomicBool>,
    ) -> Result<Vec<Option<u64>>> {
        let mut batches = batches;
        // A re-send of batches in doubt stays in doubt whatever its answer:
        // the first send may have landed.
        let (resending, earlier) = match cursors.get(key) {
            Some(Cursor::InDoubt { doubt, .. }) => (true, doubt.clone()),
            _ => (false, None),
        };
        let (first, in_doubt, doubted, doubted_owners) = match cursors.get(key) {
            None => (0, 0, Vec::new(), Vec::new()),
            Some(Cursor::Next(sequence)) => (*sequence, 0, Vec::new(), Vec::new()),
            Some(Cursor::InDoubt {
                sequence,
                routing_key: pending_key,
                batches: pending,
                settled,
                unheard: owners,
                ..
            }) => {
                // Another key on the same shard is a different record, however
                // alike the payloads, and the leader would answer it from
                // memory without appending it.
                if *pending_key != routing_key {
                    anyhow::bail!(
                        "the last batch on this shard failed without a definite answer, so \
                         sequence {sequence} may already hold it. A batch with another key \
                         under that sequence would be acknowledged without being appended, \
                         so it is not sent: re-send the same batch with the same key, or \
                         call producer_init for a fresh producer.",
                    );
                }
                // The same call again: what it already landed is not sent.
                if !settled.is_empty()
                    && batches.starts_with(settled)
                    && starts_alike(&batches[settled.len()..], pending)
                {
                    batches.drain(..settled.len());
                }
                if !starts_alike(&batches, pending) {
                    anyhow::bail!(
                        "the last batch on this stream failed without a definite answer, so \
                         sequence {sequence} may already hold it. A different batch under that \
                         sequence would be acknowledged without being appended, so it is not \
                         sent: re-send the same batch, or call producer_init for a fresh \
                         producer.",
                    );
                }
                let overlap = pending.len().min(batches.len());
                (
                    *sequence,
                    overlap,
                    pending[overlap..].to_vec(),
                    owners[overlap..].to_vec(),
                )
            }
            Some(Cursor::Ended(refused)) => {
                return Err(refused.clone()).context("this producer was ended on the stream");
            }
        };
        if batches.is_empty() {
            return Ok(Vec::new());
        }
        let (acked, result) = self
            .send(key, routing_key.as_ref(), &batches, first, resending)
            .await;
        let settled = first + acked.len() as u64;
        match result {
            Ok(()) if doubted.is_empty() => {
                cursors.insert(key.clone(), Cursor::Next(settled));
                Ok(acked)
            }
            // A shorter call than the run in doubt settles its prefix only.
            Ok(()) => {
                cursors.insert(
                    key.clone(),
                    Cursor::InDoubt {
                        sequence: settled,
                        routing_key,
                        batches: doubted,
                        settled: Vec::new(),
                        unheard: doubted_owners,
                        doubt: earlier,
                    },
                );
                Ok(acked)
            }
            Err(err) => {
                // A re-send that is refused cleanly says nothing of the send
                // before it, unless that one's batches are all answered.
                let err = match &earlier {
                    Some(doubt) if acked.len() < in_doubt => doubt.clone().settle(err),
                    _ => err,
                };
                // Anything short of a terminal refusal may have landed: a
                // timeout, a dropped connection, or a not-leader refusal that
                // ended a run of retries whose earlier attempts went unanswered.
                let cursor = match err.downcast_ref::<PublishRefused>() {
                    Some(refused)
                        if !matches!(refused.reason, PublishRefusalReason::NotLeader { .. }) =>
                    {
                        Cursor::Ended(refused.clone())
                    }
                    _ if err.downcast_ref::<SequenceFree>().is_some() => Cursor::Next(settled),
                    _ => {
                        let mut unsettled = batches.split_off(acked.len());
                        // This caller owns what it sent; the rest stay with theirs.
                        let mut owners = vec![Arc::clone(unheard); unsettled.len()];
                        owners.extend(doubted_owners);
                        unsettled.extend(doubted);
                        Cursor::InDoubt {
                            sequence: settled,
                            routing_key,
                            batches: unsettled,
                            settled: batches,
                            unheard: owners,
                            doubt: Doubt::of(&err),
                        }
                    }
                };
                cursors.insert(key.clone(), cursor);
                Err(err)
            }
        }
    }

    /// Batches under consecutive sequences from `first`, re-sent from the
    /// first unanswered one until all are answered or the policy runs out.
    /// Returns the offsets of those acknowledged, from the first. Only ever the
    /// same numbers: a re-send is safe *because* the numbers did not move.
    /// `resending` is whether an earlier call left `batches` in doubt.
    async fn send(
        &self,
        key: &ShardKey,
        routing_key: Option<&Bytes>,
        batches: &[Vec<Vec<u8>>],
        first: u64,
        resending: bool,
    ) -> (Vec<Option<u64>>, Result<()>) {
        // With a batch behind the refused one, which of them went out is not
        // known.
        let alone = |acked: usize| !resending && batches.len() - acked == 1;
        match &self.source {
            Source::Single(client) => {
                // One attempt, after at most a not-leader refusal, which
                // applied nothing either.
                let (acked, result) = self
                    .send_via(client, key, routing_key, batches, first)
                    .await;
                let free = alone(acked.len());
                (acked, result.map_err(|err| refused_unapplied(err, free)))
            }
            Source::Cluster(cluster) => {
                let mut pace = Pace::new(cluster.policy());
                let mut retrying = Retrying::default();
                let mut acked = Vec::new();
                // Whether an earlier attempt may have landed. A refusal that
                // applied nothing says so only of its own attempt.
                let mut ambiguous = false;
                let mut doubts = Doubts::default();
                let mut client = cluster.client().await;
                let last = 'attempts: loop {
                    let (settled, result) = self
                        .send_via(
                            &client,
                            key,
                            routing_key,
                            &batches[acked.len()..],
                            first + acked.len() as u64,
                        )
                        .await;
                    acked.extend(settled);
                    let mut err = match result {
                        Ok(()) => return (acked, Ok(())),
                        Err(err) => doubts.failed(err),
                    };
                    // Retrying under the width the batch is numbered by
                    // cannot help: the next call learns the stream's width.
                    if super::routing::is_stale_width(&err) {
                        let free = !ambiguous && alone(acked.len());
                        return (acked, Err(refused_unapplied(doubts.settle(err), free)));
                    }
                    ambiguous |= !applied_nothing(&err);
                    // A leader remembered now was either used for this attempt
                    // or learned by following a refusal during it, so the error
                    // came from that leader.
                    let attempt = Attempt {
                        routed: self.leaders.lock().await.contains_key(key),
                        // The sequence is what makes a re-send safe: the leader
                        // answers one it already holds from memory.
                        resend_ambiguous: true,
                        not_found_for: None,
                    };
                    let at_least = match retrying.next(&err, attempt) {
                        // A typed refusal or a fatal code is the broker's
                        // answer, and no other broker answers it differently.
                        Next::Fail => {
                            let free = !ambiguous
                                && (alone(acked.len())
                                    || (acked.is_empty()
                                        && !resending
                                        && err.is::<ClientFinished>()));
                            return (acked, Err(refused_unapplied(doubts.settle(err), free)));
                        }
                        // Again at once, through the entry broker.
                        Next::Reroute => {
                            self.leaders.lock().await.remove(key);
                            if !pace.at_once(&err) {
                                break err;
                            }
                            continue;
                        }
                        Next::Backoff { at_least } => at_least,
                    };
                    loop {
                        if !pace.wait(&err, at_least).await {
                            break 'attempts err;
                        }
                        // The leader this producer remembered may be the
                        // broker that just failed; forget it and let the
                        // next refusal name the new one.
                        let leader = self.leaders.lock().await.remove(key);
                        let used = leader.as_ref().unwrap_or(&client);
                        if lost_only_a_listener(used, &err).await {
                            break;
                        }
                        match cluster.reconnect(&client).await {
                            Ok(()) => break,
                            Err(lost) => err = doubts.failed(lost.context("no broker answered")),
                        }
                    }
                    client = cluster.client().await;
                };
                let sequence = first + acked.len() as u64;
                let free = !ambiguous && alone(acked.len());
                let last = refused_unapplied(doubts.settle(last), free);
                let next = match last.downcast_ref::<SequenceFree>() {
                    Some(_) => "is free, and the next call may send any batch",
                    None => "was not advanced; re-send the same batch under it",
                };
                (
                    acked,
                    Err(last.context(format!(
                        "gave up after {} attempt(s) over {:?}; sequence {sequence} {next}",
                        pace.made(),
                        pace.elapsed(),
                    ))),
                )
            }
        }
    }

    /// Send to the shard's leader if one is remembered, else to `client`,
    /// following one not-leader refusal to the broker it names.
    async fn send_via(
        &self,
        client: &Connection,
        key: &ShardKey,
        routing_key: Option<&Bytes>,
        batches: &[Vec<Vec<u8>>],
        first: u64,
    ) -> (Vec<Option<u64>>, Result<()>) {
        let remembered = self.leaders.lock().await.get(key).cloned();
        let target = remembered.as_deref().unwrap_or(client);
        let (acked, first_result) = self
            .publish_on(target, key, routing_key, batches, first)
            .await;
        let err = match first_result {
            Ok(()) => return (acked, Ok(())),
            Err(err) => err,
        };
        let (node_id, addr) = match err.downcast_ref::<PublishRefused>() {
            Some(PublishRefused {
                reason: PublishRefusalReason::NotLeader { node_id, addr },
                ..
            }) => (node_id.clone(), addr.clone()),
            _ => return (acked, Err(err)),
        };
        let rest = &batches[acked.len()..];
        let next = first + acked.len() as u64;
        // Only the leader holds the sequences, so the batch goes to it
        // rather than through a forward. One hop: a correct cluster needs
        // one, and a second refusal means the answer is moving.
        let Some(addr) = addr else {
            return (
                acked,
                Err(err.context(format!(
                    "{node_id} leads the shard but its client address is not published, \
                     so there is nowhere to send the batch"
                ))),
            );
        };
        let addr: SocketAddr = match addr
            .parse()
            .with_context(|| format!("the leader's address {addr:?} is not usable"))
        {
            Ok(addr) => addr,
            Err(err) => return (acked, Err(err)),
        };
        let leader: Arc<Connection> = match &self.source {
            Source::Single(_) => {
                return (
                    acked,
                    Err(err.context(format!(
                        "{node_id} at {addr} leads the shard; connect a client there, or use a \
                         Client, which follows the refusal itself"
                    ))),
                );
            }
            Source::Cluster(cluster) => match cluster
                .connect_to_leader(addr)
                .await
                .with_context(|| format!("connect to the shard's leader {node_id} at {addr}"))
            {
                Ok(leader) => leader,
                Err(err) => return (acked, Err(err)),
            },
        };
        let (more, result) = self.publish_on(&leader, key, routing_key, rest, next).await;
        if result.is_ok() {
            self.leaders.lock().await.insert(key.clone(), leader);
        }
        let mut acked = acked;
        acked.extend(more);
        (acked, result)
    }

    async fn publish_on(
        &self,
        client: &Connection,
        key: &ShardKey,
        routing_key: Option<&Bytes>,
        batches: &[Vec<Vec<u8>>],
        first: u64,
    ) -> (Vec<Option<u64>>, Result<()>) {
        if let Source::Cluster(cluster) = &self.source
            && let Err(err) = cluster.ensure_publishing()
        {
            return (Vec::new(), Err(err));
        }
        let publisher = client.publisher_handle();
        let (acked, result) = publisher
            .publish_idempotent_pipelined(
                &key.0,
                &key.1,
                &key.2,
                routing_key,
                key.3,
                routing_key.and_then(|_| self.numbering(key).0),
                batches,
                self.numbering(key).1,
                first,
            )
            .await;
        publisher.forget_width_if_gone(
            &key.0,
            &key.1,
            &key.2,
            routing_key.map(|key| key.as_ref()),
            &result,
        );
        if routing_key.is_some()
            && let (Err(err), Some(widths)) = (&result, &self.widths)
            && super::routing::width_went_stale(err)
        {
            widths.forget(&key.0, &key.1, &key.2);
        }
        (acked, result)
    }

    /// The widths the source routes keyed publishes by, so the producer
    /// numbers a batch by the width it is routed and checked by.
    async fn stream_widths(&self) -> Arc<StreamWidths> {
        match &self.source {
            Source::Single(client) => Arc::clone(client.publish_widths()),
            Source::Cluster(cluster) => cluster.stream_widths(),
        }
    }

    /// The width a shard's keyed cursor numbers by, for routing its batches,
    /// and the producer id the stream's batches go out under.
    fn numbering(&self, key: &ShardKey) -> (Option<Arc<Width>>, u64) {
        match self
            .numbered_by
            .lock()
            .expect("numbered by")
            .get(&RoutingStreamKeyRef::new(&key.0, &key.1, &key.2))
        {
            Some((width, producer_id)) => (width.clone(), *producer_id),
            None => (None, self.producer_id),
        }
    }

    /// Drop every cursor on the stream and number it from 0 under a fresh
    /// producer id. See [`IdempotentProducer::abandon_in_doubt`].
    async fn abandon(
        &self,
        cursors: &mut HashMap<ShardKey, Cursor>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
    ) -> Result<()> {
        let producer_id = self.fresh_producer_id().await?;
        let same_stream =
            |shard: &ShardKey| shard.0 == tenant_id && shard.1 == namespace && shard.2 == stream;
        cursors.retain(|shard, _| !same_stream(shard));
        self.leaders
            .lock()
            .await
            .retain(|shard, _| !same_stream(shard));
        let mut numbered_by = self.numbered_by.lock().expect("numbered by");
        match numbered_by.get_mut(&RoutingStreamKeyRef::new(tenant_id, namespace, stream)) {
            // The width it held may be the one that is gone; the next keyed
            // batch takes whatever width is learned then.
            Some(entry) => *entry = (None, producer_id),
            None => {
                numbered_by.insert(
                    RoutingStreamKey::new(tenant_id, namespace, stream),
                    (None, producer_id),
                );
            }
        }
        Ok(())
    }

    /// A producer id from the broker the source uses.
    async fn fresh_producer_id(&self) -> Result<u64> {
        let client = match &self.source {
            Source::Single(client) => Arc::clone(client),
            Source::Cluster(cluster) => cluster.client().await,
        };
        client
            .producer_init()
            .await
            .context("take a fresh producer id for a stream created again")
    }

    /// The width the stream's keyed batches are numbered by, given that
    /// `width` was just learned for it.
    ///
    /// A different width restarts the stream's cursors under a fresh
    /// producer id: only a stream created again changes width, and the fresh
    /// id keeps its new sequences from meeting old ones a leader still holds
    /// (a width that flapped back, or a log that outlived the stream). Not
    /// while a batch on the stream is in doubt, though. That batch may have
    /// landed under the width and id it was numbered by, and only a re-send
    /// under the same ones is answered as a duplicate; under fresh ones it
    /// would be appended again. So the old width and id are kept until it is
    /// settled, and if the old width really is gone its re-send is refused
    /// and the caller is told why.
    async fn number_by(
        &self,
        cursors: &mut HashMap<ShardKey, Cursor>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        width: Arc<Width>,
    ) -> Result<Arc<Width>> {
        let stream_key = RoutingStreamKeyRef::new(tenant_id, namespace, stream);
        let held = self
            .numbered_by
            .lock()
            .expect("numbered by")
            .get_mut(&stream_key)
            .map(|(held, _)| held.get_or_insert_with(|| Arc::clone(&width)).clone());
        let Some(held) = held else {
            self.numbered_by.lock().expect("numbered by").insert(
                RoutingStreamKey::new(tenant_id, namespace, stream),
                (Some(Arc::clone(&width)), self.producer_id),
            );
            return Ok(width);
        };
        if (held.shards, held.routing) == (width.shards, width.routing) {
            return Ok(held);
        }
        let same_stream =
            |shard: &ShardKey| shard.0 == tenant_id && shard.1 == namespace && shard.2 == stream;
        if cursors
            .iter()
            .any(|(shard, cursor)| same_stream(shard) && matches!(cursor, Cursor::InDoubt { .. }))
        {
            return Ok(held);
        }
        let producer_id = self.fresh_producer_id().await?;
        if let Some(entry) = self
            .numbered_by
            .lock()
            .expect("numbered by")
            .get_mut(&stream_key)
        {
            *entry = (Some(Arc::clone(&width)), producer_id);
        }
        cursors.retain(|shard, _| !same_stream(shard));
        self.leaders
            .lock()
            .await
            .retain(|shard, _| !same_stream(shard));
        Ok(width)
    }

    /// The shard a batch's sequence belongs to: 0 without a key, else the one
    /// the broker would route the key to.
    ///
    /// A plain keyed publish takes an unknown width as one shard, and the
    /// broker refuses it if that is wrong. A guess here would number the batch
    /// against the wrong shard's sequence, so an unknown width is an error.
    async fn shard_for(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        routing_key: Option<&[u8]>,
    ) -> Result<(u32, Option<Arc<Width>>)> {
        let Some(routing_key) = routing_key else {
            return Ok((0, None));
        };
        let widths = self
            .widths
            .as_ref()
            .expect("widths set when the driver starts");
        let (shard, width) = widths
            .shard_of(tenant_id, namespace, stream, routing_key)
            .await;
        if !width.learned {
            // Not kept: the next call asks again rather than numbering by a
            // guess.
            widths.forget(tenant_id, namespace, stream);
            anyhow::bail!(
                "could not learn {stream}'s shards in {tenant_id}/{namespace}, to number a keyed \
                 batch against the right one"
            );
        }
        Ok((shard, Some(width)))
    }
}

/// One shard of one stream: what a sequence numbers.
type ShardKey = (String, String, String, u32);

/// True when the shorter of `a` and `b` is a prefix of the other.
fn starts_alike(a: &[Vec<Vec<u8>>], b: &[Vec<Vec<u8>>]) -> bool {
    let overlap = a.len().min(b.len());
    a[..overlap] == b[..overlap]
}

/// Where a producer's batches go: one broker, or whichever a cluster client
/// is using, with the shard's leader remembered once a refusal names it.
#[derive(Clone)]
enum Source {
    Single(Arc<Connection>),
    Cluster(Arc<Client>),
}

/// Where a producer stands on one stream.
#[derive(Debug, Clone)]
enum Cursor {
    Next(u64),
    /// Batches went out from `sequence` on and no answer said whether they
    /// landed. Only the same batches, in the same order, may go out under
    /// those numbers again.
    InDoubt {
        sequence: u64,
        /// The key they went with. Only the same key may re-send them.
        routing_key: Option<Bytes>,
        batches: Vec<Vec<Vec<u8>>>,
        /// The batches of the failing call that were acknowledged, so the
        /// same call made again re-sends only the rest.
        settled: Vec<Vec<Vec<u8>>>,
        /// For each of `batches`, whether the caller that last sent it went
        /// away before it heard it is in doubt.
        unheard: Vec<Arc<AtomicBool>>,
        /// Why the first of them may have landed, when an attempt said so.
        doubt: Option<Doubt>,
    },
    Ended(PublishRefused),
}

/// Whether a batch on `key`'s stream is in doubt.
fn in_doubt_on(cursors: &HashMap<ShardKey, Cursor>, key: &ShardKey) -> bool {
    cursors.iter().any(|(shard, cursor)| {
        shard.0 == key.0
            && shard.1 == key.1
            && shard.2 == key.2
            && matches!(cursor, Cursor::InDoubt { .. })
    })
}

/// Says a failed batch was refused before it was written, with no attempt
/// before it and no batch behind it that may have landed: its sequence is free
/// for any other.
#[derive(Debug)]
struct SequenceFree;

impl std::fmt::Display for SequenceFree {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the batch was refused before it was written")
    }
}

/// Whether a failed attempt's answer says nothing it carried was written.
fn applied_nothing(err: &anyhow::Error) -> bool {
    err.downcast_ref::<PublishRefused>().is_some()
        || err.is::<ClientFinished>()
        || err
            .downcast_ref::<crate::BrokerError>()
            .is_some_and(|err| err.retry != felix_wire::RetryClass::OutcomeUnknown)
}

/// Mark a refusal of a batch known not to have landed as one that frees its
/// sequence: a stale width, a finished client, or no room to store the batch,
/// which may last too long to hold the stream for.
fn refused_unapplied(err: anyhow::Error, not_landed: bool) -> anyhow::Error {
    if not_landed
        && (super::routing::is_stale_width(&err)
            || is_storage_refusal(&err)
            || err.is::<ClientFinished>())
    {
        err.context(SequenceFree)
    } else {
        err
    }
}

/// Whether the broker refused the batch because the tenant's storage quota or
/// the broker's disk is used up.
fn is_storage_refusal(err: &anyhow::Error) -> bool {
    use felix_wire::{ErrorCode, limit_reason, overloaded_reason};
    err.downcast_ref::<crate::BrokerError>()
        .is_some_and(|err| match (&err.code, err.reason()) {
            (ErrorCode::LimitExceeded, Some(reason)) => {
                reason == limit_reason::STORAGE_QUOTA
                    || reason == limit_reason::NAMESPACE_STORAGE_QUOTA
            }
            (ErrorCode::Overloaded, Some(reason)) => reason == overloaded_reason::DISK_LOW,
            _ => false,
        })
}

#[cfg(test)]
mod tests;
