//! How an MQTT message is written: the broker's own publish path on the
//! shard's owner, or a forward to the owner from any other broker.
//!
//! On the owner, the same gates as a Kafka produce with `acks=all`
//! (`serving/kafka.rs`): the shard must be dispatched here and pass the commit
//! fence, the batch is an idempotent append under the connection's producer
//! id, and the answer waits for the stream's consistency level.
//!
//! Elsewhere the batch is forwarded with its producer id and sequence, and the
//! owner applies it as the same idempotent append. That is what lets a batch
//! whose answer was lost be sent again, to whichever broker owns the shard by
//! then, including this one: a log that already holds it answers with its
//! offsets and writes nothing. `docs/mqtt-design.md`, "Publishing".
//!
//! A shard another broker owns may be on Raft too, so on a broker that runs
//! Raft each record is a batch of its own at its own sequence, as a Kafka
//! producer's are. On a Raft group led here they are proposed together, in one
//! proposal, and answered once all are committed. A group led elsewhere gets
//! them in one forward, and its leader does the same.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use felix_broker::{
    Attribution, Broker, BrokerError, PublishOutcome, SequenceReuse, StorageLimit, StreamHandle,
};
use felix_mqtt::{Refusal, Unwritten, WriteAnswer, WriteBatch, WriteError, Writes};
use felix_replication::engine::CommitError;
use felix_replication::peer::{PeerPool, PeerRequester};
use felix_wire::internal::{AckMode, ErrorCode, ForwardProducer};

use crate::cluster::client_endpoints::ClientEndpoints;
use crate::observability::tenants;
use crate::serving::forward::{
    ForwardCredential, ForwardError, ForwardKey, ForwardTarget, forward_publish,
};
use crate::serving::limits::TenantRates;
use crate::shards::lifecycle::fence;
use crate::shards::routing::{Dispatch, Reason, StreamEngine, dispatch_write};
use crate::shards::write::{Proposed, ShardWrite, WriteAt, WriteFailure};
use crate::shards::{ShardKey, ShardKind};

/// Longest wait between two sends of a batch whose answer was lost. A
/// failover takes about a lease, so waiting longer only delays the answer.
const MAX_RESEND_DELAY: Duration = Duration::from_millis(500);

/// [`Writes`] for this broker.
pub struct BrokerWrites<P = PeerPool> {
    broker: Arc<Broker>,
    engine: Arc<StreamEngine>,
    quorum_timeout: Duration,
    quotas: Arc<TenantRates>,
    forwarding: Option<Forwarding<P>>,
    /// The node catalog's live broker count, for [`Writes::may_forward`]. Absent
    /// outside a cluster.
    cluster: Option<Arc<ClientEndpoints>>,
}

/// How a batch reaches a shard another broker owns.
struct Forwarding<P> {
    peers: Arc<P>,
    /// Bounds the whole write, sends again included; the broker's
    /// `forward_budget`.
    budget: Duration,
}

/// The stream a write was accepted for, from the catalog: this broker may
/// hold no copy of it. Every send of the write goes to this incarnation,
/// never to a stream created again under its name since.
#[derive(Clone, Copy)]
struct Pinned {
    incarnation: u64,
}

/// How one send of a batch ended.
#[derive(Debug, PartialEq, Eq)]
enum Sent {
    Written,
    /// Nothing was written by this send.
    Refused(Refusal),
    /// Nothing was written: the shard's Raft group here has no leader to
    /// take it right now, as during an election, or this broker's routes and
    /// the owner's are not for the same stream yet.
    Leaderless,
    /// It may be in the log and sending it again cannot tell: the owner's
    /// write or its quorum wait failed after the batch took offsets.
    Unknown(&'static str),
    /// It may be in the log and its answer was lost. Sending it again under
    /// the same sequence settles it.
    Unanswered(&'static str),
}

impl BrokerWrites<PeerPool> {
    /// `engine` carries the cluster view (its shard routing and quorum marks),
    /// which is absent outside a cluster, where this broker owns every shard.
    pub fn new(broker: Arc<Broker>, engine: Arc<StreamEngine>, quorum_timeout: Duration) -> Self {
        Self {
            broker,
            engine,
            quorum_timeout,
            quotas: Arc::new(TenantRates::unlimited()),
            forwarding: None,
            cluster: None,
        }
    }
}

impl<P> BrokerWrites<P> {
    #[cfg(test)]
    pub(crate) fn engine(&self) -> &Arc<StreamEngine> {
        &self.engine
    }

    /// Forward a batch for a shard another broker owns over `peers`, within
    /// `budget` for the whole write. Without it such a batch is refused
    /// `not_owner`.
    pub(crate) fn with_forwarding<Q>(self, peers: Arc<Q>, budget: Duration) -> BrokerWrites<Q> {
        BrokerWrites {
            broker: self.broker,
            engine: self.engine,
            quorum_timeout: self.quorum_timeout,
            quotas: self.quotas,
            forwarding: Some(Forwarding { peers, budget }),
            cluster: self.cluster,
        }
    }

    /// Count the cluster's brokers from `endpoints`, which the node catalog
    /// refresh keeps current.
    pub(crate) fn with_cluster(mut self, endpoints: Arc<ClientEndpoints>) -> Self {
        self.cluster = Some(endpoints);
        self
    }

    /// The tenant publish quotas a write is charged to: the broker's own, so a
    /// tenant's QUIC, Kafka and MQTT publishes share one budget.
    pub(crate) fn with_quotas(mut self, quotas: Arc<TenantRates>) -> Self {
        self.quotas = quotas;
        self
    }
}

#[async_trait]
impl<P: PeerRequester + Send + Sync + 'static> Writes for BrokerWrites<P> {
    fn new_producer_id(&self) -> u64 {
        self.broker.new_producer_id()
    }

    fn admit_produce(&self, tenant_id: &str, records: u64, bytes: u64) -> Duration {
        tenants::record_published(tenant_id, records, bytes);
        let hold = self.quotas.charge(tenant_id, records, bytes);
        if !hold.is_zero() {
            tenants::record_throttled(tenant_id, tenants::THROTTLE_DELAYED);
        }
        hold
    }

    fn sequence_per_record(&self) -> bool {
        self.engine.runs_raft()
    }

    fn max_record_bytes(&self) -> usize {
        match self.engine.runs_raft() {
            true => felix_replication::raft::MAX_HEADERED_BYTES,
            false => usize::MAX,
        }
    }

    /// Read at every `CONNECT`, so a cluster that grows past one broker
    /// refuses credential-less connections from the next refresh on. One
    /// already connected meets the refusal at its first forwarded publish.
    /// Before the first node catalog pass the size is unknown and counts as
    /// more than one, so a node that has just started never accepts a
    /// connection it may have to drop at its first forwarded publish.
    fn may_forward(&self) -> bool {
        self.forwarding.is_some()
            && self
                .cluster
                .as_ref()
                .is_some_and(|cluster| cluster.brokers().is_none_or(|n| n > 1))
    }

    async fn write(&self, batch: WriteBatch) -> Result<(), WriteError> {
        self.write_with(batch, None).await
    }

    async fn write_then(&self, batch: WriteBatch, answer: WriteAnswer) {
        let _ = self.write_with(batch, Some(answer)).await;
    }
}

impl<P: PeerRequester + Send + Sync + 'static> BrokerWrites<P> {
    async fn write_with(
        &self,
        batch: WriteBatch,
        mut answer: Option<WriteAnswer>,
    ) -> Result<(), WriteError> {
        // Every MQTT message carries headers, so a broker that does not
        // accept them takes none; checked first so nothing else is spent.
        if !self.broker.records_headers() {
            let err = Err(WriteError::Refused(Refusal::HeadersDisabled));
            if let Some(answer) = answer.take() {
                answer.send(err);
            }
            return err;
        }
        let target = &batch.target;
        let key = ShardKey {
            tenant_id: batch.tenant_id.to_string(),
            namespace: target.namespace.to_string(),
            stream: target.stream.to_string(),
            shard: target.shard,
            kind: ShardKind::Stream,
        };
        // Not the local handle: only a broker that holds a copy has one, and
        // any broker forwards. A stream that waits here for its tenant's
        // encryption key is listed too, and may be open at its owner.
        let Some(registered) = self
            .broker
            .listed_stream(&batch.tenant_id, &target.namespace, &target.stream)
            .await
            .filter(|stream| stream.durable && target.shard < stream.shards.max(1))
        else {
            let err = Err(WriteError::Refused(Refusal::StreamUnavailable));
            if let Some(answer) = answer.take() {
                answer.send(err);
            }
            return err;
        };
        let stream = Pinned {
            incarnation: registered.incarnation,
        };

        let result = if self.engine.runs_raft() {
            self.write_records(&batch, &key, stream, &mut answer).await
        } else {
            let deadline = self.forwarding.as_ref().map(|f| Instant::now() + f.budget);
            self.write_batch(&batch, &key, stream, None, deadline).await
        };
        if let Some(answer) = answer.take() {
            answer.send(result);
        }
        result
    }

    /// Write each record of `batch` as a one-record batch at its own
    /// sequence, from `batch.sequence` on.
    ///
    /// On a Raft group led here, the records go to the group as one
    /// proposal under the producer's turn, so the batch costs one commit
    /// round trip and shares a drain. Led elsewhere, they go to the leader
    /// in one forward, and its leader does the same. If that ends without a
    /// known outcome, or nothing was handed over, each record is sent again
    /// on its own in order, which answers it from whatever log holds it by
    /// then.
    async fn write_records(
        &self,
        batch: &WriteBatch,
        key: &ShardKey,
        stream: Pinned,
        answer: &mut Option<WriteAnswer>,
    ) -> Result<(), WriteError> {
        let deadline = self.forwarding.as_ref().map(|f| Instant::now() + f.budget);
        let mut lost = None;
        if self.engine.on_raft(key)
            && let Some(term) = self.engine.raft_term(key)
            && let Ok(handle) = self.local_handle(key, stream).await
        {
            match self
                .propose(batch, key, &handle, term, false, deadline)
                .await
            {
                Ok(proposed) => {
                    let sent = committed_answering(proposed, answer, |sent| match *sent {
                        Sent::Written => Some(Ok(())),
                        Sent::Unknown(reason) => Some(Err(WriteError::OutcomeUnknown(reason))),
                        Sent::Refused(refusal) if out_of_storage(refusal) => {
                            Some(Err(WriteError::Refused(refusal)))
                        }
                        Sent::Unanswered(_) | Sent::Refused(_) | Sent::Leaderless => None,
                    })
                    .await;
                    match sent {
                        Sent::Written => return Ok(()),
                        Sent::Unknown(reason) => return Err(WriteError::OutcomeUnknown(reason)),
                        Sent::Unanswered(reason) => lost = Some(reason),
                        Sent::Refused(refusal) if out_of_storage(refusal) => {
                            return Err(WriteError::Refused(refusal));
                        }
                        // The group checks the batch only at the producer's turn,
                        // so it can still refuse one it was handed, with nothing
                        // written. Sent one by one, each record gets its own
                        // answer.
                        Sent::Refused(_) | Sent::Leaderless => {}
                    }
                }
                Err(Sent::Refused(refusal)) if out_of_storage(refusal) => {
                    return Err(WriteError::Refused(refusal));
                }
                // Nothing handed over: sent one by one below.
                Err(_) => {}
            }
        }
        // Led elsewhere: the batch goes to the leader in one forward, which
        // costs one forward and one commit, as on the hybrid.
        if lost.is_none() && batch.records.len() > 1 {
            match self.forward_whole(batch, key, stream, deadline).await {
                Some(Sent::Written) => return Ok(()),
                Some(Sent::Unknown(reason)) => return Err(WriteError::OutcomeUnknown(reason)),
                Some(Sent::Unanswered(reason)) => lost = Some(reason),
                Some(Sent::Refused(refusal)) if out_of_storage(refusal) => {
                    return Err(WriteError::Refused(refusal));
                }
                Some(Sent::Refused(_) | Sent::Leaderless) | None => {}
            }
        }
        for at in 0..batch.records.len() {
            let record = record_batch(batch, at);
            if let Err(err) = self.write_batch(&record, key, stream, lost, deadline).await {
                return Err(partly(at, err));
            }
        }
        Ok(())
    }

    /// This broker's own copy of the shard, for a write made here.
    async fn local_handle(&self, key: &ShardKey, stream: Pinned) -> Result<StreamHandle, Sent> {
        let resolved = self
            .broker
            .resolve_stream_handle(&key.tenant_id, &key.namespace, &key.stream, key.shard)
            .await;
        match resolved {
            Ok(handle) if handle.incarnation() == stream.incarnation => Ok(handle),
            // The copy closed since the shard was routed here, or waits for
            // its tenant's encryption key.
            Err(BrokerError::ShardNotOpen { .. } | BrokerError::TenantKeyUnavailable(_)) => {
                Err(Sent::Leaderless)
            }
            Ok(_) | Err(_) => Err(Sent::Refused(Refusal::StreamUnavailable)),
        }
    }

    /// Why a forward routed for `incarnation` is not sent, if it is for
    /// another stream than the one the write was accepted for. With that one
    /// no longer registered here, it is gone. Otherwise this broker's
    /// registrations and its routes are not in step yet, which passes.
    async fn misrouted(&self, key: &ShardKey, stream: Pinned, incarnation: u64) -> Option<Sent> {
        if incarnation == 0 || incarnation == stream.incarnation {
            return None;
        }
        let registered = self
            .broker
            .listed_stream(&key.tenant_id, &key.namespace, &key.stream)
            .await;
        Some(match registered {
            Some(now) if now.incarnation == stream.incarnation => Sent::Leaderless,
            _ => Sent::Refused(Refusal::StreamUnavailable),
        })
    }

    /// Forward `batch` whole to the leader of the shard's Raft group, when
    /// this broker does not lead it. `None` when nothing was sent.
    async fn forward_whole(
        &self,
        batch: &WriteBatch,
        key: &ShardKey,
        stream: Pinned,
        deadline: Option<Instant>,
    ) -> Option<Sent> {
        self.forwarding.as_ref()?;
        if self.engine.raft_term(key).is_some() {
            return None;
        }
        let ingress = self.engine.serving().map(|ingress| &**ingress);
        let Dispatch::Forward {
            node_id,
            advertise_addr,
            generation,
            incarnation,
        } = dispatch_write(ingress, &self.engine, key).await
        else {
            return None;
        };
        if let Some(misrouted) = self.misrouted(key, stream, incarnation).await {
            return Some(misrouted);
        }
        let target = ForwardTarget {
            node_id,
            advertise_addr,
            generation,
            incarnation,
        };
        let payloads: Vec<Bytes> = batch.records.iter().map(|r| r.payload.clone()).collect();
        let headers: Vec<Option<Bytes>> = batch
            .records
            .iter()
            .map(|r| Some(r.headers.clone()))
            .collect();
        Some(
            self.forward(batch, &target, &payloads, &headers, true, deadline)
                .await,
        )
    }

    /// Write `batch` whole, sending it again until its outcome is known or
    /// `deadline` passes. `unanswered` is set when an earlier send of it was
    /// not answered.
    async fn write_batch(
        &self,
        batch: &WriteBatch,
        key: &ShardKey,
        stream: Pinned,
        mut unanswered: Option<&'static str>,
        deadline: Option<Instant>,
    ) -> Result<(), WriteError> {
        let payloads: Vec<Bytes> = batch.records.iter().map(|r| r.payload.clone()).collect();
        let headers: Vec<Option<Bytes>> = batch
            .records
            .iter()
            .map(|r| Some(r.headers.clone()))
            .collect();

        // Once a send's answer is lost, nothing short of a later send's
        // success says what happened to the batch, so every other ending is
        // an unknown outcome rather than a refusal.
        let mut resends = 0u32;
        loop {
            let sent = self
                .send(batch, key, stream, &payloads, &headers, deadline)
                .await;
            let delay = Duration::from_millis(50u64 << resends.min(4)).min(MAX_RESEND_DELAY);
            let reason = match sent {
                Sent::Written => return Ok(()),
                Sent::Unknown(reason) => return Err(WriteError::OutcomeUnknown(reason)),
                Sent::Leaderless => match (unanswered, deadline) {
                    // During a failover nobody may own the shard for a moment.
                    (Some(reason), _) => reason,
                    // A Raft shard has no leader during an election, which
                    // the hybrid's dispatch waits out. Nothing was written,
                    // so it is waited out here, and still a refusal if the
                    // budget ends.
                    (None, Some(deadline)) if Instant::now() + delay < deadline => {
                        tokio::time::sleep(delay).await;
                        resends += 1;
                        continue;
                    }
                    (None, _) => return Err(WriteError::Refused(Refusal::NotOwner)),
                },
                Sent::Refused(refusal) => match unanswered {
                    None => return Err(WriteError::Refused(refusal)),
                    // During a failover nobody may own the shard for a moment.
                    Some(reason) if refusal == Refusal::NotOwner => reason,
                    Some(reason) => return Err(WriteError::OutcomeUnknown(reason)),
                },
                Sent::Unanswered(reason) => {
                    unanswered = Some(reason);
                    reason
                }
            };
            match deadline {
                Some(deadline) if Instant::now() + delay < deadline => {
                    tokio::time::sleep(delay).await;
                    resends += 1;
                }
                _ => return Err(WriteError::OutcomeUnknown(reason)),
            }
        }
    }

    /// Send the batch once, to wherever the shard is served right now.
    async fn send(
        &self,
        batch: &WriteBatch,
        key: &ShardKey,
        stream: Pinned,
        payloads: &[Bytes],
        headers: &[Option<Bytes>],
        deadline: Option<Instant>,
    ) -> Sent {
        // Every durable shard is a Raft group's on such a broker, whether or
        // not it holds a copy, so a shard with no leader is waited for.
        let raft = self.engine.runs_raft();
        if let Some(term) = self.engine.raft_term(key) {
            return match self.local_handle(key, stream).await {
                Ok(handle) => match self
                    .propose(batch, key, &handle, term, true, deadline)
                    .await
                {
                    Ok(proposed) => committed(proposed).await,
                    Err(sent) => sent,
                },
                Err(sent) => sent,
            };
        }
        let ingress = self.engine.serving().map(|ingress| &**ingress);
        let generation = match dispatch_write(ingress, &self.engine, key).await {
            Dispatch::Local { .. } if raft => return Sent::Leaderless,
            Dispatch::Local { generation } => match fence::enter(ingress, Some(key)) {
                Ok(()) => generation,
                Err(_) => return Sent::Refused(Refusal::NotOwner),
            },
            Dispatch::Forward {
                node_id,
                advertise_addr,
                generation,
                incarnation,
            } => {
                if let Some(misrouted) = self.misrouted(key, stream, incarnation).await {
                    return misrouted;
                }
                let target = ForwardTarget {
                    node_id,
                    advertise_addr,
                    generation,
                    incarnation,
                };
                return self
                    .forward(batch, &target, payloads, headers, false, deadline)
                    .await;
            }
            Dispatch::Unavailable(Reason::RegionNotRoutable { .. }) => {
                return Sent::Refused(Refusal::NotOwner);
            }
            Dispatch::Unavailable(_) if raft => return Sent::Leaderless,
            Dispatch::Unavailable(_) => return Sent::Refused(Refusal::NotOwner),
        };
        let handle = match self.local_handle(key, stream).await {
            Ok(handle) => handle,
            Err(sent) => return sent,
        };
        // Held through the fanout and asked before the answer, for an
        // in-memory stream.
        let mut turn = None;
        if !handle.is_durable() {
            match self
                .engine
                .write_in_memory(
                    Some(key),
                    generation,
                    Some(handle.incarnation()),
                    payloads,
                    Some(headers),
                )
                .await
            {
                Ok(written) => turn = Some(written),
                Err(CommitError::NotAppended { .. }) => return Sent::Refused(Refusal::NotOwner),
                // In the memory group but not acknowledged: the same sequence
                // sent again is settled by whoever owns the shard then.
                Err(_) => return Sent::Unanswered("memory_group_unanswered"),
            }
        }

        let claimed = match self
            .broker
            .claim_batch_idempotent(
                &handle,
                batch.producer_id,
                batch.sequence,
                payloads,
                SequenceReuse::Refuse,
                None,
                Some(headers),
            )
            .await
        {
            Ok(claimed) => claimed,
            Err(err) => return claim_failure(err),
        };
        let written = self.broker.complete_idempotent(claimed).await;
        let written = match written {
            Ok(written) => written,
            Err(err) => {
                tracing::debug!(error = %err, "mqtt write failed after its offsets were claimed");
                return Sent::Unknown("write_failed");
            }
        };

        if batch.acknowledged && written.outcome.offsets.is_some() {
            let outcome = PublishOutcome {
                subscribers: 0,
                offsets: written.outcome.offsets,
            };
            let shard = self.engine.serving().map(|_| key);
            let quorum = self.engine.check_acknowledgeable(&handle, shard, &outcome);
            if let Err(err) = quorum {
                return match err.downcast_ref::<CommitError>() {
                    Some(CommitError::TimedOut { .. }) => Sent::Unknown("quorum_timeout"),
                    // Whoever leads now holds the batch or does not; sent
                    // again, it is answered from the log either way.
                    _ => Sent::Unanswered("leadership_lost"),
                };
            }
        }
        // The memory group's answer check covers both reads below: its
        // lease, and a close that began since the write came in.
        if let Some(turn) = turn {
            return match turn.answer_lease() {
                Ok(()) => Sent::Written,
                Err(_) => Sent::Unanswered("memory_group_unanswered"),
            };
        }
        // The lease lapsed after the claim: a successor may already own the
        // shard without this batch. Sent again under its sequence, it settles.
        if ingress.is_some_and(|ingress| ingress.answer_lease().is_err()) {
            return Sent::Unanswered("lease_lapsed");
        }
        Sent::Written
    }

    /// Hand `batch` to the shard's Raft group, which this broker leads at
    /// `term`, once the producer's earlier batches are on this broker's log:
    /// `whole`, as the producer's idempotent batch, or with each record at
    /// its own sequence from `batch.sequence`. `Err` when nothing was handed
    /// over.
    #[allow(clippy::too_many_arguments)]
    async fn propose(
        &self,
        batch: &WriteBatch,
        key: &ShardKey,
        handle: &StreamHandle,
        term: u64,
        whole: bool,
        deadline: Option<Instant>,
    ) -> Result<Proposed, Sent> {
        let turn = self.broker.producer_turn(handle, batch.producer_id).await;
        let at = WriteAt {
            broker: &self.broker,
            handle,
            term,
            timeout: self.wait_within(deadline),
        };
        let sequence = batch.sequence;
        let reuse = SequenceReuse::Refuse;
        let payloads = batch.records.iter().map(|r| r.payload.clone()).collect();
        let headers = batch.records.iter().map(|r| Some(r.headers.clone()));
        let attribution = Attribution {
            publisher: None,
            headers: Some(headers.collect()),
        };
        let write = if whole {
            ShardWrite::Idempotent {
                turn,
                sequence,
                reuse,
                payloads,
                attribution,
            }
        } else {
            ShardWrite::IdempotentRecords {
                turn,
                first_sequence: sequence,
                reuse,
                payloads,
                attribution,
            }
        };
        self.engine.write(key, at, write).map_err(raft_failure)
    }

    /// The quorum wait, cut short so a re-send late in the budget does not
    /// wait past it.
    fn wait_within(&self, deadline: Option<Instant>) -> Duration {
        deadline.map_or(self.quorum_timeout, |deadline| {
            self.quorum_timeout
                .min(deadline.saturating_duration_since(Instant::now()))
        })
    }

    /// Hand the batch to the shard's owner under the connection's producer
    /// id and sequence.
    async fn forward(
        &self,
        batch: &WriteBatch,
        target: &ForwardTarget,
        payloads: &[Bytes],
        headers: &[Option<Bytes>],
        per_record: bool,
        deadline: Option<Instant>,
    ) -> Sent {
        // The owner checks the client's own token again, so a connection
        // without one, the anonymous development tenant, has nothing to send.
        let (Some(forwarding), Some(deadline), Some(credential)) =
            (&self.forwarding, deadline, &batch.credential)
        else {
            return Sent::Refused(Refusal::NotOwner);
        };
        let key = ForwardKey {
            tenant_id: batch.tenant_id.to_string(),
            namespace: batch.target.namespace.to_string(),
            stream: batch.target.stream.to_string(),
            shard: batch.target.shard,
        };
        let ack = if batch.acknowledged {
            AckMode::OnCommit
        } else {
            AckMode::None
        };
        let forwarded = forward_publish(
            forwarding.peers.as_ref(),
            target,
            &key,
            ack,
            ForwardCredential {
                token: std::sync::Arc::from(credential.expose()),
                client_chain: credential.client_chain().cloned(),
            },
            payloads.to_vec(),
            Some(headers.to_vec()),
            Some(ForwardProducer {
                producer_id: batch.producer_id,
                sequence: batch.sequence,
                per_record,
            }),
            deadline.saturating_duration_since(Instant::now()),
        )
        .await;
        match forwarded {
            Ok(_) => Sent::Written,
            Err(ForwardError::Indeterminate { node_id, detail }) => {
                tracing::debug!(%node_id, %detail, "mqtt forward was not answered");
                Sent::Unanswered("forward_unanswered")
            }
            Err(ForwardError::Refused { code, detail, .. }) => {
                tracing::debug!(?code, %detail, "mqtt forward refused");
                match code {
                    // The owner took the batch and its write or quorum wait
                    // failed: it may be in the log.
                    Some(ErrorCode::StorageFailed) => Sent::Unknown("write_failed"),
                    Some(ErrorCode::Unauthorized) => Sent::Refused(Refusal::NotAuthorized),
                    Some(ErrorCode::TooLarge) => Sent::Refused(Refusal::TooLarge),
                    Some(ErrorCode::StorageQuota) => Sent::Refused(Refusal::StorageQuota),
                    Some(ErrorCode::DiskLow) => Sent::Refused(Refusal::DiskLow),
                    // The leader the forward went to died or has not opened
                    // its term: nothing was written, and the group elects or
                    // opens a successor within about a lease, so it is waited
                    // out as a group here with no leader is.
                    None | Some(ErrorCode::Unavailable) if self.engine.runs_raft() => {
                        Sent::Leaderless
                    }
                    // This broker's routes or the owner's are behind, which
                    // passes; the next send resolves the route again.
                    Some(ErrorCode::StaleRoute) => Sent::Leaderless,
                    // An owner from before sequenced forwards, one that has
                    // not opened record headers yet, or one that cannot be
                    // reached or keeps moving: nothing was written.
                    _ => Sent::Refused(Refusal::NotOwner),
                }
            }
        }
    }
}

/// Record `at` of `batch` as a batch of its own, at its own sequence.
fn record_batch(batch: &WriteBatch, at: usize) -> WriteBatch {
    WriteBatch {
        tenant_id: Arc::clone(&batch.tenant_id),
        credential: batch.credential.clone(),
        target: batch.target.clone(),
        producer_id: batch.producer_id,
        sequence: batch.sequence + at as u64,
        records: vec![batch.records[at].clone()],
        acknowledged: batch.acknowledged,
    }
}

/// `err` for record `at` of a batch whose records before it are written.
fn partly(at: usize, err: WriteError) -> WriteError {
    let rest = match err {
        _ if at == 0 => return err,
        WriteError::Refused(refusal) => Unwritten::Refused(refusal),
        WriteError::OutcomeUnknown(reason) => Unwritten::OutcomeUnknown(reason),
        WriteError::Partly { .. } => return err,
    };
    WriteError::Partly { written: at, rest }
}

/// How a batch proposed to a Raft group ended. Answered at its commit,
/// whatever the stream's level, running an idle fanout release inline on this
/// task instead of spawning a release task.
async fn committed(proposed: Proposed) -> Sent {
    let mut sent = None;
    proposed
        .complete_then(|outcome| {
            sent = Some(raft_sent(outcome));
        })
        .await;
    sent.expect("complete_then always invokes its callback")
}

/// [`committed`], reporting a terminal batch outcome through `answer` as soon
/// as the commit finishes and before the inline fanout release runs.
async fn committed_answering(
    proposed: Proposed,
    answer_slot: &mut Option<WriteAnswer>,
    terminal: impl FnOnce(&Sent) -> Option<Result<(), WriteError>> + Send,
) -> Sent {
    let mut sent = None;
    let mut answer = answer_slot.take();
    proposed
        .complete_then(|outcome| {
            let outcome = raft_sent(outcome);
            if let Some(reply) = terminal(&outcome)
                && let Some(sink) = answer.take()
            {
                sink.send(reply);
            }
            sent = Some(outcome);
        })
        .await;
    if let Some(unused) = answer {
        *answer_slot = Some(unused);
    }
    sent.expect("complete_then always invokes its callback")
}

fn raft_sent(outcome: Result<crate::shards::write::Written, WriteFailure>) -> Sent {
    match outcome {
        Ok(_) => Sent::Written,
        Err(failed) => raft_failure(failed),
    }
}

fn raft_failure(failed: WriteFailure) -> Sent {
    match failed {
        // Deposed or refused before anything was appended: nothing was written.
        WriteFailure::NotLeading(_) | WriteFailure::Engine(CommitError::NotAppended { .. }) => {
            Sent::Leaderless
        }
        WriteFailure::Broker(err) => claim_failure(err),
        WriteFailure::Engine(CommitError::TimedOut { .. }) => Sent::Unknown("quorum_timeout"),
        // Refused before it was proposed.
        WriteFailure::Engine(CommitError::TooLarge { .. } | CommitError::TooManyRecords { .. }) => {
            Sent::Refused(Refusal::TooLarge)
        }
        // Whoever leads now answers a re-send from the log.
        WriteFailure::Engine(_) => Sent::Unanswered("leadership_lost"),
    }
}

/// Whether the broker is out of room for the write. Sending its records again
/// one by one would only ask again.
fn out_of_storage(refusal: Refusal) -> bool {
    matches!(refusal, Refusal::StorageQuota | Refusal::DiskLow)
}

/// A failure before the batch took its offsets. Only those that are known
/// to leave the log untouched are told to the client; anything else could
/// have been partway, so it is not.
fn claim_failure(err: BrokerError) -> Sent {
    match err {
        BrokerError::RecordHeadersNotEnabled { .. } => Sent::Refused(Refusal::HeadersDisabled),
        BrokerError::StreamHandleInactive(_) => Sent::Refused(Refusal::StreamUnavailable),
        BrokerError::StorageRefused { limit } => Sent::Refused(match limit {
            StorageLimit::Tenant | StorageLimit::Namespace => Refusal::StorageQuota,
            StorageLimit::Disk => Refusal::DiskLow,
        }),
        err => {
            tracing::debug!(error = %err, "mqtt write failed while claiming its offsets");
            Sent::Unknown("write_failed")
        }
    }
}

#[cfg(test)]
mod tests;
