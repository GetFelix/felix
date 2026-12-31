//! The owner's side: applying a publish another broker forwarded.
//!
//! Ownership is re-checked here, against this broker's own view, and the
//! requester's generation has to match it exactly. That check is the whole
//! safety property: the requester resolved against a snapshot that may already
//! be wrong, and a broker that trusted it would write a shard it no longer
//! holds.
//!
//! A mismatch in either direction is answered, never guessed at:
//!
//! - **The requester is behind** — this broker no longer owns the shard, or owns
//!   it at a newer generation. `NotLeader`, naming the current owner.
//! - **The requester is ahead** — this broker's watch has not caught up.
//!   `StaleRoute`. It must not accept: it may already have lost the shard.
//! - **The requester named another incarnation** — its route was for a
//!   stream or cache deleted and created again under the same name, which
//!   can start at the generation the deleted one had. `StaleRoute`, in either
//!   direction: generations of two incarnations say nothing about each other.
//!   On Raft it is compared with the incarnation of the very group the
//!   request is then served by.
//!
//! Ownership says this broker *may* write the shard; it says nothing about
//! whether the client behind the forward may. That is the second check: the
//! request carries the client's own token, and it is verified here against
//! the same keys and the same action a direct publish would be. A forwarder
//! that skipped its check, or that is not a Felix broker at all, is refused
//! `Unauthorized`, and so is one that carries no credential.
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use felix_authz::{
    Action, CacheKeys, CacheScope, Namespace, PermissionMatcher, StreamName, TenantId,
    cache_resource, stream_resource,
};
use felix_broker::{Broker, SequenceReuse};
use felix_replication::engine::CommitError;
use felix_router::{Resolution, ShardRouter};
use felix_wire::internal::{
    CacheOpKind, ClientCertified, ErrorCode, ForwardCacheCondition, ForwardCacheError,
    ForwardCacheOk, ForwardCacheOp, ForwardCacheOutcome, ForwardLease, ForwardProducer,
    ForwardPublish, ForwardPublishError, ForwardPublishOk, InternalMessage, LeaseForwardCacheOk,
    NotLeader, ShardRef,
};

use super::CacheRequest;
use crate::serving::auth::{AuthContext, BrokerAuth};
use crate::serving::lease::LeaseMint;
use crate::shards::lifecycle::fence::{self, Fenced};
use crate::shards::routing::{Dispatch, IngressRouter, RaftShard, StreamEngine};
use crate::shards::write::{ShardWrite, WriteAt};
use crate::shards::{ShardKey, ShardKind};
use felix_replication::peer::metrics;
use felix_replication::peer::server::{PeerAnswer, PeerRequestHandler};

/// Applies forwarded publishes against the local broker.
pub struct ForwardingHandler {
    broker: Arc<Broker>,
    ingress: Arc<IngressRouter>,
    router: Arc<ShardRouter>,
    /// This broker's own internal address, so a `NotLeader` that names *this*
    /// node at a newer generation is one the requester can act on.
    advertise_addr: String,
    /// What a write waits on before it is acknowledged.
    ///
    /// A forwarded publish is still a publish to this stream, so it owes the
    /// client the guarantee the stream asks for. Acknowledging on local
    /// durability alone made `Quorum` depend on which broker the client
    /// happened to reach — honoured when it talked to the leader, silently
    /// downgraded to `Leader` through any other broker, which is where a
    /// failover then lost the record.
    engine: Arc<StreamEngine>,
    quorum_timeout: std::time::Duration,
    /// Verifies the client credential a forward carries, against the same
    /// keys a direct request is checked with.
    auth: Arc<BrokerAuth>,
}

impl ForwardingHandler {
    pub fn new(
        broker: Arc<Broker>,
        engine: Arc<StreamEngine>,
        router: Arc<ShardRouter>,
        advertise_addr: String,
        quorum_timeout: std::time::Duration,
        auth: Arc<BrokerAuth>,
    ) -> Self {
        let ingress = engine
            .serving()
            .cloned()
            .expect("a forwarding handler needs an engine with shard routing");
        Self {
            broker,
            ingress,
            router,
            advertise_addr,
            engine,
            quorum_timeout,
            auth,
        }
    }

    #[cfg(test)]
    pub(crate) fn engine(&self) -> &Arc<StreamEngine> {
        &self.engine
    }

    /// A forward that came without its client's certificate chain.
    pub(crate) async fn apply(&self, publish: ForwardPublish) -> InternalMessage {
        self.apply_publish(publish, None, &mut None)
            .await
            .expect("answered")
    }

    /// A forward with the certificate chain its client presented to the
    /// forwarding broker, checked here when this broker binds subjects.
    pub(crate) async fn apply_certified(&self, certified: ClientCertified) -> InternalMessage {
        let chain = Some(certified.client_chain.as_slice());
        match *certified.message {
            InternalMessage::ForwardPublish(publish) => self
                .apply_publish(publish, chain, &mut None)
                .await
                .expect("answered"),
            InternalMessage::ForwardCacheOp(op) => self.apply_cache(op, false, chain).await,
            InternalMessage::LeaseForwardCacheOp(op) => self.apply_cache(op, true, chain).await,
            // The decoder admits nothing else inside the envelope.
            other => error(
                other.correlation_id(),
                ErrorCode::Malformed,
                format!("{:?} carries no client certificate", other.kind()),
            ),
        }
    }

    async fn apply_publish(
        &self,
        publish: ForwardPublish,
        client_chain: Option<&[Bytes]>,
        answer: &mut Option<PeerAnswer>,
    ) -> Option<InternalMessage> {
        let correlation_id = publish.correlation_id;
        let key = ShardKey {
            tenant_id: publish.shard.tenant_id.clone(),
            namespace: publish.shard.namespace.clone(),
            stream: publish.shard.stream.clone(),
            shard: publish.shard.shard,
            kind: ShardKind::Stream,
        };

        let on_raft = match self.check_ownership(correlation_id, &key, &publish.shard) {
            Ok(on_raft) => on_raft,
            Err(denial) => return Some(denial.into_publish_answer(correlation_id)),
        };

        let resource = stream_resource(
            &TenantId::new(&key.tenant_id),
            &Namespace::new(&key.namespace),
            &StreamName::new(&key.stream),
        );
        // The publisher recorded here is the one this broker verified, not
        // anything the forwarding broker says.
        let publisher = match self
            .authorize(
                &publish.credential,
                client_chain,
                &key.tenant_id,
                Action::StreamPublish,
                &resource,
                |matcher| matcher.allows(Action::StreamPublish, &resource),
            )
            .await
        {
            Ok(ctx) => ctx.publisher,
            // A sequenced forward's sender tells its device the answer
            // outright, so a token that could not be checked right now is not
            // reported as refused. Older senders get what they always got.
            Err(Denied {
                detail,
                unchecked: true,
            }) if publish.producer.is_some() => {
                metrics::record_served(metrics::OUTCOME_REFUSED);
                return Some(error(correlation_id, ErrorCode::Unavailable, detail));
            }
            Err(Denied { detail, .. }) => {
                metrics::record_served(metrics::OUTCOME_UNAUTHORIZED);
                return Some(error(correlation_id, ErrorCode::Unauthorized, detail));
            }
        };

        let handle = match self
            .broker
            .resolve_stream_handle(&key.tenant_id, &key.namespace, &key.stream, key.shard)
            .await
        {
            Ok(handle) => handle,
            Err(err) => {
                metrics::record_served(metrics::OUTCOME_REFUSED);
                return Some(error(
                    correlation_id,
                    ErrorCode::Unavailable,
                    err.to_string(),
                ));
            }
        };
        // The stream registered here can be ahead of the routes and the
        // groups. The fanout below is through this very handle, so it
        // reaches only the subscribers of the stream the requester named.
        if let Some(denial) = other_incarnation(&key, &publish.shard, handle.incarnation()) {
            return Some(denial.into_publish_answer(correlation_id));
        }

        if let Some(raft) = on_raft {
            if let Some(answer) = answer.take() {
                self.apply_on_raft_answering(&raft, &handle, publish, publisher, answer)
                    .await;
                return None;
            }
            return Some(self.apply_on_raft(&raft, &handle, publish, publisher).await);
        }
        // Off Raft a batch takes one sequence, so records that each take one
        // are refused before anything is written, and the requester sends
        // them one by one.
        if publish.producer.is_some_and(|producer| producer.per_record)
            && publish.payloads.len() > 1
        {
            metrics::record_served(metrics::OUTCOME_REFUSED);
            let detail = "records that each take a sequence are taken only on Raft";
            return Some(error(
                correlation_id,
                ErrorCode::UnsupportedKind,
                detail.to_string(),
            ));
        }
        // The Raft engine's memory group is the gate for an in-memory shard.
        if let Err(refused) = fence::enter(Some(&self.ingress), Some(&key)) {
            return Some(
                self.fenced(correlation_id, &key, &publish.shard, refused)
                    .await
                    .into_publish_answer(correlation_id),
            );
        }
        // Held through the fanout and asked before the answer, for an
        // in-memory stream.
        let mut turn = None;
        if !handle.is_durable() {
            match self
                .engine
                .write_in_memory(
                    Some(&key),
                    publish.shard.generation,
                    publish
                        .shard
                        .incarnation
                        .is_none()
                        .then_some(handle.incarnation()),
                    &publish.payloads,
                    publish.headers.as_deref(),
                )
                .await
            {
                Ok(written) => {
                    // The group can have been replaced since the ownership
                    // check. Nothing reads its log, and nothing was fanned
                    // out yet, so refused here nothing is written.
                    if publish.shard.incarnation.is_some() {
                        let denial = match self.engine.memory_incarnation(&key) {
                            Some(held) => other_incarnation(&key, &publish.shard, held),
                            None => Some(
                                self.fenced(
                                    correlation_id,
                                    &key,
                                    &publish.shard,
                                    Fenced::NotServing,
                                )
                                .await,
                            ),
                        };
                        if let Some(denial) = denial {
                            return Some(denial.into_publish_answer(correlation_id));
                        }
                    }
                    turn = Some(written);
                }
                Err(err) => {
                    metrics::record_served(metrics::OUTCOME_REFUSED);
                    return Some(match err {
                        // Nothing written: refused as the fence refuses.
                        CommitError::NotAppended { .. } => self
                            .fenced(correlation_id, &key, &publish.shard, Fenced::NotServing)
                            .await
                            .into_publish_answer(correlation_id),
                        _ => error(correlation_id, ErrorCode::LeadershipLost, err.to_string()),
                    });
                }
            }
        }
        let published = match publish.producer {
            // A re-send of a batch this log already holds is answered with the
            // held batch's offsets, and still waits for the quorum below: the
            // first attempt may not have reached a majority yet.
            Some(producer) => {
                self.apply_sequenced(&handle, &publish, producer, publisher)
                    .await
            }
            None => {
                self.broker
                    .publish_batch_with_outcome(
                        &handle,
                        &publish.payloads,
                        publisher.as_ref(),
                        publish.headers.as_deref(),
                    )
                    .await
            }
        };
        Some(match published {
            Ok(outcome) => {
                // The same wait the direct publish path makes. A forwarded
                // publish is still a publish to this stream, and the client on
                // the other end of the forward asked for the stream's guarantee,
                // not for whichever one this path happened to provide.
                if let Err(err) = self
                    .engine
                    .check_acknowledgeable(&handle, Some(&key), &outcome)
                {
                    metrics::record_served(metrics::OUTCOME_ERROR);
                    // A sequenced forward can be sent again to whoever leads
                    // now, so it is told the leadership moved rather than that
                    // the write failed.
                    let deposed = matches!(
                        err.downcast_ref::<felix_replication::engine::CommitError>(),
                        Some(
                            felix_replication::engine::CommitError::LeadershipLost { .. }
                                | felix_replication::engine::CommitError::NotAppended { .. }
                        )
                    );
                    let code = if deposed && publish.producer.is_some() {
                        ErrorCode::LeadershipLost
                    } else {
                        ErrorCode::StorageFailed
                    };
                    return Some(error(correlation_id, code, err.to_string()));
                }
                // The lease lapsed after the claim: a successor may own the
                // shard without this write, so its outcome is unknown.
                let answerable = match &turn {
                    Some(turn) => turn.answer_lease(),
                    None => self.ingress.answer_lease(),
                };
                drop(turn);
                if let Err(err) = answerable {
                    metrics::record_served(metrics::OUTCOME_ERROR);
                    let code = if publish.producer.is_some() {
                        ErrorCode::LeadershipLost
                    } else {
                        ErrorCode::StorageFailed
                    };
                    return Some(error(correlation_id, code, err.to_string()));
                }
                metrics::record_served(metrics::OUTCOME_OK);
                InternalMessage::ForwardPublishOk(ForwardPublishOk::new(
                    correlation_id,
                    outcome.offsets,
                ))
            }
            // The ingress broker saw the finalize before this one did. Nothing
            // was written; it answers the client with `feature_not_enabled`.
            Err(err @ felix_broker::BrokerError::RecordHeadersNotEnabled { .. }) => {
                metrics::record_served(metrics::OUTCOME_REFUSED);
                error(correlation_id, ErrorCode::UnsupportedKind, err.to_string())
            }
            // Deleted since the handle was taken. Checked before anything is
            // fanned out, so the requester may try again.
            Err(err @ felix_broker::BrokerError::StreamHandleInactive(_)) => {
                metrics::record_served(metrics::OUTCOME_REFUSED);
                error(correlation_id, ErrorCode::Unavailable, err.to_string())
            }
            Err(err) => {
                // The owner accepted the request and the write failed. Distinct
                // from a refusal: the requester must not retry, because this
                // broker did try.
                metrics::record_served(metrics::OUTCOME_ERROR);
                error(correlation_id, ErrorCode::StorageFailed, err.to_string())
            }
        })
    }

    /// Propose a forwarded batch to `raft`, the shard's group the ownership
    /// check passed, and answer at its commit. The requester's generation is
    /// the term it saw; the batch is written at the term served here now.
    ///
    /// The group is not looked up again: one closed since refuses, so the
    /// batch never lands in the group of a stream created again meanwhile.
    async fn apply_on_raft(
        &self,
        raft: &RaftShard,
        handle: &felix_broker::StreamHandle,
        publish: ForwardPublish,
        publisher: Option<bytes::Bytes>,
    ) -> InternalMessage {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.apply_on_raft_answering(
            raft,
            handle,
            publish,
            publisher,
            PeerAnswer::callback(move |response| {
                let _ = tx.send(response);
            }),
        )
        .await;
        rx.await.expect("apply_on_raft always sends an answer")
    }

    async fn apply_on_raft_answering(
        &self,
        raft: &RaftShard,
        handle: &felix_broker::StreamHandle,
        publish: ForwardPublish,
        publisher: Option<bytes::Bytes>,
        answer: PeerAnswer,
    ) {
        let correlation_id = publish.correlation_id;
        let attribution = felix_broker::Attribution {
            publisher,
            headers: publish.headers,
        };
        let Some(term) = raft.open_term() else {
            metrics::record_served(metrics::OUTCOME_REFUSED);
            let detail = "this broker stopped leading the shard's Raft group";
            answer
                .send(error(
                    correlation_id,
                    ErrorCode::Unavailable,
                    detail.to_string(),
                ))
                .await;
            return;
        };
        let sequenced = publish.producer.is_some();
        let write = match publish.producer {
            Some(producer) => {
                let turn = self
                    .broker
                    .producer_turn(handle, producer.producer_id)
                    .await;
                let reuse = SequenceReuse::Refuse;
                if producer.per_record {
                    ShardWrite::IdempotentRecords {
                        turn,
                        first_sequence: producer.sequence,
                        reuse,
                        payloads: publish.payloads,
                        attribution,
                    }
                } else {
                    ShardWrite::Idempotent {
                        turn,
                        sequence: producer.sequence,
                        reuse,
                        payloads: publish.payloads,
                        attribution,
                    }
                }
            }
            None => ShardWrite::Plain {
                payloads: publish.payloads,
                attribution,
            },
        };
        let at = WriteAt {
            broker: &self.broker,
            handle,
            term,
            timeout: self.quorum_timeout,
        };
        let storage_codes = self.storage_codes();
        match raft.write(at, write) {
            Ok(proposed) => {
                proposed
                    .complete_then_async(|written| async move {
                        answer
                            .send(raft_publish_answer(
                                correlation_id,
                                sequenced,
                                storage_codes,
                                written,
                            ))
                            .await;
                    })
                    .await;
            }
            Err(refused) => {
                answer
                    .send(raft_publish_answer(
                        correlation_id,
                        sequenced,
                        storage_codes,
                        Err(refused),
                    ))
                    .await;
            }
        }
    }

    /// Write a forwarded batch as its producer's idempotent batch.
    async fn apply_sequenced(
        &self,
        handle: &felix_broker::StreamHandle,
        publish: &ForwardPublish,
        producer: ForwardProducer,
        publisher: Option<bytes::Bytes>,
    ) -> felix_broker::Result<felix_broker::PublishOutcome> {
        let claimed = self
            .broker
            .claim_batch_idempotent(
                handle,
                producer.producer_id,
                producer.sequence,
                &publish.payloads,
                SequenceReuse::Refuse,
                publisher.as_ref(),
                publish.headers.as_deref(),
            )
            .await?;
        Ok(self.broker.complete_idempotent(claimed).await?.outcome)
    }

    /// Serve a cache operation forwarded here because this broker owns the
    /// key's shard.
    ///
    /// The same ownership gates as a forwarded publish, for the same reason: a
    /// broker that served a cache key it no longer owns is the divergence this
    /// whole path exists to prevent.
    pub(crate) async fn apply_cache_op(&self, op: ForwardCacheOp) -> InternalMessage {
        self.apply_cache(op, false, None).await
    }

    /// A conditional put that also mints a lease token if it applies, the way
    /// a client connected here would get one.
    pub(crate) async fn apply_lease_cache_op(&self, op: ForwardCacheOp) -> InternalMessage {
        self.apply_cache(op, true, None).await
    }

    async fn apply_cache(
        &self,
        op: ForwardCacheOp,
        lease: bool,
        client_chain: Option<&[Bytes]>,
    ) -> InternalMessage {
        let correlation_id = op.correlation_id;
        let key = ShardKey {
            tenant_id: op.shard.tenant_id.clone(),
            namespace: op.shard.namespace.clone(),
            stream: op.shard.stream.clone(),
            shard: op.shard.shard,
            kind: ShardKind::Cache,
        };

        let on_raft = match self.check_ownership(correlation_id, &key, &op.shard) {
            Ok(on_raft) => on_raft,
            Err(denial) => return denial.into_cache_answer(correlation_id),
        };

        let action = match op.op {
            CacheOpKind::Get | CacheOpKind::CounterGet => Action::CacheRead,
            CacheOpKind::Put | CacheOpKind::Delete | CacheOpKind::CounterAdd => Action::CacheWrite,
        };
        // Re-checked with the key, so an origin that checked only the cache
        // cannot widen a key grant here.
        let (tenant, namespace, cache) = (
            TenantId::new(&key.tenant_id),
            Namespace::new(&key.namespace),
            CacheScope::new(&key.stream),
        );
        let resource = format!(
            "{} key {:?}",
            cache_resource(&tenant, &namespace, &cache),
            op.key
        );
        let caller = match self
            .authorize(
                &op.credential,
                client_chain,
                &key.tenant_id,
                action,
                &resource,
                |matcher| {
                    matcher.allows_cache_keys(
                        action,
                        &tenant,
                        &namespace,
                        &cache,
                        CacheKeys::Key(&op.key),
                    )
                },
            )
            .await
        {
            Ok(caller) => caller,
            Err(Denied { detail, .. }) => {
                metrics::record_served(metrics::OUTCOME_UNAUTHORIZED);
                return InternalMessage::ForwardCacheError(ForwardCacheError {
                    correlation_id,
                    code: ErrorCode::Unauthorized,
                    detail,
                });
            }
        };
        // Planned from the credential the owner verified itself, before the
        // write, so a refused mint writes nothing.
        let mint = if lease {
            match self.lease_mint(&op, &caller, &key) {
                Ok(mint) => Some(mint),
                Err((code, detail)) => {
                    metrics::record_served(metrics::OUTCOME_UNAUTHORIZED);
                    return InternalMessage::ForwardCacheError(ForwardCacheError {
                        correlation_id,
                        code,
                        detail,
                    });
                }
            }
        } else {
            None
        };
        // Taken before the write, as on the local path.
        let entry_expires_at = (op.ttl_ms > 0).then(|| {
            felix_common::clock::system_time() + std::time::Duration::from_millis(op.ttl_ms)
        });
        if let Some(raft) = on_raft {
            return self
                .apply_cache_on_raft(&raft, op, &key, mint, entry_expires_at)
                .await;
        }
        // A Raft broker keeps every cache shard on a group. With no member
        // open here yet the hybrid stores must not take it; the requester
        // retries (its client sees the shard as not ready).
        if self.engine.runs_raft() {
            metrics::record_served(metrics::OUTCOME_REFUSED);
            return InternalMessage::ForwardCacheError(ForwardCacheError {
                correlation_id,
                code: ErrorCode::Unavailable,
                detail: format!(
                    "the Raft group of {}/{}/{} shard {} is not open on this broker yet",
                    key.tenant_id, key.namespace, key.stream, key.shard
                ),
            });
        }

        // A read follows the lease as a write does: another broker may be
        // leading the shard by now, with writes this one never saw.
        if matches!(op.op, CacheOpKind::Get | CacheOpKind::CounterGet)
            && !self.ingress.lease_valid()
        {
            crate::cluster::lease::metrics::record_refusal(
                crate::cluster::lease::metrics::BOUNDARY_READ,
            );
            return self
                .fenced(correlation_id, &key, &op.shard, Fenced::LeaseLapsed)
                .await
                .into_cache_answer(correlation_id);
        }

        let cache = self.broker.cache();
        let writes = matches!(op.op, CacheOpKind::Put | CacheOpKind::Delete);
        // Safe to enter here only because the `runs_raft` refusal above stops a Raft shard.
        if writes && let Err(refused) = fence::enter(Some(&self.ingress), Some(&key)) {
            return self
                .fenced(correlation_id, &key, &op.shard, refused)
                .await
                .into_cache_answer(correlation_id);
        }
        let answered = match (op.op, op.condition) {
            (CacheOpKind::Put, None) => {
                let ttl = (op.ttl_ms > 0).then(|| std::time::Duration::from_millis(op.ttl_ms));
                cache
                    .put(
                        &key.tenant_id,
                        &key.namespace,
                        &key.stream,
                        key.shard,
                        &op.key,
                        op.value,
                        ttl,
                    )
                    .await
                    .map(|()| (None, None))
            }
            (CacheOpKind::Get, None) => cache
                .get(
                    &key.tenant_id,
                    &key.namespace,
                    &key.stream,
                    key.shard,
                    &op.key,
                )
                .await
                .map(|value| (value, None)),
            (CacheOpKind::Delete, None) => cache
                .delete(
                    &key.tenant_id,
                    &key.namespace,
                    &key.stream,
                    key.shard,
                    &op.key,
                )
                .await
                .map(|value| (value, None)),
            (
                CacheOpKind::Put,
                Some(
                    condition @ (ForwardCacheCondition::Absent | ForwardCacheCondition::Version(_)),
                ),
            ) => {
                let ttl = (op.ttl_ms > 0).then(|| std::time::Duration::from_millis(op.ttl_ms));
                let condition = match condition {
                    ForwardCacheCondition::Version(version) => {
                        felix_storage::CacheCondition::Version(version)
                    }
                    _ => felix_storage::CacheCondition::Absent,
                };
                cache
                    .put_if(
                        &key.tenant_id,
                        &key.namespace,
                        &key.stream,
                        key.shard,
                        &op.key,
                        op.value,
                        ttl,
                        condition,
                    )
                    .await
                    .map(|written| (None, Some(outcome(written))))
            }
            (CacheOpKind::Delete, Some(ForwardCacheCondition::Version(version))) => cache
                .delete_if(
                    &key.tenant_id,
                    &key.namespace,
                    &key.stream,
                    key.shard,
                    &op.key,
                    version,
                )
                .await
                .map(|written| (None, Some(outcome(written)))),
            (CacheOpKind::Get, Some(ForwardCacheCondition::Unconditional)) => cache
                .get_versioned(
                    &key.tenant_id,
                    &key.namespace,
                    &key.stream,
                    key.shard,
                    &op.key,
                )
                .await
                .map(|found| {
                    let version = found.as_ref().map(|found| found.version);
                    (
                        found.map(|found| found.value),
                        Some(ForwardCacheOutcome {
                            applied: true,
                            version,
                        }),
                    )
                }),
            (CacheOpKind::CounterAdd | CacheOpKind::CounterGet, None) => {
                return self.apply_counter_op(op, &key).await;
            }
            (kind, Some(condition)) => {
                metrics::record_served(metrics::OUTCOME_ERROR);
                return InternalMessage::ForwardCacheError(ForwardCacheError {
                    correlation_id,
                    code: ErrorCode::Malformed,
                    detail: format!("{kind:?} cannot carry {condition:?}"),
                });
            }
        };
        // Refused by the store: never answered as a success.
        let (value, outcome) = match answered {
            Ok(answered) => answered,
            Err(err) => {
                metrics::record_served(metrics::OUTCOME_ERROR);
                return InternalMessage::ForwardCacheError(ForwardCacheError {
                    correlation_id,
                    code: if writes {
                        ErrorCode::StorageFailed
                    } else {
                        ErrorCode::Unavailable
                    },
                    detail: err.to_string(),
                });
            }
        };
        // The write is in the store, but a successor may own the shard by now
        // without it: the outcome is unknown, as on Raft.
        if writes && let Err(err) = self.ingress.answer_lease() {
            metrics::record_served(metrics::OUTCOME_ERROR);
            return cache_error(correlation_id, ErrorCode::LeadershipLost, err.to_string());
        }

        metrics::record_served(metrics::OUTCOME_OK);
        if let (Some(mint), Some(outcome)) = (mint, outcome) {
            let lease = match outcome {
                ForwardCacheOutcome {
                    applied: true,
                    version: Some(version),
                } => mint.mint(version, entry_expires_at),
                _ => ForwardLease::NotMinted,
            };
            return InternalMessage::LeaseForwardCacheOk(LeaseForwardCacheOk {
                correlation_id,
                outcome,
                lease,
            });
        }
        InternalMessage::ForwardCacheOk(ForwardCacheOk {
            correlation_id,
            value,
            outcome,
        })
    }

    /// A forwarded cache or counter op on `raft`, the shard's group the
    /// ownership check passed, proposed at the term led now and to no other
    /// group, as a forwarded publish is.
    async fn apply_cache_on_raft(
        &self,
        raft: &RaftShard,
        op: ForwardCacheOp,
        key: &ShardKey,
        mint: Option<LeaseMint>,
        entry_expires_at: Option<std::time::SystemTime>,
    ) -> InternalMessage {
        use crate::serving::cache_routing::raft;
        let correlation_id = op.correlation_id;
        let request = match raft_request(&op) {
            Ok(request) => request,
            Err(detail) => {
                metrics::record_served(metrics::OUTCOME_ERROR);
                return cache_error(correlation_id, ErrorCode::Malformed, detail);
            }
        };
        let writes = !matches!(
            request,
            CacheRequest::Get | CacheRequest::GetVersioned | CacheRequest::CounterGet
        );
        let Some(term) = raft.open_term() else {
            metrics::record_served(metrics::OUTCOME_REFUSED);
            let detail = "this broker stopped leading the shard's Raft group";
            return cache_error(correlation_id, ErrorCode::Unavailable, detail.to_string());
        };
        let applied = raft::apply_to(
            self.engine.storage_guard(),
            raft.group(),
            key,
            term,
            &op.key,
            &request,
            self.quorum_timeout,
        )
        .await;
        let answered = match applied {
            Ok(answered) => answered,
            Err(not_served) => {
                let code = raft_cache_code(&not_served, writes, self.storage_codes());
                let refused = matches!(
                    code,
                    ErrorCode::CacheFull
                        | ErrorCode::TooLarge
                        | ErrorCode::StorageQuota
                        | ErrorCode::DiskLow
                );
                metrics::record_served(if code.is_retryable() || refused {
                    metrics::OUTCOME_REFUSED
                } else {
                    metrics::OUTCOME_ERROR
                });
                return cache_error(correlation_id, code, not_served.to_string());
            }
        };
        metrics::record_served(metrics::OUTCOME_OK);
        if let (Some(mint), Some(outcome)) = (mint, answered.outcome) {
            let lease = match outcome {
                ForwardCacheOutcome {
                    applied: true,
                    version: Some(version),
                } => mint.mint(version, entry_expires_at),
                _ => ForwardLease::NotMinted,
            };
            return InternalMessage::LeaseForwardCacheOk(LeaseForwardCacheOk {
                correlation_id,
                outcome,
                lease,
            });
        }
        let value = match request {
            CacheRequest::CounterAdd { .. } | CacheRequest::CounterGet => {
                answered.sum.map(felix_storage::counter_log::encode_sum)
            }
            _ => answered.value,
        };
        InternalMessage::ForwardCacheOk(ForwardCacheOk {
            correlation_id,
            value,
            outcome: answered.outcome,
        })
    }

    /// Whether every peer can decode the codes of a storage refusal.
    fn storage_codes(&self) -> bool {
        self.engine
            .fleet_supports(felix_common::fleet::STORAGE_REFUSALS)
    }

    /// What a lease token would grant the caller of `op`, or the refusal.
    fn lease_mint(
        &self,
        op: &ForwardCacheOp,
        caller: &AuthContext,
        key: &ShardKey,
    ) -> Result<LeaseMint, (ErrorCode, String)> {
        if !matches!(
            (op.op, op.condition),
            (
                CacheOpKind::Put,
                Some(ForwardCacheCondition::Absent | ForwardCacheCondition::Version(_))
            )
        ) {
            return Err((
                ErrorCode::Malformed,
                "only a conditional put mints a lease token".to_string(),
            ));
        }
        let tokens = self.auth.lease_tokens().ok_or_else(|| {
            (
                ErrorCode::Unauthorized,
                "this broker does not mint lease tokens".to_string(),
            )
        })?;
        LeaseMint::plan(tokens, caller, &key.namespace, &key.stream, &op.key)
            .map_err(|refusal| (ErrorCode::Unauthorized, refusal.to_string()))
    }

    /// Whether the client behind a forward may perform `action` on `resource`,
    /// by `allowed` over its verified grants. `action` and `resource` only
    /// name the request in a refusal.
    ///
    /// The forwarder already asked this; the answer is not trusted because the
    /// owner cannot tell an honest forwarder from anything else that can reach
    /// its port. `Err` is the detail for an `Unauthorized` refusal. The token
    /// never appears in it.
    ///
    /// `client_chain` is the certificate chain the client presented to the
    /// forwarder. A broker that binds token subjects checks it here as its
    /// own listeners would, and refuses a forward without one.
    async fn authorize(
        &self,
        credential: &str,
        client_chain: Option<&[Bytes]>,
        tenant_id: &str,
        action: Action,
        resource: &str,
        allowed: impl FnOnce(&PermissionMatcher) -> bool,
    ) -> Result<AuthContext, Denied> {
        if credential.is_empty() {
            return Err(Denied::refused(
                "forwarded with no credential: the forwarding broker predates credentialed \
                 forwards, or stripped it"
                    .to_string(),
            ));
        }
        let ctx = self
            .auth
            .authenticate_forwarded(tenant_id, credential, client_chain)
            .await
            .map_err(|err| Denied {
                // Anything but a verdict on the token itself, such as the
                // tenant's keys being unreachable.
                unchecked: !(err.is::<felix_authz::AuthzError>()
                    || err.is::<crate::serving::auth::CredentialRefused>()
                    || err.is::<crate::serving::revocation::Revoked>()),
                detail: format!("the publisher's credential was refused: {err}"),
            })?;
        if ctx.tenant_id() != tenant_id || !allowed(ctx.matcher()) {
            return Err(Denied::refused(format!(
                "the publisher's credential does not allow {action:?} on {resource}"
            )));
        }
        Ok(ctx)
    }

    /// Every check a forwarded request must pass before it touches storage.
    ///
    /// Shared by the publish and cache paths deliberately. These gates are the
    /// whole reason forwarding is safe — ownership, readiness, and an exact
    /// generation match — and two copies of them would eventually disagree
    /// about which writes a broker may accept.
    ///
    /// `Ok` means this broker owns `key`, at the claimed incarnation when the
    /// requester named one, and holds the Raft group that runs it here, if
    /// one does: the caller serves the request through that group and no
    /// other. With no group it owns it at exactly the claimed generation.
    /// `Err` is why it does not, for the caller to answer in its own shape.
    fn check_ownership(
        &self,
        correlation_id: u64,
        key: &ShardKey,
        claimed: &ShardRef,
    ) -> Result<Option<RaftShard>, Denial> {
        let claimed_generation = claimed.generation;
        match self.ingress.dispatch(key) {
            Dispatch::Local { .. } => {
                // The requester's generation is the term it saw, and the
                // write is proposed at the one led now, so on Raft only the
                // incarnation is compared: a group created again under the
                // same name has terms of its own.
                if let Some(raft) = self.engine.raft_shard(key) {
                    return match other_incarnation(key, claimed, raft.incarnation()) {
                        Some(denial) => Err(denial),
                        None => Ok(Some(raft)),
                    };
                }
            }
            Dispatch::Forward {
                node_id,
                advertise_addr,
                generation,
                ..
            } => {
                // The shard moved on. Answering `NotLeader` rather than
                // forwarding again is deliberate: a chain of brokers each
                // relaying to the next would make one request's latency and
                // failure modes unbounded. The requester decides.
                metrics::record_served(metrics::OUTCOME_NOT_LEADER);
                return Err(Denial::Answer(Box::new(InternalMessage::NotLeader(
                    NotLeader {
                        correlation_id,
                        node_id,
                        advertise_addr: advertise_addr.to_string(),
                        generation,
                    },
                ))));
            }
            Dispatch::Unavailable(reason) => {
                metrics::record_served(metrics::OUTCOME_REFUSED);
                return Err(Denial::Refused {
                    code: ErrorCode::Unavailable,
                    detail: reason.to_string(),
                });
            }
        }

        // Local, but at which generation? `dispatch` already required local
        // readiness to match the router, so this reads the same number it
        // agreed on. The incarnation comes from the same snapshot.
        let router_key = crate::shards::routing::to_router_key(key);
        let routes = self.router.routes();
        let ours = match self.router.resolve_with(&routes, &router_key) {
            Resolution::Local { generation } => generation,
            // Between the dispatch above and here the view changed. Refusing is
            // the only safe answer; the requester retries and gets a definite
            // one.
            _ => {
                metrics::record_served(metrics::OUTCOME_REFUSED);
                return Err(Denial::Refused {
                    code: ErrorCode::Unavailable,
                    detail: "ownership changed while the request was being served".to_string(),
                });
            }
        };

        // Checked before the generation: two incarnations' generations are
        // unrelated numbers.
        let held = routes
            .table()
            .get(&router_key)
            .map_or(0, |route| route.incarnation);
        if let Some(denial) = other_incarnation(key, claimed, held) {
            return Err(denial);
        }

        if claimed_generation != ours {
            metrics::record_served(metrics::OUTCOME_REFUSED);
            return Err(if claimed_generation > ours {
                // The requester has seen a newer assignment than this broker.
                // Accepting would be writing a shard we may already have lost.
                Denial::Refused {
                    code: ErrorCode::StaleRoute,
                    detail: format!(
                        "this broker is at generation {ours}, the requester at {claimed_generation}"
                    ),
                }
            } else {
                Denial::Answer(Box::new(InternalMessage::NotLeader(NotLeader {
                    correlation_id,
                    node_id: self.router.local_node_id().to_string(),
                    advertise_addr: self.advertise_addr.clone(),
                    generation: ours,
                })))
            });
        }

        Ok(None)
    }

    /// A write that passed the ownership check and was then refused by the
    /// fence: the shard stopped serving here while the request was on its way
    /// in. Checked once more so a requester whose routes are behind is sent to
    /// the new owner; otherwise refused, and the requester retries.
    async fn fenced(
        &self,
        correlation_id: u64,
        key: &ShardKey,
        claimed: &ShardRef,
        refused: Fenced,
    ) -> Denial {
        // A lapsed lease is not a move, and this broker must not name itself
        // the owner while it lasts.
        if refused == Fenced::LeaseLapsed {
            metrics::record_served(metrics::OUTCOME_REFUSED);
            return Denial::Refused {
                code: ErrorCode::Unavailable,
                detail: refused.to_string(),
            };
        }
        if let Err(denial) = self.check_ownership(correlation_id, key, claimed) {
            return denial;
        }
        metrics::record_served(metrics::OUTCOME_REFUSED);
        Denial::Refused {
            code: ErrorCode::Unavailable,
            detail: refused.to_string(),
        }
    }

    /// The counter half of a forwarded cache op: the delta and the sum both
    /// ride the envelope's value bytes as eight big-endian bytes.
    async fn apply_counter_op(&self, op: ForwardCacheOp, key: &ShardKey) -> InternalMessage {
        let correlation_id = op.correlation_id;
        let Some(counters) = self.broker.counters() else {
            // Refused rather than answered empty: a requester told a counter
            // does not exist, when the truth is this broker cannot count,
            // would trust an answer nothing stands behind.
            return InternalMessage::ForwardCacheError(ForwardCacheError {
                correlation_id,
                code: ErrorCode::Unavailable,
                detail: "this broker has no durable storage for counters".to_string(),
            });
        };
        let served = match op.op {
            CacheOpKind::CounterAdd => {
                let delta = match felix_storage::counter_log::decode_sum(&op.value) {
                    Ok(delta) => delta,
                    Err(err) => {
                        return InternalMessage::ForwardCacheError(ForwardCacheError {
                            correlation_id,
                            code: ErrorCode::Malformed,
                            detail: err.to_string(),
                        });
                    }
                };
                // Safe to enter here only because of the `runs_raft` refusal in `apply_cache`.
                if let Err(refused) = fence::enter(Some(&self.ingress), Some(key)) {
                    return self
                        .fenced(correlation_id, key, &op.shard, refused)
                        .await
                        .into_cache_answer(correlation_id);
                }
                let added = counters
                    .add(
                        &key.tenant_id,
                        &key.namespace,
                        &key.stream,
                        key.shard,
                        &op.key,
                        delta,
                    )
                    .await;
                match added {
                    Ok(_) if let Err(err) = self.ingress.answer_lease() => {
                        Err((ErrorCode::LeadershipLost, err.to_string()))
                    }
                    Ok((sum, _)) => Ok(Some(sum)),
                    Err(err) => Err((ErrorCode::Unavailable, err.to_string())),
                }
            }
            _ => counters
                .get(
                    &key.tenant_id,
                    &key.namespace,
                    &key.stream,
                    key.shard,
                    &op.key,
                )
                .await
                .map_err(|err| (ErrorCode::Unavailable, err.to_string())),
        };
        match served {
            Ok(sum) => {
                metrics::record_served(metrics::OUTCOME_OK);
                InternalMessage::ForwardCacheOk(ForwardCacheOk {
                    correlation_id,
                    value: sum.map(felix_storage::counter_log::encode_sum),
                    outcome: None,
                })
            }
            Err((code, detail)) => InternalMessage::ForwardCacheError(ForwardCacheError {
                correlation_id,
                code,
                detail,
            }),
        }
    }
}

#[async_trait]
impl PeerRequestHandler for ForwardingHandler {
    async fn handle(&self, request: InternalMessage) -> InternalMessage {
        match request {
            InternalMessage::ForwardPublish(publish) => self.apply(publish).await,
            InternalMessage::ForwardCacheOp(op) => self.apply_cache_op(op).await,
            InternalMessage::LeaseForwardCacheOp(op) => self.apply_lease_cache_op(op).await,
            InternalMessage::ClientCertified(certified) => self.apply_certified(certified).await,
            // Responses have no business arriving as requests, and a broker that
            // answered one would be inventing a request that was never made.
            other => error(
                other.correlation_id(),
                ErrorCode::Malformed,
                format!("{:?} is not a request", other.kind()),
            ),
        }
    }

    async fn handle_from_answering(
        &self,
        _peer: Option<Arc<str>>,
        _caller: felix_wire::internal::PeerCapabilities,
        request: InternalMessage,
        answer: PeerAnswer,
    ) {
        let mut answer = Some(answer);
        let response = match request {
            InternalMessage::ForwardPublish(publish) => {
                self.apply_publish(publish, None, &mut answer).await
            }
            InternalMessage::ClientCertified(certified) => {
                let chain = certified.client_chain;
                match *certified.message {
                    InternalMessage::ForwardPublish(publish) => {
                        self.apply_publish(publish, Some(chain.as_slice()), &mut answer)
                            .await
                    }
                    InternalMessage::ForwardCacheOp(op) => {
                        Some(self.apply_cache(op, false, Some(chain.as_slice())).await)
                    }
                    InternalMessage::LeaseForwardCacheOp(op) => {
                        Some(self.apply_cache(op, true, Some(chain.as_slice())).await)
                    }
                    other => Some(error(
                        other.correlation_id(),
                        ErrorCode::Malformed,
                        format!("{:?} carries no client certificate", other.kind()),
                    )),
                }
            }
            other => Some(self.handle(other).await),
        };
        if let (Some(response), Some(answer)) = (response, answer.take()) {
            answer.send(response).await;
        }
    }
}

fn raft_publish_answer(
    correlation_id: u64,
    sequenced: bool,
    storage_codes: bool,
    written: Result<crate::shards::write::Written, crate::shards::write::WriteFailure>,
) -> InternalMessage {
    match written {
        Ok(written) => {
            metrics::record_served(metrics::OUTCOME_OK);
            InternalMessage::ForwardPublishOk(ForwardPublishOk::new(
                correlation_id,
                written.offsets,
            ))
        }
        Err(failed) => {
            let code = failed.peer_code(sequenced, storage_codes);
            metrics::record_served(match code {
                // Nothing was written, so the requester may send it again.
                ErrorCode::Unavailable
                | ErrorCode::UnsupportedKind
                | ErrorCode::StorageQuota
                | ErrorCode::DiskLow => metrics::OUTCOME_REFUSED,
                _ => metrics::OUTCOME_ERROR,
            });
            error(correlation_id, code, failed.to_string())
        }
    }
}

/// Why a forwarded request's credential was not accepted. The detail never
/// holds the token.
struct Denied {
    detail: String,
    /// The token could not be checked, rather than being refused.
    unchecked: bool,
}

impl Denied {
    fn refused(detail: String) -> Self {
        Self {
            detail,
            unchecked: false,
        }
    }
}

/// Why a forwarded request is not this broker's to serve.
///
/// Kept abstract rather than pre-built, because the two forwarded paths answer
/// a refusal in different shapes: a requester matches on the message kind to
/// decide what happened, so a cache operation refused with a publish's error
/// type reads to it as a protocol violation rather than a refusal.
#[allow(clippy::large_enum_variant)] // Returned once and consumed at once.
enum Denial {
    /// Already complete. `NotLeader` is a routing answer and is the same
    /// message whichever path asked.
    Answer(Box<InternalMessage>),
    /// A refusal each path wraps in its own error kind.
    Refused { code: ErrorCode, detail: String },
}

/// The refusal for a request routed by another incarnation of the stream or
/// cache than `held`, the one served here. `None` for one that names it, or
/// names none: that requester predates the check, or routes a stream or
/// cache from before incarnations.
fn other_incarnation(key: &ShardKey, claimed: &ShardRef, held: u64) -> Option<Denial> {
    let sent = claimed.incarnation.filter(|sent| *sent != held)?;
    metrics::record_served(metrics::OUTCOME_REFUSED);
    let what = match key.kind {
        ShardKind::Stream => "stream",
        ShardKind::Cache => "cache",
    };
    Some(Denial::Refused {
        code: ErrorCode::StaleRoute,
        detail: format!(
            "this broker serves incarnation {held} of the {what}, the requester {sent}"
        ),
    })
}

impl Denial {
    fn into_publish_answer(self, correlation_id: u64) -> InternalMessage {
        match self {
            Self::Answer(message) => *message,
            Self::Refused { code, detail } => error(correlation_id, code, detail),
        }
    }

    fn into_cache_answer(self, correlation_id: u64) -> InternalMessage {
        match self {
            Self::Answer(message) => *message,
            Self::Refused { code, detail } => {
                InternalMessage::ForwardCacheError(ForwardCacheError {
                    correlation_id,
                    code,
                    detail,
                })
            }
        }
    }
}

fn error(correlation_id: u64, code: ErrorCode, detail: String) -> InternalMessage {
    InternalMessage::ForwardPublishError(ForwardPublishError {
        correlation_id,
        code,
        detail,
    })
}

fn cache_error(correlation_id: u64, code: ErrorCode, detail: String) -> InternalMessage {
    InternalMessage::ForwardCacheError(ForwardCacheError {
        correlation_id,
        code,
        detail,
    })
}

/// The code a Raft cache op that was not served is answered with.
///
/// A requester sends a retryable code again, so only a refusal made before
/// the log took the entry may carry one. A write handed to the log may still
/// commit: answered retryable, the re-send would apply it twice.
fn raft_cache_code(
    not_served: &crate::serving::cache_routing::raft::NotServed,
    writes: bool,
    storage_codes: bool,
) -> ErrorCode {
    use crate::serving::cache_routing::raft::NotServed;
    match not_served {
        NotServed::Storage(limit) if storage_codes => crate::shards::write::storage_code(*limit),
        // Asked again until the fleet knows the codes: nothing was written.
        NotServed::Storage(_) => ErrorCode::Unavailable,
        NotServed::Refused(_) | NotServed::Commit(CommitError::NotAppended { .. }) => {
            ErrorCode::Unavailable
        }
        // Refused before the append, and answered as a direct write is.
        NotServed::Commit(CommitError::TooLarge { .. } | CommitError::TooManyRecords { .. }) => {
            ErrorCode::TooLarge
        }
        NotServed::Full(_) => ErrorCode::CacheFull,
        // A read changed nothing and is only not available here.
        _ if !writes => ErrorCode::Unavailable,
        NotServed::Commit(CommitError::LeadershipLost { .. }) => ErrorCode::LeadershipLost,
        _ => ErrorCode::StorageFailed,
    }
}

/// A forwarded op as the request the requester built it from.
fn raft_request(op: &ForwardCacheOp) -> Result<CacheRequest, String> {
    let (value, ttl_ms) = (op.value.clone(), op.ttl_ms);
    Ok(match (op.op, op.condition) {
        (CacheOpKind::Put, None) => CacheRequest::Put { value, ttl_ms },
        (CacheOpKind::Put, Some(ForwardCacheCondition::Absent)) => CacheRequest::PutIf {
            value,
            ttl_ms,
            condition: felix_storage::CacheCondition::Absent,
        },
        (CacheOpKind::Put, Some(ForwardCacheCondition::Version(version))) => CacheRequest::PutIf {
            value,
            ttl_ms,
            condition: felix_storage::CacheCondition::Version(version),
        },
        (CacheOpKind::Get, None) => CacheRequest::Get,
        (CacheOpKind::Get, Some(ForwardCacheCondition::Unconditional)) => {
            CacheRequest::GetVersioned
        }
        (CacheOpKind::Delete, None) => CacheRequest::Delete,
        (CacheOpKind::Delete, Some(ForwardCacheCondition::Version(version))) => {
            CacheRequest::DeleteIf { version }
        }
        (CacheOpKind::CounterAdd, None) => CacheRequest::CounterAdd {
            delta: felix_storage::counter_log::decode_sum(&op.value)
                .map_err(|err| err.to_string())?,
        },
        (CacheOpKind::CounterGet, None) => CacheRequest::CounterGet,
        (kind, Some(condition)) => return Err(format!("{kind:?} cannot carry {condition:?}")),
    })
}

fn outcome(written: felix_storage::ConditionalWrite) -> ForwardCacheOutcome {
    ForwardCacheOutcome {
        applied: written.applied,
        version: written.version,
    }
}

#[cfg(test)]
mod tests;
