//! Publishing without a transport: resolve a target, then admit, append and
//! wait for the quorum.
//!
//! The publish worker writes through the same shard group the in-process
//! callers here do, so a simulated client and a QUIC one meet the same fence,
//! the same append ordering and the same quorum rules.

use std::time::Duration;

use bytes::Bytes;
use felix_broker::{Broker, PublishOutcome, StreamHandle};
use felix_replication::engine::CommitError;

use super::StreamHandleCache;
use super::route::{Authority, PublishRoute, publish_shard_at, resolve_route, shard_key_at};
use crate::cluster::lease::LeaseState;
use crate::serving::forward::ForwardTarget;
use crate::shards::ShardKey;
use crate::shards::lifecycle::fence;
use crate::shards::routing::{IngressRouter, StreamEngine};
use crate::shards::write::{ShardWrite, WriteAt};

/// A stream this broker serves, at the generation it was admitted under.
pub struct LocalTarget {
    pub handle: StreamHandle,
    /// `None` on a single-node broker, which has no replica set.
    pub shard: Option<ShardKey>,
    pub generation: u64,
}

/// Where a publish goes.
pub enum Resolution {
    /// This broker owns the shard.
    Local(LocalTarget),
    /// Another broker owns it; `owner.node_id` says which.
    Forward(ForwardTarget),
}

/// A publish refused before it reached the log.
#[derive(Debug, Clone)]
pub struct Refusal {
    pub code: felix_wire::ErrorCode,
    pub retry: felix_wire::RetryClass,
    pub message: String,
}

/// Why a publish did not return an offset.
#[derive(Debug)]
pub enum DirectPublishError {
    /// The fence refused the publish, or claiming its offsets failed, so no
    /// offset was consumed and it is safe to send again. A claim that failed
    /// on a disk write is the exception when the writer could not rewind
    /// the file either: bytes may remain. The simulator has no I/O faults, so
    /// it never sees that case.
    NotWritten(anyhow::Error),
    /// The batch was claimed, so it may be on disk and may yet reach a
    /// majority. A quorum timeout lands here, as do a flush failure and a lost
    /// leadership.
    OutcomeUnknown(anyhow::Error),
}

/// Resolve where a publish for `stream` goes, as the control stream does.
///
/// `named` is an explicit shard; otherwise `key` picks one. A stream cache is
/// not kept between calls. A standalone broker passes its `engine`, so the
/// write goes through the shard's group there.
#[allow(clippy::too_many_arguments)]
pub async fn resolve_publish(
    broker: &Broker,
    ingress: Option<&IngressRouter>,
    lease: Option<&LeaseState>,
    engine: Option<&StreamEngine>,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    key: Option<&[u8]>,
    named: Option<u32>,
) -> Result<Resolution, Refusal> {
    let refuse = |err: super::super::super::client_error::ClientError| Refusal {
        code: err.code().clone(),
        retry: err.retry(),
        message: err.message().to_string(),
    };
    let shard =
        publish_shard_at(ingress, tenant_id, namespace, stream, key, named).map_err(refuse)?;
    let mut cache = StreamHandleCache::default();
    let mut scratch = String::new();
    let route = resolve_route(
        broker,
        Authority {
            ingress,
            lease,
            engine,
        },
        &mut cache,
        &mut scratch,
        tenant_id,
        namespace,
        stream,
        shard,
    )
    .await;
    match route {
        PublishRoute::Local { handle, generation } => Ok(Resolution::Local(LocalTarget {
            handle,
            shard: shard_key_at(ingress, engine, tenant_id, namespace, stream, shard),
            generation,
        })),
        PublishRoute::Forward(owner) => Ok(Resolution::Forward(owner)),
        PublishRoute::Refused(err) => Err(refuse(err)),
    }
}

/// Write the batch to the shard's Raft group, or, for an in-memory stream, to
/// the shard's memory group, then claim the batch's offsets. Returns the first
/// record's offset.
///
/// A durable stream whose shard has no Raft group here is refused with
/// nothing written, whether or not the broker is in a cluster.
pub async fn publish_direct(
    broker: &Broker,
    ingress: Option<&IngressRouter>,
    engine: &StreamEngine,
    target: LocalTarget,
    payloads: &[Bytes],
    publisher: Option<&Bytes>,
    quorum_timeout: Duration,
) -> Result<Option<u64>, DirectPublishError> {
    let LocalTarget {
        handle,
        shard,
        generation,
    } = target;
    if let Some(shard) = &shard
        && let Some(raft) = engine.raft_shard(shard)
    {
        let at = WriteAt {
            broker,
            handle: &handle,
            term: generation,
            timeout: quorum_timeout,
        };
        let write = ShardWrite::Plain {
            payloads: payloads.to_vec(),
            attribution: felix_broker::Attribution {
                publisher: publisher.cloned(),
                headers: None,
            },
        };
        let proposed = raft
            .write(at, write)
            .map_err(|refused| DirectPublishError::NotWritten(refused.into_anyhow()))?;
        // The delivery is finished here too, rather than on a task spawned
        // for it, before the caller hears.
        let mut answer = None;
        proposed.complete_then(|result| answer = Some(result)).await;
        return answer
            .expect("answered")
            .map(|written| written.first())
            .map_err(|failed| DirectPublishError::OutcomeUnknown(failed.into_anyhow()));
    }
    // A durable stream's shard has its Raft group here, so one without has
    // closed since this was admitted.
    if handle.is_durable() {
        return Err(DirectPublishError::NotWritten(
            fence::Fenced::NotServing.into(),
        ));
    }
    fence::enter(ingress, shard.as_ref())
        .map_err(|refused| DirectPublishError::NotWritten(refused.into()))?;
    let turn = engine
        .write_in_memory(
            shard.as_ref(),
            generation,
            Some(handle.incarnation()),
            payloads,
            None,
        )
        .await
        .map_err(|err| match err {
            CommitError::NotAppended { .. } => DirectPublishError::NotWritten(err.into()),
            _ => DirectPublishError::OutcomeUnknown(err.into()),
        })?;
    let claimed = broker
        .claim_publish(&handle, payloads, publisher, None)
        .await
        .map_err(|err| DirectPublishError::NotWritten(err.into()))?;
    // The batch is answered once it is in the group's log, at either
    // consistency level, and the group's turn is held through the fanout.
    let mut answer = None;
    broker
        .complete_publish_answering(claimed, |completed| {
            answer = Some(
                completed
                    .map(|outcome| first_offset(&outcome))
                    .map_err(Into::into),
            );
        })
        .await;
    let answer = answer.map(|result| turn.answer(result));
    drop(turn);
    match answer {
        Some(Ok(first)) => Ok(first),
        Some(Err(err)) => Err(DirectPublishError::OutcomeUnknown(err)),
        None => Err(DirectPublishError::OutcomeUnknown(anyhow::anyhow!(
            "the publish finished without an answer"
        ))),
    }
}

/// The offset a successful publish reports: its first record's, when the
/// stream has a log.
pub(super) fn first_offset(outcome: &PublishOutcome) -> Option<u64> {
    outcome.offsets.map(|(first, _)| first)
}
