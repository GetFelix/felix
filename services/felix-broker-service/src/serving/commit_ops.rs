//! Serving an atomic commit, a conditional publish, a head trim, and reads of
//! the state commits write.
//!
//! Each goes to one durable stream shard's Raft group, at the term routing
//! answered: a write is proposed to the group's leader, a read confirms the
//! term first. There is no forwarding: a broker that does not lead the shard
//! answers `not_leader`, and the client goes to the one that does. An
//! in-memory stream takes none of them. See `docs/atomic-commit.md`.

use bytes::Bytes;
use felix_broker::{Broker, BrokerError, StateOp, StateRead, TrimOutcome};
use felix_replication::engine::CommitError;
use felix_wire::StateChange;

use crate::serving::quic::client_error::ClientError;
use crate::serving::quic::handlers::publish::{PublishContext, admit_unqueued};
use crate::shards::routing::{Dispatch, Reason, dispatch, dispatch_write};
use crate::shards::write::{HeadTrim, Proposed, ShardWrite, WriteAt, WriteFailure};
use crate::shards::{ShardKey, ShardKind};

/// Why a write was not made.
#[derive(Debug)]
pub(crate) enum NotWritten {
    /// It expected the shard's next offset to be something else; `tail` is
    /// what it is. Nothing was written.
    OffsetMismatch {
        tail: u64,
    },
    Refused(ClientError),
}

impl From<ClientError> for NotWritten {
    fn from(err: ClientError) -> Self {
        Self::Refused(err)
    }
}

impl From<WriteFailure> for NotWritten {
    fn from(failed: WriteFailure) -> Self {
        match failed {
            WriteFailure::Engine(CommitError::OffsetMismatch { tail })
            | WriteFailure::Broker(BrokerError::OffsetMismatch { tail, .. }) => {
                Self::OffsetMismatch { tail }
            }
            failed => Self::Refused(failed.client_error()),
        }
    }
}

/// Commit `event` and `changes` to the shard of `stream` that `entity_key`
/// routes to, or to `shard` when the client named one, only at
/// `expected_offset` when there is one, and return the commit's offset.
///
/// Charged as [`publish_at`] is: one message of the event's bytes and its
/// changes' keys and values. A commit is never forwarded, so only the broker
/// that takes the request charges it.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn commit(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    entity_key: &[u8],
    shard: Option<u32>,
    event: Bytes,
    changes: Vec<StateChange>,
    expected_offset: Option<u64>,
    publisher: Option<&Bytes>,
) -> Result<u64, NotWritten> {
    let bytes = event.len() + changes.iter().map(change_bytes).sum::<usize>();
    let _permit = admit_unqueued(publish_ctx, tenant_id, 1, bytes).await?;
    // A replica that predates the commit record would refuse it and stop
    // replicating, so a cluster member waits for the whole fleet. A single
    // broker has no replicas to disagree.
    if publish_ctx.ingress.is_some()
        && !publish_ctx
            .engine
            .fleet_supports(felix_common::fleet::ATOMIC_COMMIT)
    {
        return Err(ClientError::new(
            felix_wire::ErrorCode::InvalidRequest,
            "atomic commits are not enabled for this fleet (finalize `atomic_commit`)",
        )
        .into());
    }
    let key = shard_key(
        publish_ctx,
        tenant_id,
        namespace,
        stream,
        Some(entity_key),
        shard,
    )?;
    refuse_in_memory(
        broker,
        publish_ctx,
        &key,
        BrokerError::CommitNeedsDurableStream,
    )?;
    let ops = changes.into_iter().map(state_op).collect();
    commit_on_raft(
        broker,
        publish_ctx,
        &key,
        event,
        ops,
        publisher.cloned(),
        expected_offset,
    )
    .await
}

/// [`commit`] on the shard's Raft group. The commit is one entry,
/// so every member applies its event and its state updates at one index.
/// With `expected_offset`, the leader's log decides the condition at the
/// entry's final index, as for a conditional publish, so a refusal is known
/// only at the commit and took an offset. A cluster takes commits on Raft
/// only once it finalizes `raft_atomic_commit`: an older member refuses the
/// entry. See `docs/per-shard-raft.md`, "Atomic commits".
async fn commit_on_raft(
    broker: &Broker,
    publish_ctx: &PublishContext,
    key: &ShardKey,
    event: Bytes,
    ops: Vec<StateOp>,
    publisher: Option<Bytes>,
    expected_offset: Option<u64>,
) -> Result<u64, NotWritten> {
    if publish_ctx.ingress.is_some()
        && !publish_ctx
            .engine
            .fleet_supports(felix_common::fleet::RAFT_ATOMIC_COMMIT)
    {
        return Err(ClientError::new(
            felix_wire::ErrorCode::InvalidRequest,
            "atomic commits on Raft shards are not enabled for this fleet (finalize `raft_atomic_commit`)",
        )
        .into());
    }
    let dispatched = dispatch_write(publish_ctx.ingress.as_deref(), &publish_ctx.engine, key).await;
    let term = owned(dispatched, key)?;
    let handle = broker
        .resolve_stream_handle(&key.tenant_id, &key.namespace, &key.stream, key.shard)
        .await
        .map_err(|err| ClientError::from_broker(&err, "commit not served"))?;
    let proposed = publish_ctx
        .engine
        .write(
            key,
            WriteAt {
                broker,
                handle: &handle,
                term,
                timeout: publish_ctx.quorum_timeout,
            },
            ShardWrite::Commit {
                event,
                ops,
                publisher,
                expected: expected_offset,
            },
        )
        .map_err(|refused| match refused {
            WriteFailure::Broker(err) => ClientError::from_broker(&err, "commit not served").into(),
            refused => NotWritten::from(refused),
        })?;
    offset_of(proposed).await
}

/// Append `payloads` to the shard of `stream` that `key` routes to, or to
/// `named`, only if the batch would start at exactly `expected_offset`, and
/// return its first offset.
///
/// Not forwarded, for the reason a commit is not: the check is against the
/// leader's tail, and a refusal has to name that tail. Not queued either, but
/// charged against the tenant's quota and the ingress budgets as a queued
/// publish is, before the claim, so it is no way around them.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn publish_at(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    key: Option<&[u8]>,
    named: Option<u32>,
    payloads: Vec<Bytes>,
    expected_offset: u64,
    publisher: Option<&Bytes>,
) -> Result<u64, NotWritten> {
    let bytes = payloads.iter().map(Bytes::len).sum();
    let _permit = admit_unqueued(publish_ctx, tenant_id, payloads.len() as u64, bytes).await?;
    let shard = shard_key(publish_ctx, tenant_id, namespace, stream, key, named)?;
    refuse_in_memory(
        broker,
        publish_ctx,
        &shard,
        BrokerError::ExpectedOffsetNeedsDurableStream,
    )?;
    publish_at_on_raft(
        broker,
        publish_ctx,
        &shard,
        payloads,
        publisher.cloned(),
        expected_offset,
    )
    .await
}

/// [`publish_at`] on the shard's Raft group. The leader's log
/// decides the condition at the entry's final index, so a refusal is known
/// only at the commit, and it took an offset. See `docs/per-shard-raft.md`,
/// "Conditional publishes".
async fn publish_at_on_raft(
    broker: &Broker,
    publish_ctx: &PublishContext,
    shard: &ShardKey,
    payloads: Vec<Bytes>,
    publisher: Option<Bytes>,
    expected_offset: u64,
) -> Result<u64, NotWritten> {
    let dispatched =
        dispatch_write(publish_ctx.ingress.as_deref(), &publish_ctx.engine, shard).await;
    let term = owned(dispatched, shard)?;
    let handle = broker
        .resolve_stream_handle(
            &shard.tenant_id,
            &shard.namespace,
            &shard.stream,
            shard.shard,
        )
        .await
        .map_err(|err| ClientError::from_broker(&err, "publish not served"))?;
    let proposed = publish_ctx.engine.write(
        shard,
        WriteAt {
            broker,
            handle: &handle,
            term,
            timeout: publish_ctx.quorum_timeout,
        },
        ShardWrite::Conditional {
            payloads,
            attribution: felix_broker::Attribution {
                publisher,
                headers: None,
            },
            expected: expected_offset,
        },
    )?;
    offset_of(proposed).await
}

/// The offset a proposed write landed at.
async fn offset_of(proposed: Proposed) -> Result<u64, NotWritten> {
    match proposed.complete().await?.first() {
        Some(offset) => Ok(offset),
        None => Err(ClientError::internal("a write reported no offset").into()),
    }
}

/// Hide `shard` of `stream` below `before`, only if its next offset is
/// `expected_offset`.
///
/// Not forwarded and not queued, like a conditional publish. The trim
/// waits for its own commit (on a `Quorum` stream, the committed mark) before
/// it answers, so there is no separate quorum wait here.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn trim_at(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
    before: u64,
    expected_offset: u64,
    headers: Bytes,
) -> Result<TrimOutcome, NotWritten> {
    let key = shard_key(publish_ctx, tenant_id, namespace, stream, None, Some(shard))?;
    refuse_in_memory(
        broker,
        publish_ctx,
        &key,
        BrokerError::TrimNeedsDurableStream,
    )?;
    trim_at_on_raft(broker, publish_ctx, &key, before, expected_offset, headers).await
}

/// [`trim_at`] on the shard's Raft group. Checked as on the hybrid;
/// a trim the leader's log refuses at its final index still takes an
/// offset. See `docs/per-shard-raft.md`, "Head trims".
async fn trim_at_on_raft(
    broker: &Broker,
    publish_ctx: &PublishContext,
    key: &ShardKey,
    before: u64,
    expected_offset: u64,
    headers: Bytes,
) -> Result<TrimOutcome, NotWritten> {
    let dispatched = dispatch_write(publish_ctx.ingress.as_deref(), &publish_ctx.engine, key).await;
    let term = owned(dispatched, key)?;
    let handle = broker
        .resolve_stream_handle(&key.tenant_id, &key.namespace, &key.stream, key.shard)
        .await
        .map_err(|err| ClientError::from_broker(&err, err.to_string()))?;
    let at = WriteAt {
        broker,
        handle: &handle,
        term,
        timeout: broker.trim_wait(),
    };
    let trim = HeadTrim {
        before,
        expected: expected_offset,
        headers,
    };
    Ok(publish_ctx.engine.trim(key, at, trim).await?)
}

/// Refuse an offset-bearing request to an in-memory stream with `refusal`,
/// before it is dispatched for a write. Its shard is a memory group, which
/// takes plain publishes only, and on a standalone broker the write dispatch
/// alone would open the group.
///
/// The refusal is final only where this broker serves the shard. A cluster
/// member that does not answers from routing as for any shard, since its
/// registration may predate the stream being recreated as durable.
fn refuse_in_memory(
    broker: &Broker,
    publish_ctx: &PublishContext,
    key: &ShardKey,
    refusal: BrokerError,
) -> Result<(), ClientError> {
    if !broker.stream_in_memory(&key.tenant_id, &key.namespace, &key.stream) {
        return Ok(());
    }
    if let Some(ingress) = publish_ctx.ingress.as_deref() {
        owned(ingress.dispatch(key), key)?;
    }
    Err(ClientError::from_broker(&refusal, refusal.to_string()))
}

/// Read `key` in the state of the shard `entity_key` routes to, or of
/// `named`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn state_get(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    entity_key: &[u8],
    named: Option<u32>,
    key: &str,
) -> Result<StateRead, ClientError> {
    let shard = shard_key(
        publish_ctx,
        tenant_id,
        namespace,
        stream,
        Some(entity_key),
        named,
    )?;
    refuse_in_memory(
        broker,
        publish_ctx,
        &shard,
        BrokerError::CommitNeedsDurableStream,
    )?;
    let term = owned(
        dispatch(publish_ctx.ingress.as_deref(), &publish_ctx.engine, &shard),
        &shard,
    )?;
    state_get_on_raft(broker, publish_ctx, &shard, term, key).await
}

/// [`state_get`] on the shard's Raft group. A read-index round
/// confirms the term before the value is taken. The value is then taken only
/// once the view holds everything committed at that read index, so no reader
/// has seen an event this read misses the state of.
async fn state_get_on_raft(
    broker: &Broker,
    publish_ctx: &PublishContext,
    shard: &ShardKey,
    term: u64,
    key: &str,
) -> Result<StateRead, ClientError> {
    // No group here yet: a standalone broker routes every stream to itself,
    // missing ones included, so check whether the stream exists before telling
    // the client to wait on a shard that is not open. A stream parked for its
    // tenant's key has metadata and stays `not_ready`.
    let Some(confirmed) = publish_ctx.engine.confirm_raft_read(shard, term).await else {
        return Err(missing_or_not_ready(broker, shard).await);
    };
    confirmed.map_err(|err| ClientError::from_anyhow(&err.into()))?;
    let handle = broker
        .resolve_stream_handle(
            &shard.tenant_id,
            &shard.namespace,
            &shard.stream,
            shard.shard,
        )
        .await
        .map_err(|err| ClientError::from_broker(&err, "state read not served"))?;
    broker
        .await_state_view(&handle, publish_ctx.quorum_timeout)
        .await
        .map_err(|err| ClientError::from_broker(&err, "state read not served"))?;
    broker
        .state_get(&handle, key)
        .await
        .map_err(|err| ClientError::from_broker(&err, "state read not served"))
}

async fn missing_or_not_ready(broker: &Broker, shard: &ShardKey) -> ClientError {
    let registered = broker
        .stream_metadata(&shard.tenant_id, &shard.namespace, &shard.stream)
        .await;
    if registered.is_none()
        && let Err(err) = broker
            .resolve_stream_handle(
                &shard.tenant_id,
                &shard.namespace,
                &shard.stream,
                shard.shard,
            )
            .await
    {
        let refusal = ClientError::from_broker(&err, err.to_string());
        if *refusal.code() == felix_wire::ErrorCode::NotFound {
            return refusal;
        }
    }
    let reason = Reason::NotReady;
    ClientError::unavailable(&reason, reason.to_string())
}

fn shard_key(
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    key: Option<&[u8]>,
    named: Option<u32>,
) -> Result<ShardKey, ClientError> {
    let shard = crate::serving::quic::handlers::publish::resolve_publish_shard(
        publish_ctx,
        tenant_id,
        namespace,
        stream,
        key,
        named,
    )?;
    Ok(ShardKey {
        tenant_id: tenant_id.to_string(),
        namespace: namespace.to_string(),
        stream: stream.to_string(),
        shard,
        kind: ShardKind::Stream,
    })
}

/// The generation this broker leads `key` at, or who to ask instead.
fn owned(dispatched: Dispatch, key: &ShardKey) -> Result<u64, ClientError> {
    match dispatched {
        Dispatch::Local { generation } => Ok(generation),
        Dispatch::Forward { node_id, .. } => Err(ClientError::new(
            felix_wire::ErrorCode::NotLeader,
            format!(
                "shard {} of {} is served by {node_id}",
                key.shard, key.stream
            ),
        )),
        Dispatch::Unavailable(reason) => Err(ClientError::unavailable(&reason, reason.to_string())),
    }
}

/// What a change counts for against the quota and the ingress budgets.
fn change_bytes(change: &StateChange) -> usize {
    match change {
        StateChange::Put { key, value } => key.len() + value.len(),
        StateChange::Delete { key } => key.len(),
    }
}

fn state_op(change: StateChange) -> StateOp {
    match change {
        StateChange::Put { key, value } => StateOp::Put { key, value },
        StateChange::Delete { key } => StateOp::Delete { key },
    }
}

#[cfg(test)]
mod tests;
