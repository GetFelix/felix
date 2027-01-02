//! Cache and counter operations on a shard a Raft group runs on this broker:
//! a cache group on a disk, or the memory group a broker without a disk runs
//! each cache as.
//!
//! The group's log holds the entries and the counters, and its leader
//! answers them. See `docs/per-shard-raft.md`, "Cache and counters".

use std::time::Duration;

use bytes::Bytes;
use felix_broker::{BrokerError, StorageGuard, StorageLimit};
use felix_replication::engine::CommitError;
use felix_wire::internal::ForwardCacheOutcome;

use crate::serving::forward::CacheRequest;
use crate::shards::ShardKey;
use crate::shards::routing::StreamEngine;
use crate::shards::write::NotLeading;

/// What a Raft cache shard answered, shaped as the hybrid paths answer.
#[derive(Debug, Default)]
pub(crate) struct Answered {
    /// What a get found or a delete removed.
    pub(crate) value: Option<Bytes>,
    pub(crate) outcome: Option<ForwardCacheOutcome>,
    /// A counter's sum.
    pub(crate) sum: Option<i64>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum NotServed {
    /// Nothing was proposed; the client may resolve the route and retry.
    #[error(transparent)]
    Refused(NotLeading),
    /// For a write, an unknown outcome: it may still commit.
    #[error(transparent)]
    Commit(#[from] CommitError),
    /// A put or an add the shard refused because its state is at its
    /// bound. Nothing was written.
    #[error(
        "the cache shard {0} is full: delete keys or let them expire before writing more; \
         nothing was written"
    )]
    Full(String),
    /// This broker takes no new data for the tenant. Nothing was written.
    #[error("{0}; nothing was written")]
    Storage(StorageLimit),
    #[error("the Raft cache shard answered {0}")]
    Unexpected(String),
}

impl NotServed {
    /// As the client is answered, the way the stream Raft paths answer.
    pub(crate) fn into_anyhow(self) -> anyhow::Error {
        use crate::serving::quic::client_error::ClientError;
        match self {
            Self::Refused(refused) => refused.client_error().into(),
            Self::Commit(err) => ClientError::from_anyhow(&err.into()).into(),
            Self::Full(_) => ClientError::cache_full(self.to_string()).into(),
            Self::Storage(limit) => ClientError::storage_refused(limit, self.to_string()).into(),
            Self::Unexpected(_) => ClientError::internal(self.to_string()).into(),
        }
    }
}

/// The answer for a cache or counter operation routed here when no group of
/// `shard` is open yet: at startup, or before placement reaches this broker.
/// Retryable: the group opens on a later feed pass.
pub(crate) fn not_open(shard: &ShardKey) -> anyhow::Error {
    use crate::serving::quic::client_error::ClientError;
    ClientError::unavailable(
        &crate::shards::routing::Reason::NotReady,
        format!(
            "the Raft group of {}/{}/{} shard {} is not open on this broker yet; retry",
            shard.tenant_id, shard.namespace, shard.stream, shard.shard
        ),
    )
    .into()
}

/// Apply `request` for `key` to `shard`'s group, at the `term` (or, for a
/// memory group, the generation) routing answered. `None` when no group of
/// the shard is open here.
pub(crate) async fn apply(
    engine: &StreamEngine,
    shard: &ShardKey,
    term: u64,
    key: &str,
    request: &CacheRequest,
    timeout: Duration,
) -> Option<Result<Answered, NotServed>> {
    apply_at(engine, shard, term, None, key, request, timeout).await
}

/// [`apply`], refusing as retryable when `expected_incarnation` is given and
/// differs from the group served here.
pub(crate) async fn apply_at(
    engine: &StreamEngine,
    shard: &ShardKey,
    term: u64,
    expected_incarnation: Option<u64>,
    key: &str,
    request: &CacheRequest,
    timeout: Duration,
) -> Option<Result<Answered, NotServed>> {
    let Some(raft) = engine.raft(shard) else {
        let runtime = engine.memory_runtime(shard)?;
        if expected_incarnation
            .is_some_and(|expected| engine.memory_incarnation(shard) != Some(expected))
        {
            return Some(Err(NotServed::Refused(NotLeading { term })));
        }
        return Some(in_memory(runtime, shard, term, key, request));
    };
    if expected_incarnation.is_some_and(|expected| raft.incarnation() != expected) {
        return Some(Err(NotServed::Refused(NotLeading { term })));
    }
    let guard = engine.storage_guard();
    Some(apply_to(guard, &raft, shard, term, key, request, timeout).await)
}

/// [`apply`] to the group the caller looked up, and to no other.
pub(crate) async fn apply_to(
    guard: Option<&StorageGuard>,
    raft: &felix_replication::raft::RaftShard,
    shard: &ShardKey,
    term: u64,
    key: &str,
    request: &CacheRequest,
    timeout: Duration,
) -> Result<Answered, NotServed> {
    // Only the term the operation was routed at, as for a publish. A
    // member that leads a later term answers once routing has seen it.
    if raft.open_term() != Some(term) {
        return Err(NotServed::Refused(NotLeading { term }));
    }
    admit(guard, shard, request)?;
    on_group(raft, shard, key, request, timeout).await
}

/// Refuse a put or an add when this broker takes no new data. Deletes pass:
/// they are how a cache frees space. A memory group keeps nothing on the
/// disk, so it is not asked.
fn admit(
    guard: Option<&StorageGuard>,
    shard: &ShardKey,
    request: &CacheRequest,
) -> Result<(), NotServed> {
    let Some(guard) = guard else {
        return Ok(());
    };
    match request {
        CacheRequest::Put { .. } | CacheRequest::PutIf { .. } | CacheRequest::CounterAdd { .. } => {
            match guard.admit_write_for_shard(
                &shard.tenant_id,
                &shard.namespace,
                &shard.stream,
                true,
                shard.shard,
            ) {
                Err(BrokerError::StorageRefused { limit }) => Err(NotServed::Storage(limit)),
                Err(other) => Err(NotServed::Unexpected(other.to_string())),
                Ok(()) => Ok(()),
            }
        }
        CacheRequest::Delete
        | CacheRequest::DeleteIf { .. }
        | CacheRequest::Get
        | CacheRequest::GetVersioned
        | CacheRequest::CounterGet => Ok(()),
    }
}

/// [`apply`] on `shard`'s memory group, which checks the generation itself.
/// Each operation is applied in one step, so a delete reads the value it
/// removes without the rounds a cache group needs.
fn in_memory(
    runtime: &felix_replication::raft::GroupRuntime,
    shard: &ShardKey,
    generation: u64,
    key: &str,
    request: &CacheRequest,
) -> Result<Answered, NotServed> {
    match request {
        CacheRequest::Delete => Ok(Answered {
            value: runtime.take_memory_cache(shard, generation, key)?,
            ..Answered::default()
        }),
        CacheRequest::Get => Ok(Answered {
            value: runtime
                .read_memory_cache(shard, key)?
                .map(|(value, _)| value),
            ..Answered::default()
        }),
        CacheRequest::GetVersioned => Ok(versioned(runtime.read_memory_cache(shard, key)?)),
        CacheRequest::CounterGet => Ok(Answered {
            sum: runtime.read_memory_counter(shard, key)?,
            ..Answered::default()
        }),
        CacheRequest::Put { .. }
        | CacheRequest::PutIf { .. }
        | CacheRequest::DeleteIf { .. }
        | CacheRequest::CounterAdd { .. } => {
            let op = write_op(key, request).ok_or_else(|| unexpected_request(request))?;
            answer_write(
                shard,
                request,
                runtime.write_memory_cache(shard, generation, op)?,
            )
        }
    }
}

/// The group write `request` makes, for the requests that are one write.
fn write_op(key: &str, request: &CacheRequest) -> Option<felix_replication::raft::CacheOp> {
    use felix_replication::raft::{CacheCondition, CacheOp};

    let put = |value: &Bytes, ttl_ms: u64, condition| CacheOp::Put {
        key: key.to_owned(),
        value: value.clone(),
        ttl: (ttl_ms > 0).then(|| Duration::from_millis(ttl_ms)),
        condition,
    };
    Some(match request {
        CacheRequest::Put { value, ttl_ms } => put(value, *ttl_ms, CacheCondition::None),
        CacheRequest::PutIf {
            value,
            ttl_ms,
            condition,
        } => {
            let condition = match condition {
                felix_storage::CacheCondition::Absent => CacheCondition::Absent,
                felix_storage::CacheCondition::Version(version) => {
                    CacheCondition::Version(*version)
                }
            };
            put(value, *ttl_ms, condition)
        }
        CacheRequest::DeleteIf { version } => CacheOp::Delete {
            key: key.to_owned(),
            version: Some(*version),
        },
        CacheRequest::CounterAdd { delta } => CacheOp::Add {
            key: key.to_owned(),
            delta: *delta,
        },
        CacheRequest::Delete
        | CacheRequest::Get
        | CacheRequest::GetVersioned
        | CacheRequest::CounterGet => return None,
    })
}

/// What a write's reply answers the client.
fn answer_write(
    shard: &ShardKey,
    request: &CacheRequest,
    reply: felix_replication::raft::CacheReply,
) -> Result<Answered, NotServed> {
    use felix_replication::raft::CacheReply;

    let outcome = |applied, version| Answered {
        outcome: Some(ForwardCacheOutcome { applied, version }),
        ..Answered::default()
    };
    Ok(match (request, reply) {
        (_, CacheReply::Full) => {
            return Err(NotServed::Full(format!(
                "{}/{}/{} shard {}",
                shard.tenant_id, shard.namespace, shard.stream, shard.shard
            )));
        }
        (CacheRequest::Put { .. }, CacheReply::Written { .. }) => Answered::default(),
        (CacheRequest::PutIf { .. }, CacheReply::Written { version }) => {
            outcome(true, Some(version))
        }
        (
            CacheRequest::PutIf { .. } | CacheRequest::DeleteIf { .. },
            CacheReply::Refused { version },
        ) => outcome(false, version),
        // As the hybrid answers: the key has no live entry after.
        (CacheRequest::DeleteIf { .. }, CacheReply::Removed { .. }) => outcome(true, None),
        (CacheRequest::DeleteIf { .. }, CacheReply::Absent) => outcome(false, None),
        (CacheRequest::CounterAdd { .. }, CacheReply::Sum(sum)) => Answered {
            sum: Some(sum),
            ..Answered::default()
        },
        (_, other) => return Err(NotServed::Unexpected(format!("{other:?}"))),
    })
}

fn versioned(found: Option<(Bytes, u64)>) -> Answered {
    let version = found.as_ref().map(|(_, version)| *version);
    Answered {
        value: found.map(|(value, _)| value),
        outcome: Some(ForwardCacheOutcome {
            applied: true,
            version,
        }),
        sum: None,
    }
}

fn unexpected_request(request: &CacheRequest) -> NotServed {
    NotServed::Unexpected(format!("{request:?} is not one write"))
}

async fn on_group(
    raft: &felix_replication::raft::RaftShard,
    shard: &ShardKey,
    key: &str,
    request: &CacheRequest,
    timeout: Duration,
) -> Result<Answered, NotServed> {
    Ok(match request {
        CacheRequest::Delete => Answered {
            value: delete(raft, key, timeout).await?,
            ..Answered::default()
        },
        CacheRequest::Get => Answered {
            value: raft.cache_read(key, timeout).await?.map(|(value, _)| value),
            ..Answered::default()
        },
        CacheRequest::GetVersioned => versioned(raft.cache_read(key, timeout).await?),
        CacheRequest::CounterGet => Answered {
            sum: raft.counter_read(key, timeout).await?,
            ..Answered::default()
        },
        CacheRequest::Put { .. }
        | CacheRequest::PutIf { .. }
        | CacheRequest::DeleteIf { .. }
        | CacheRequest::CounterAdd { .. } => {
            let op = write_op(key, request).ok_or_else(|| unexpected_request(request))?;
            let reply = raft.write_cache(op, None, timeout).await?;
            return answer_write(shard, request, reply);
        }
    })
}

/// How many times a plain delete reads and deletes on the version it read
/// before it deletes whatever is there.
const DELETE_ROUNDS: usize = 3;

/// A plain delete, answered with the value it removed as the hybrid's is.
async fn delete(
    raft: &felix_replication::raft::RaftShard,
    key: &str,
    timeout: Duration,
) -> Result<Option<Bytes>, NotServed> {
    delete_within(raft, key, DELETE_ROUNDS, timeout).await
}

/// The group's delete answers only a version, so the value is read first and
/// the delete made on that version: a write between the two sends it round
/// again. A key written faster than it can be read and deleted would starve
/// the delete, so after `rounds` it removes the key whatever it holds, and
/// answers the value it last read, which a later write may have replaced.
pub(crate) async fn delete_within(
    raft: &felix_replication::raft::RaftShard,
    key: &str,
    rounds: usize,
    timeout: Duration,
) -> Result<Option<Bytes>, NotServed> {
    use felix_replication::raft::{CacheOp, CacheReply};

    let deadline = tokio::time::Instant::now() + timeout;
    let mut round = 0;
    loop {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        // No live entry: a delete would change nothing, so none is written.
        let Some((value, version)) = raft.cache_read(key, left).await? else {
            return Ok(None);
        };
        let version = (round < rounds).then_some(version);
        round += 1;
        let op = CacheOp::Delete {
            key: key.to_owned(),
            version,
        };
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        match raft.write_cache(op, None, left).await? {
            CacheReply::Removed { .. } => return Ok(Some(value)),
            // Expired or deleted since the read: nothing is left to remove.
            CacheReply::Absent if version.is_none() => return Ok(None),
            CacheReply::Refused { .. } | CacheReply::Absent => {}
            other => return Err(NotServed::Unexpected(format!("{other:?}"))),
        }
    }
}
