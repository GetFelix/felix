//! Serving a consumer group, once ownership says this broker may.
//!
//! A group's in-flight state lives on whichever broker leads the shard. If two
//! brokers served the same group they would each hand out the same records —
//! the divergence cache routing exists to prevent, in a place where it would be
//! worse: a queue's whole promise is that one consumer holds a record at a time.
//!
//! So every operation here refuses unless this broker leads the shard. There is
//! no forwarding: unlike a cache operation, a poll returns records the consumer
//! then has to acknowledge, and relaying that through a second broker would put
//! the claim and the acknowledgement on different machines.
//!
//! Every shard's groups are served by [`raft`]: a durable shard's group state
//! is entries in its own Raft log, and an in-memory shard's is a table its
//! memory group keeps.
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use felix_broker::{Broker, GroupKey};
use felix_wire::{GroupRecord, StartPosition};
use tokio::sync::Notify;
use tokio::sync::futures::OwnedNotified;

use crate::serving::quic::client_error::ClientError;
use crate::serving::quic::handlers::publish::PublishContext;

/// Longest a waiting poll goes without looking again unprompted.
///
/// Only a commit wakes a poll. This is how it notices a hand-back, a claim
/// lapsing, or the shard moving away mid-wait.
const WAIT_RECHECK: Duration = Duration::from_millis(100);

/// The claims setting a group created by this client is given: `leader` only
/// for a client that offered `FEATURE_LEADER_CLAIMS`. Any other client
/// predates leader-held claims and keeps the durable ones it was built for.
pub(crate) fn new_claims(peer_features_hi: u32) -> felix_broker::ClaimsSetting {
    if felix_wire::supports_feature(peer_features_hi, felix_wire::FEATURE_LEADER_CLAIMS) {
        felix_broker::ClaimsSetting::Leader
    } else {
        felix_broker::ClaimsSetting::Durable
    }
}

/// Take up to `max_records` for a group, waiting up to `wait` for work.
///
/// The wait happens on a stream of the client's own, so holding it open blocks
/// nothing else on that connection.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn poll(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
    group: &str,
    max_records: usize,
    wait: Duration,
    consumer: Option<&felix_broker::GroupConsumer>,
    visibility: Option<Duration>,
    new_claims: felix_broker::ClaimsSetting,
) -> Result<Vec<GroupRecord>, ClientError> {
    poll_until_abandoned(
        broker,
        publish_ctx,
        tenant_id,
        namespace,
        stream,
        shard,
        group,
        max_records,
        wait,
        consumer,
        visibility,
        new_claims,
        std::future::pending(),
    )
    .await
    .map(Option::unwrap_or_default)
}

/// [`poll`], stopping early with `Ok(None)` once `abandoned` resolves while
/// waiting for work. A poll pass that has already started finishes so tracker
/// and Raft claim state stay consistent.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn poll_until_abandoned(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
    group: &str,
    max_records: usize,
    wait: Duration,
    consumer: Option<&felix_broker::GroupConsumer>,
    visibility: Option<Duration>,
    new_claims: felix_broker::ClaimsSetting,
    abandoned: impl std::future::Future<Output = ()>,
) -> Result<Option<Vec<GroupRecord>>, ClientError> {
    poll_rechecking(
        broker,
        publish_ctx,
        tenant_id,
        namespace,
        stream,
        shard,
        group,
        max_records,
        wait,
        WAIT_RECHECK,
        consumer,
        visibility,
        new_claims,
        abandoned,
    )
    .await
}

/// [`poll_until_abandoned`], looking again unprompted every `recheck` while it
/// waits.
#[allow(clippy::too_many_arguments)]
async fn poll_rechecking(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
    group: &str,
    max_records: usize,
    wait: Duration,
    recheck: Duration,
    consumer: Option<&felix_broker::GroupConsumer>,
    visibility: Option<Duration>,
    new_claims: felix_broker::ClaimsSetting,
    abandoned: impl std::future::Future<Output = ()>,
) -> Result<Option<Vec<GroupRecord>>, ClientError> {
    let served = raft::served(
        broker,
        publish_ctx,
        tenant_id,
        namespace,
        stream,
        shard,
        group,
        true,
    )
    .await?;
    // Only a shard with a log hands anything out, so only its poll waits
    // on appends.
    let appended = match wait.is_zero() || !served.has_log() {
        true => None,
        false => broker
            .resolve_stream_handle(tenant_id, namespace, stream, shard)
            .await
            .ok()
            .map(|handle| handle.appended()),
    };
    served
        .poll(
            publish_ctx,
            max_records,
            wait,
            appended,
            recheck,
            consumer,
            visibility,
            new_claims,
            abandoned,
        )
        .await
}

fn record(claimed: felix_broker::Claimed) -> GroupRecord {
    GroupRecord {
        offset: claimed.offset,
        payload: claimed.payload,
        attempts: claimed.attempts,
        skipped_before: claimed.skipped_before,
        skipped_reason: (claimed.skipped_before > 0).then_some(claimed.skipped_reason),
        publisher: claimed
            .publisher
            .map(|publisher| String::from_utf8_lossy(&publisher).into_owned()),
        timestamp_micros: Some(claimed.timestamp_micros),
        term: claimed.term,
    }
}

/// A notification future, enabled so it catches a signal sent before it is
/// awaited.
fn armed(notify: Option<&Arc<Notify>>) -> Option<Pin<Box<OwnedNotified>>> {
    notify.map(|notify| {
        let mut notified = Box::pin(Arc::clone(notify).notified_owned());
        notified.as_mut().enable();
        notified
    })
}

async fn fired(notified: &mut Option<Pin<Box<OwnedNotified>>>) {
    match notified {
        Some(notified) => notified.as_mut().await,
        None => std::future::pending().await,
    }
}

/// Offsets this group gave up on.
pub(crate) async fn dead_letters(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
    group: &str,
) -> Result<Vec<u64>, ClientError> {
    raft::served(
        broker,
        publish_ctx,
        tenant_id,
        namespace,
        stream,
        shard,
        group,
        false,
    )
    .await?
    .dead_letters()
    .await
}

/// Drop a dead letter, or put it back in the queue.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn manage_dead_letter(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
    group: &str,
    offset: u64,
    redrive: bool,
) -> Result<(), ClientError> {
    let served = raft::served(
        broker,
        publish_ctx,
        tenant_id,
        namespace,
        stream,
        shard,
        group,
        true,
    )
    .await?;
    match served.manage_dead_letter(offset, redrive).await? {
        true => Ok(()),
        false => Err(not_dead_lettered(offset, group)),
    }
}

// Refused rather than silently accepted. An operator told a redrive
// succeeded when the offset was never dead-lettered would wait for a
// delivery that is not coming.
fn not_dead_lettered(offset: u64, group: &str) -> ClientError {
    ClientError::invalid(format!("offset {offset} is not a dead letter of {group}"))
}

/// Move a group to `start` on one shard, or with `if_new` create it there.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn seek(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
    group: &str,
    start: StartPosition,
    if_new: bool,
    new_claims: felix_broker::ClaimsSetting,
) -> Result<felix_broker::Seek, ClientError> {
    raft::served(
        broker,
        publish_ctx,
        tenant_id,
        namespace,
        stream,
        shard,
        group,
        true,
    )
    .await?
    .seek(publish_ctx, start, if_new, new_claims)
    .await
}

/// Where `start` puts a group on a shard holding `earliest..latest`.
fn seek_offset(
    start: StartPosition,
    earliest: u64,
    latest: u64,
    shard: u32,
) -> Result<u64, ClientError> {
    Ok(match start {
        StartPosition::Earliest => earliest,
        StartPosition::Latest => latest,
        // Below the head the records are gone, and the group would count each
        // as dropped work. Past the committed tail the offset may not hold the
        // record it will after a failover.
        StartPosition::Offset(offset) if offset < earliest => {
            return Err(ClientError::invalid(format!(
                "offset {offset} is below the oldest record shard {shard} holds, {earliest}"
            )));
        }
        StartPosition::Offset(offset) if offset > latest => {
            return Err(ClientError::invalid(format!(
                "offset {offset} is past the committed tail of shard {shard}, {latest}"
            )));
        }
        StartPosition::Offset(offset) => offset,
    })
}

/// Where a group stands on one shard, and the shard's committed tail.
pub(crate) async fn describe(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
    group: &str,
) -> Result<(felix_broker::GroupSnapshot, u64), ClientError> {
    raft::served(
        broker,
        publish_ctx,
        tenant_id,
        namespace,
        stream,
        shard,
        group,
        false,
    )
    .await?
    .describe(publish_ctx)
    .await
}

/// Delete a group on one shard. Returns whether there was anything to delete.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn delete(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
    group: &str,
) -> Result<bool, ClientError> {
    raft::served(
        broker,
        publish_ctx,
        tenant_id,
        namespace,
        stream,
        shard,
        group,
        true,
    )
    .await?
    .delete()
    .await
}

/// Set how a group holds its claims on one shard. Returns the setting now
/// in force.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn configure(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
    group: &str,
    claims: felix_broker::ClaimsSetting,
) -> Result<felix_broker::ClaimsSetting, ClientError> {
    raft::served(
        broker,
        publish_ctx,
        tenant_id,
        namespace,
        stream,
        shard,
        group,
        true,
    )
    .await?
    .configure(claims)
    .await
}

/// What a consumer does with a record it was handed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Settle {
    /// Finish the record. With `attempts`, only while the claim that delivery
    /// made still stands.
    Ack { attempts: Option<u32> },
    /// Hand it back, owed again after `delay`. With `attempts`, only while
    /// the claim that delivery made still stands.
    Nack {
        delay: Duration,
        attempts: Option<u32>,
    },
    /// Give up on it.
    DeadLetter,
}

/// Finish a record, hand it back, or give up on it.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn settle(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
    group: &str,
    offset: u64,
    action: Settle,
) -> Result<(), ClientError> {
    raft::served(
        broker,
        publish_ctx,
        tenant_id,
        namespace,
        stream,
        shard,
        group,
        true,
    )
    .await?
    .settle(offset, action, group)
    .await
}

/// Keep a claim standing for `by` from now.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn extend(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
    group: &str,
    offset: u64,
    attempts: u32,
    by: Duration,
) -> Result<(), ClientError> {
    raft::served(
        broker,
        publish_ctx,
        tenant_id,
        namespace,
        stream,
        shard,
        group,
        true,
    )
    .await?
    .extend(offset, attempts, by)
    .await
}

/// Refuse a settle or extension aimed at an offset that holds a group entry
/// or another log entry rather than a record. No group hands one out, so it is
/// answered as an offset never handed out. Left to the tracker, it would pass
/// its high-water check, which also covers the entries a poll skipped, or the
/// predecessor tail a new leader inherits, and be answered done.
///
/// An offset the group holds a claim on (`claimed`) is a record, since only a
/// poll claims and it claims only records, so the log is read only for an
/// offset that is not one. That keeps the read off a settle's usual path.
async fn refuse_non_record(
    log: &felix_broker::StreamLog,
    offset: u64,
    claimed: bool,
) -> Result<(), ClientError> {
    if claimed {
        return Ok(());
    }
    match log.holds_no_client_record(offset).await {
        Ok(false) => Ok(()),
        Ok(true) => {
            // `next` only picks the answer's class; the message below replaces its text.
            let err = felix_broker::BrokerError::GroupOffsetNotHandedOut {
                offset,
                next: offset,
            };
            Err(ClientError::from_broker(
                &err,
                format!(
                    "offset {offset} holds a log entry, not a record, so no group handed it out"
                ),
            ))
        }
        Err(err) => Err(ClientError::from_broker(&err, err.to_string())),
    }
}

fn group_key(tenant_id: &str, namespace: &str, stream: &str, shard: u32, group: &str) -> GroupKey {
    GroupKey {
        tenant_id: tenant_id.to_string(),
        namespace: namespace.to_string(),
        stream: stream.to_string(),
        shard,
        group: group.to_string(),
    }
}

fn storage(err: impl std::fmt::Display) -> ClientError {
    ClientError::storage(err)
}

// Configuration, not state: asking again gets the same answer.
fn no_storage(message: &str) -> ClientError {
    ClientError::internal(message).with_retry(felix_wire::RetryClass::Fatal)
}

mod raft;
#[cfg(test)]
mod tests;
