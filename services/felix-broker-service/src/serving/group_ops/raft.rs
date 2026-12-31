//! Consumer groups on a shard a Raft group runs here. See
//! `docs/per-shard-raft.md`, "Consumer groups".
//!
//! Every operation first finds this broker leading the shard (routing),
//! then the reader confirms the term by a read index before it reads the
//! group table, and proposes each group write at that term, answering only
//! once it is applied. A cluster serves groups on a durable shard's Raft
//! group only once it finalizes `raft_consumer_groups`: an older member
//! refuses the entry.
//!
//! An in-memory stream shard's groups are kept by its memory group, which
//! replicates nothing, so no fleet feature gates them. Its stream keeps no
//! records for a group: a poll hands out nothing, and every offset a group
//! sees is 0.
use std::sync::Arc;
use std::time::{Duration, Instant};

use felix_broker::{Broker, BrokerError, GroupKey, GroupRequest, StorageGuard};
use felix_wire::{GroupRecord, StartPosition};

use super::{Settle, group_key, storage};

use crate::serving::quic::client_error::ClientError;
use crate::serving::quic::handlers::publish::PublishContext;
use crate::shards::raft::RaftGroups;
use crate::shards::routing::{Dispatch, Reason, dispatch, dispatch_write};
use crate::shards::{ShardKey, ShardKind};

/// A group operation on a shard a Raft group runs here.
pub(super) struct Served {
    groups: Arc<RaftGroups>,
    key: GroupKey,
    /// `None` for an in-memory shard: it has none, and opening one here
    /// would leave the stream served as durable by whoever found it (#3136).
    log: Option<felix_broker::StreamLog>,
    shard: ShardKey,
    timeout: Duration,
    storage_guard: Arc<StorageGuard>,
}

/// The shard's groups, refused unless this broker serves them. A durable
/// shard's are refused before the fleet finalizes `raft_consumer_groups`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn served(
    broker: &Broker,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
    group: &str,
    writes: bool,
) -> Result<Served, ClientError> {
    let key = ShardKey {
        tenant_id: tenant_id.to_string(),
        namespace: namespace.to_string(),
        stream: stream.to_string(),
        shard,
        kind: ShardKind::Stream,
    };
    let engine = &publish_ctx.engine;
    let here = engine.raft_groups(&key);
    let on_disk = here.as_ref().is_some_and(|here| !here.in_memory);
    // A durable stream on a Raft broker lives only on its group. Before the
    // member opens there is no group state here to serve.
    if here.is_none()
        && engine.runs_raft()
        && broker
            .stream_metadata(tenant_id, namespace, stream)
            .await
            .is_some_and(|metadata| metadata.durable)
    {
        return Err(not_open(&key));
    }
    if on_disk
        && publish_ctx.ingress.is_some()
        && !engine.fleet_supports(felix_common::fleet::RAFT_CONSUMER_GROUPS)
    {
        return Err(ClientError::new(
            felix_wire::ErrorCode::InvalidRequest,
            "consumer groups on Raft shards are not enabled for this fleet (finalize `raft_consumer_groups`)",
        )
        .with_retry(felix_wire::RetryClass::Fatal));
    }
    // A write to a durable shard is routed as a publish is, at the term it
    // would be proposed at; the reader then proposes only at a term a read
    // index confirmed. A standalone broker routes every operation as a
    // write, which opens an in-memory shard's group on first use.
    let ingress = publish_ctx.ingress.as_deref();
    let dispatched = if ingress.is_none() || (writes && on_disk) {
        dispatch_write(ingress, engine, &key).await
    } else {
        dispatch(ingress, engine, &key)
    };
    match dispatched {
        Dispatch::Local { .. } => {}
        Dispatch::Forward { node_id, .. } => {
            return Err(ClientError::new(
                felix_wire::ErrorCode::NotLeader,
                format!("shard {shard} of {stream} is served by {node_id}"),
            ));
        }
        Dispatch::Unavailable(reason) => {
            return Err(ClientError::unavailable(&reason, reason.to_string()));
        }
    }
    // Routing may have opened an in-memory shard's group just now.
    let here = here.or_else(|| engine.raft_groups(&key));
    // Configuration, checked once routing says the shard is ours. A broker
    // with no durable storage serves no groups, a memory group's included.
    if broker.group_settings().is_none() && here.as_ref().is_none_or(|here| here.in_memory) {
        return Err(super::no_storage(
            "this broker has no durable storage, so it serves no consumer groups",
        ));
    }
    let Some(here) = here else {
        return Err(missing_or_not_open(broker, &key).await);
    };
    let log = match here.in_memory {
        true => None,
        // The member's own log, which the stream's handle reads.
        false => Some(
            broker
                .resolve_stream_handle(tenant_id, namespace, stream, shard)
                .await
                .map_err(|err| ClientError::from_broker(&err, "consumer group not served"))?
                .log()
                .cloned()
                .ok_or_else(|| super::no_storage("this stream is not durable"))?,
        ),
    };
    Ok(Served {
        groups: Arc::clone(here.groups),
        key: group_key(tenant_id, namespace, stream, shard, group),
        log,
        shard: key,
        timeout: publish_ctx.quorum_timeout,
        storage_guard: Arc::clone(broker.storage_guard()),
    })
}

/// Why no group of the shard is open here. A standalone broker routes every
/// stream to itself, one that does not exist included, and "not open yet"
/// would have a client wait for it. A stream parked for its tenant's key is
/// known, so it is only not open.
async fn missing_or_not_open(broker: &Broker, key: &ShardKey) -> ClientError {
    let (tenant_id, namespace, stream) = (&key.tenant_id, &key.namespace, &key.stream);
    let registered = broker.stream_metadata(tenant_id, namespace, stream).await;
    if registered.is_none()
        && let Err(err) = broker
            .resolve_stream_handle(tenant_id, namespace, stream, key.shard)
            .await
    {
        let refusal = ClientError::from_broker(&err, err.to_string());
        if *refusal.code() == felix_wire::ErrorCode::NotFound {
            return refusal;
        }
    }
    not_open(key)
}

fn not_open(key: &ShardKey) -> ClientError {
    ClientError::unavailable(
        &Reason::NotReady,
        format!(
            "the Raft group of {}/{}/{} shard {} is not open on this broker yet; retry",
            key.tenant_id, key.namespace, key.stream, key.shard
        ),
    )
}

impl Served {
    fn deadline(&self) -> Instant {
        Instant::now() + self.timeout
    }

    /// Refuse `request` when the disk or a quota has no room for what it may
    /// write. Asked before it claims or proposes anything. An in-memory shard's
    /// groups write nothing to the disk.
    fn admit(&self, request: GroupRequest) -> felix_broker::Result<()> {
        if self.log.is_none() {
            return Ok(());
        }
        self.storage_guard
            .admit_group(&self.shard.tenant_id, &self.shard.namespace, request)
    }

    /// One past the last committed record: nothing above the commit index
    /// is handed out or sought to. Read it only after a read index, or it
    /// misses a publish acknowledged before its commit.
    fn committed(&self, publish_ctx: &PublishContext) -> Result<u64, ClientError> {
        publish_ctx
            .engine
            .read_bound(None, &self.shard)
            .map(|bound| bound.unwrap_or(u64::MAX))
            .map_err(|_| crate::shards::lifecycle::fence::Fenced::NotServing.into())
    }

    /// The tail, held to what this member has applied. Call it after a read
    /// index ([`Self::confirmed_end`] or a group read), or a publish
    /// acknowledged before the call can be above it.
    async fn read_end(&self, publish_ctx: &PublishContext) -> Result<u64, ClientError> {
        let Some(log) = &self.log else {
            return Ok(0);
        };
        let committed = self.committed(publish_ctx)?;
        let tail = log.tail_offset().await.map_err(storage)?;
        Ok(tail.min(committed))
    }

    /// The log's tail, 0 for a shard with no log.
    async fn tail(&self) -> Result<u64, ClientError> {
        match &self.log {
            Some(log) => log.tail_offset().await.map_err(storage),
            None => Ok(0),
        }
    }

    pub(super) fn has_log(&self) -> bool {
        self.log.is_some()
    }

    /// [`Self::read_end`] after a read index, so it covers every publish
    /// acknowledged before the call. Fails, retryably, when no majority
    /// confirms this leader in time.
    async fn confirmed_end(&self, publish_ctx: &PublishContext) -> Result<u64, ClientError> {
        self.groups
            .confirm(&self.key, self.deadline())
            .await
            .map_err(broker)?;
        self.read_end(publish_ctx).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn poll(
        &self,
        publish_ctx: &PublishContext,
        max_records: usize,
        wait: Duration,
        appended: Option<Arc<tokio::sync::Notify>>,
        recheck: Duration,
        consumer: Option<&felix_broker::GroupConsumer>,
        visibility: Option<Duration>,
        new_claims: felix_broker::ClaimsSetting,
        abandoned: impl std::future::Future<Output = ()>,
    ) -> Result<Option<Vec<GroupRecord>>, ClientError> {
        let mut abandoned = std::pin::pin!(abandoned);
        if is_ready(&mut abandoned) {
            return Ok(None);
        }
        let Some(log) = &self.log else {
            return self.wait_out(wait, recheck, abandoned).await;
        };
        // Once: a poll that has started, or is parked for records, finishes.
        self.admit(GroupRequest::Consume).map_err(broker)?;
        let until = Instant::now() + wait;
        let mut first = true;
        loop {
            if is_ready(&mut abandoned) {
                return Ok(None);
            }
            // Armed before the read, so a commit landing between the read and
            // the wait still wakes it. The stream's commit follower signals
            // it each time the shard's commit index moves here; `recheck`
            // covers a claim lapsing or a nack, which nothing signals.
            let mut on_append = super::armed(appended.as_ref());
            let polled = async {
                // The reader asks for the bound once its read index is
                // applied, so a record acknowledged before this poll is
                // below it, as it is for a stream read.
                let committed = || {
                    self.committed(publish_ctx).map_err(|_| {
                        BrokerError::StateNotReadable(felix_broker::NotReadable::Refused)
                    })
                };
                self.groups
                    .poll_below(
                        &self.key,
                        log,
                        committed,
                        max_records,
                        Instant::now(),
                        consumer,
                        visibility,
                        new_claims,
                        self.deadline(),
                    )
                    .await
                    .map_err(|err| {
                        // A claim that may still commit only holds its
                        // records until it lapses, so polling again is safe.
                        let err = retryable_unsettled(err);
                        let moved = moved(&err);
                        (broker(err), moved)
                    })
            };
            let claimed = match polled.await {
                Ok(claimed) => claimed,
                // Leadership moved while the poll waited: nothing was
                // claimed, and the next poll goes to the new leader.
                Err((refused, moved)) => return failed(first, refused, moved).map(Some),
            };
            first = false;
            if !claimed.is_empty() {
                return Ok(Some(claimed.into_iter().map(super::record).collect()));
            }
            let now = Instant::now();
            if now >= until {
                return Ok(Some(Vec::new()));
            }
            tokio::select! {
                biased;
                () = &mut abandoned => return Ok(None),
                () = tokio::time::sleep_until(until.min(now + recheck).into()) => {}
                () = super::fired(&mut on_append) => {}
            }
        }
    }

    /// A poll of a shard with no log: nothing to hand out, so it waits out
    /// `wait` and answers empty, without making the group. It answers early
    /// once the shard stops serving here, as a poll that waited does.
    async fn wait_out<F: std::future::Future<Output = ()>>(
        &self,
        wait: Duration,
        recheck: Duration,
        mut abandoned: std::pin::Pin<&mut F>,
    ) -> Result<Option<Vec<GroupRecord>>, ClientError> {
        if is_ready(&mut abandoned) {
            return Ok(None);
        }
        self.groups
            .confirm(&self.key, self.deadline())
            .await
            .map_err(broker)?;
        let until = Instant::now() + wait;
        loop {
            if is_ready(&mut abandoned) {
                return Ok(None);
            }
            let now = Instant::now();
            if now >= until {
                return Ok(Some(Vec::new()));
            }
            tokio::select! {
                biased;
                () = &mut abandoned => return Ok(None),
                () = tokio::time::sleep_until(until.min(now + recheck).into()) => {}
            }
            if is_ready(&mut abandoned) {
                return Ok(None);
            }
            if self
                .groups
                .confirm(&self.key, self.deadline())
                .await
                .is_err()
            {
                return Ok(Some(Vec::new()));
            }
        }
    }

    pub(super) async fn settle(
        &self,
        offset: u64,
        action: Settle,
        group: &str,
    ) -> Result<(), ClientError> {
        let deadline = self.deadline();
        let claimed = self.inherit(offset, deadline).await?;
        if let Some(log) = &self.log {
            super::refuse_non_record(log, offset, claimed).await?;
        }
        let settled = match action {
            Settle::Ack { attempts } => self
                .groups
                .ack_claim(&self.key, offset, attempts, Instant::now(), deadline)
                .await
                .map_err(retryable_unsettled),
            Settle::Nack { delay, attempts } => {
                self.groups
                    .nack_after(&self.key, offset, attempts, delay, Instant::now(), deadline)
                    .await
            }
            Settle::DeadLetter => {
                match self.groups.dead_letter(&self.key, offset, deadline).await {
                    Ok(true) => Ok(()),
                    Ok(false) => {
                        return Err(ClientError::invalid(format!(
                            "offset {offset} of {group} is already finished, so it was not dead-lettered"
                        )));
                    }
                    Err(err) => Err(err),
                }
            }
        };
        self.stale_or(settled).await
    }

    pub(super) async fn extend(
        &self,
        offset: u64,
        attempts: u32,
        by: Duration,
    ) -> Result<(), ClientError> {
        let claimed = self.inherit(offset, self.deadline()).await?;
        if let Some(log) = &self.log {
            super::refuse_non_record(log, offset, claimed).await?;
        }
        let extended = self
            .groups
            .extend(
                &self.key,
                offset,
                attempts,
                by,
                Instant::now(),
                self.deadline(),
            )
            .await;
        self.stale_or(extended).await
    }

    /// A claim handed out before this term is still the consumer's to
    /// settle, as on the hybrid. Returns whether `offset` is a claim the
    /// group holds.
    async fn inherit(&self, offset: u64, deadline: Instant) -> Result<bool, ClientError> {
        let tail = self.tail().await?;
        self.groups
            .inherit_below(&self.key, tail, offset, deadline)
            .await
            .map_err(broker)
    }

    /// A claim this leader never handed out, on a record in the log, was
    /// handed out by an earlier leader: stale, and delivered again.
    async fn stale_or(&self, settled: felix_broker::Result<()>) -> Result<(), ClientError> {
        let Err(err) = settled else {
            return Ok(());
        };
        if let BrokerError::GroupOffsetNotHandedOut { offset, .. } = err
            && offset < self.tail().await?
        {
            return Err(ClientError::new(
                felix_wire::ErrorCode::StaleClaim,
                format!("{err}; the claim is stale and the record will be delivered again"),
            ));
        }
        Err(broker(err))
    }

    pub(super) async fn dead_letters(&self) -> Result<Vec<u64>, ClientError> {
        self.groups
            .dead_letters(&self.key, self.deadline())
            .await
            .map_err(broker)
    }

    pub(super) async fn manage_dead_letter(
        &self,
        offset: u64,
        redrive: bool,
    ) -> Result<bool, ClientError> {
        // A discard frees no log bytes and writes an entry, as a poll does.
        self.admit(match redrive {
            true => GroupRequest::Reposition,
            false => GroupRequest::Consume,
        })
        .map_err(broker)?;
        let deadline = self.deadline();
        if redrive {
            self.groups.redrive(&self.key, offset, deadline).await
        } else {
            self.groups.discard(&self.key, offset, deadline).await
        }
        .map_err(broker)
    }

    pub(super) async fn seek(
        &self,
        publish_ctx: &PublishContext,
        start: StartPosition,
        if_new: bool,
        new_claims: felix_broker::ClaimsSetting,
    ) -> Result<felix_broker::Seek, ClientError> {
        let earliest = self.log.as_ref().map_or(0, |log| log.readable_base());
        // The tail a client sees is the records' end (see `describe`); the
        // group entries past it hold no record, so latest stops there too.
        let end = self.confirmed_end(publish_ctx).await?;
        let latest = publish_ctx.engine.records_end(&self.shard, end);
        let offset = super::seek_offset(start, earliest, latest, self.key.shard)?;
        // A group kept in memory takes no claims setting (see `configure`).
        let new_claims = match self.log {
            Some(_) => new_claims,
            None => felix_broker::ClaimsSetting::Leader,
        };
        self.groups
            // Consumers create their group on every start, so one that is
            // there already is not refused.
            .seek(
                &self.key,
                offset,
                if_new,
                new_claims,
                self.deadline(),
                || self.admit(GroupRequest::Reposition),
            )
            .await
            .map_err(broker)
    }

    pub(super) async fn describe(
        &self,
        publish_ctx: &PublishContext,
    ) -> Result<(felix_broker::GroupSnapshot, u64), ClientError> {
        let mut snapshot = self
            .groups
            .describe(&self.key, self.deadline())
            .await
            .map_err(broker)?;
        // Group writes are entries of the shard's log but hold no record, so
        // the tail stops before the trailing ones, as on the hybrid. A poll
        // settles the trailing ones too, so the cursor can pass that point;
        // it then reports the records' end, which is still true of it. The
        // describe ran a read index, so the end covers every acknowledged
        // publish.
        let end = self.read_end(publish_ctx).await?;
        let records_end = publish_ctx.engine.records_end(&self.shard, end);
        if let Some(committed) = snapshot.committed.as_mut() {
            *committed = (*committed).min(records_end);
        }
        Ok((snapshot, records_end))
    }

    pub(super) async fn delete(&self) -> Result<bool, ClientError> {
        self.admit(GroupRequest::Consume).map_err(broker)?;
        self.groups
            .delete(&self.key, self.deadline())
            .await
            .map_err(broker)
    }

    pub(super) async fn configure(
        &self,
        claims: felix_broker::ClaimsSetting,
    ) -> Result<felix_broker::ClaimsSetting, ClientError> {
        // Claims on an in-memory shard are its memory group's alone, and go
        // with it, so there is no setting to keep.
        if self.log.is_none() {
            return Err(ClientError::invalid(format!(
                "shard {} of {} is kept in memory, so its groups hold claims in memory and take no claims setting",
                self.key.shard, self.key.stream
            ))
            .with_retry(felix_wire::RetryClass::Fatal));
        }
        self.groups
            .configure(&self.key, claims, self.deadline(), || {
                self.admit(GroupRequest::Reposition)
            })
            .await
            .map_err(broker)
    }
}

/// A poll that failed. Only a later one whose leadership moved answers empty;
/// any other failure reaches the consumer.
pub(super) fn failed(
    first: bool,
    refused: ClientError,
    moved: bool,
) -> Result<Vec<GroupRecord>, ClientError> {
    if moved && !first {
        Ok(Vec::new())
    } else {
        Err(refused)
    }
}

/// Whether `err` says this broker stopped leading the shard.
pub(super) fn moved(err: &BrokerError) -> bool {
    matches!(
        err,
        BrokerError::StateNotReadable(felix_broker::NotReadable::Refused)
    )
}

fn is_ready<F: std::future::Future<Output = ()>>(fut: &mut std::pin::Pin<&mut F>) -> bool {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    fut.as_mut().poll(&mut cx).is_ready()
}

/// An ack or poll whose entries may still commit, answered as retryable
/// rather than outcome unknown: acking a record again is harmless (it writes
/// nothing new, or an ack the table already holds), and a claim nobody was
/// told about only holds its records until it lapses, so the client resends
/// it. The codes are the ones a read-index failure before the write gives.
pub(super) fn retryable_unsettled(err: BrokerError) -> BrokerError {
    match err {
        BrokerError::WriteUnsettled {
            timed_out: true, ..
        } => BrokerError::ProposalsStalled {
            waited: Duration::ZERO,
        },
        BrokerError::WriteUnsettled { .. } => {
            BrokerError::StateNotReadable(felix_broker::NotReadable::Refused)
        }
        other => other,
    }
}

fn broker(err: BrokerError) -> ClientError {
    ClientError::from_broker(&err, err.to_string())
}
