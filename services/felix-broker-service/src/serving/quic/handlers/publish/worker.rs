//! What a publish does once the scheduler hands it to an executor, and the
//! publish context every connection derives its own from.

use felix_common::random::HashMap;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use felix_broker::Broker;
use felix_replication::engine::Engine;
use parking_lot::Mutex;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::task::TaskTracker;

use super::admission::ConnId;
use super::direct::first_offset;
use super::scheduler::{LaneGuard, PublishScheduler};
use super::{ConnLimits, IdentityKey, PublishAdmission, PublishContext, PublishJob, PublishTarget};
use crate::config::BrokerConfig;
use crate::serving::quic::ClusterContext;
use crate::serving::quic::client_error::ClientError;
use crate::serving::quic::handlers::subscribe::WriterLaneManager;
use crate::serving::quic::preauth::PreAuthGate;
use crate::shards::ShardKey;
use crate::shards::lifecycle::fence::{self, FenceGuard};
use crate::shards::routing::RaftShard;

/// The publish context with untracked executors, for tests that do not drain.
#[cfg(test)]
pub(crate) fn build_publish_context(
    broker: Arc<Broker>,
    config: &BrokerConfig,
    cluster: ClusterContext,
) -> PublishContext {
    build_tracked_publish_context(broker, config, cluster, &TaskTracker::new())
}

/// Start the publish scheduler and build the context that feeds it, with the
/// executors and every task they hand work to tracked by `work`.
///
/// The scheduler closes once every context using it is gone, and its
/// executors exit when what is queued has run, so once the connections have
/// ended, closing `work` and waiting on it waits for every queued publish to
/// be settled. A publish acknowledged on enqueue is only safe on a clean stop
/// if the drain waits for it.
pub(crate) fn build_tracked_publish_context(
    broker: Arc<Broker>,
    config: &BrokerConfig,
    cluster: ClusterContext,
    work: &TaskTracker,
) -> PublishContext {
    let ClusterContext {
        engine,
        peers,
        lease,
        client_endpoints,
    } = cluster;
    let ingress = engine.serving().cloned();
    let quorum_timeout = std::time::Duration::from_millis(config.publish_quorum_timeout_ms.max(1));
    // Process-wide, not per connection: executors bound how many publishes
    // are inside broker state at once, and one pool per connection turned
    // more publisher connections into lock contention there.
    let shards = crate::serving::core_shards::global_shards(config);
    let executors = config.pub_workers_per_conn.max(1);
    let share = config.pub_queue_depth.max(1);
    let scheduler = Arc::new(PublishScheduler::new(
        shards.as_ref().map_or(1, |shards| shards.len()),
        // `pub_queue_depth` per executor in all, and one executor's worth
        // guaranteed to every tenant.
        share.saturating_mul(executors),
        share,
    ));
    let lanes = Arc::new(LaneWork {
        broker,
        peers: peers.clone(),
        engine: Arc::clone(&engine),
        ingress: ingress.clone(),
        quorum_timeout,
        // A forward that outlasts this is cut off with its own answer rather
        // than the waiter's -- see `BrokerConfig::forward_budget`.
        forward_budget: config.forward_budget(),
        flush_concurrency: config.pub_flush_concurrency.max(1),
        flush_slots: Mutex::new(FlushSlots::default()),
        waiting: Arc::default(),
        work: work.clone(),
    });
    for (index, partition) in scheduler.partitions().iter().enumerate() {
        let runtime = shards
            .as_ref()
            .map(|shards| shards.handle_for(index as u64).clone());
        for executor in 0..executors {
            let partition = Arc::clone(partition);
            let lanes = Arc::clone(&lanes);
            let make_executor = move || {
                let partition = Arc::clone(&partition);
                let lanes = Arc::clone(&lanes);
                async move {
                    while let Some((job, lane)) = partition.next().await {
                        lanes.run(job, lane).await;
                        // With a backlog queued, `next` and an in-memory
                        // publish never suspend, so without this the executor
                        // fans out job after job while the subscriber feeders
                        // it just woke wait for its thread, and their bounded
                        // queues overflow however fast the subscribers read.
                        tokio::task::yield_now().await;
                    }
                }
            };
            work.spawn(supervise(
                index * executors + executor,
                runtime.clone(),
                make_executor,
            ));
        }
    }
    PublishContext {
        ingress,
        peers,
        lease,
        lease_headroom: lease_headroom(config),
        client_endpoints,
        engine,
        quorum_timeout,
        scheduler,
        wait_timeout: Duration::from_millis(config.publish_queue_wait_timeout_ms),
        admission: Arc::new(PublishAdmission::new(config.pub_inflight_bytes)),
        // Placeholder; `handle_connection` replaces this (and `identity`/`lane_manager`)
        // with fresh per-connection instances before this context is used by any stream on
        // that connection. These template values are never themselves shared across
        // connections.
        conn_admission: Arc::new(PublishAdmission::new(config.conn_publish_ceiling())),
        identity: ConnLimits::new(config).share(IdentityKey::default()),
        lane_manager: WriterLaneManager::new(config),
        ingress_wait: config.pub_ingress_wait,
        preauth: Arc::new(PreAuthGate::new(config)),
        // The accept loop swaps in the broker-wide instance.
        tenant_rates: Arc::new(crate::serving::limits::TenantRates::new(&config.limits)),
        publish_window: 0,
        ack_durable_on_commit: config.ack_durable_on_commit,
        parked: None,
    }
}

/// A producer's turn on its way.
type Turn = std::pin::Pin<Box<dyn Future<Output = felix_broker::ProducerTurn> + Send>>;

/// A connection's publishes to one stream shard.
type Place = (ConnId, u64);

/// The publishes queued behind an idempotent batch of their own connection
/// that waits, off its lane, for its producer's turn on a Raft shard.
///
/// A queued job keeps its admission permit, so a connection queues no more
/// here than its byte budget lets it have in flight.
#[derive(Default)]
struct Waiting {
    lines: Mutex<HashMap<Place, VecDeque<PublishJob>>>,
}

impl Waiting {
    /// Queue `job` behind the batch its connection has waiting on the
    /// shard, or hand it back when none is.
    fn join(&self, place: Place, job: PublishJob) -> Option<PublishJob> {
        match self.lines.lock().get_mut(&place) {
            Some(line) => {
                line.push_back(job);
                None
            }
            None => Some(job),
        }
    }

    /// Whether a line is open at `place`.
    fn holds(&self, place: Place) -> bool {
        self.lines.lock().contains_key(&place)
    }

    /// Start a line at `place`. Called on the shard's lane, like `join`.
    fn open(self: &Arc<Self>, place: Place) -> Line {
        self.lines.lock().insert(place, VecDeque::new());
        Line {
            waiting: Arc::clone(self),
            place,
            closed: false,
        }
    }
}

/// One connection's line behind its waiting batch, as the task that
/// proposes them holds it.
struct Line {
    waiting: Arc<Waiting>,
    place: Place,
    closed: bool,
}

impl Line {
    /// The next job queued, or `None` with the line closed, so the
    /// connection's next publish is proposed on its lane again.
    fn next(&mut self) -> Option<PublishJob> {
        let mut lines = self.waiting.lines.lock();
        let next = lines.get_mut(&self.place).and_then(VecDeque::pop_front);
        if next.is_none() {
            lines.remove(&self.place);
            self.closed = true;
        }
        next
    }
}

impl Drop for Line {
    /// A line left open by a task that ended early would queue the
    /// connection's publishes to the shard forever.
    fn drop(&mut self) {
        if !self.closed {
            self.waiting.lines.lock().remove(&self.place);
        }
    }
}

/// The line `job` would wait in: its connection's, on its stream shard.
fn place_of(job: &PublishJob) -> Option<Place> {
    let connection = job.admission_permit.as_ref()?.connection()?;
    let (PublishTarget::Resolved { handle, .. } | PublishTarget::Idempotent { handle, .. }) =
        &job.target
    else {
        return None;
    };
    Some((connection, handle.id()))
}

/// What a job does on its lane, and everything it needs to do it.
///
/// Each kind of job holds its lane only as long as order requires, and an
/// executor only as long as that takes without waiting on anything slow.
/// The rest is handed to a task, so the lane's next job, and every other
/// lane, go on without it.
struct LaneWork {
    broker: Arc<Broker>,
    peers: Option<Arc<felix_replication::peer::PeerPool>>,
    engine: Arc<crate::shards::routing::StreamEngine>,
    ingress: Option<Arc<crate::shards::routing::IngressRouter>>,
    quorum_timeout: Duration,
    forward_budget: Duration,
    flush_concurrency: usize,
    flush_slots: Mutex<FlushSlots>,
    waiting: Arc<Waiting>,
    work: TaskTracker,
}

impl LaneWork {
    async fn run(self: &Arc<Self>, mut job: PublishJob, lane: LaneGuard) {
        let held = job.fenced.take();
        if let PublishTarget::Resolved {
            shard: Some(shard), ..
        }
        | PublishTarget::Idempotent {
            shard: Some(shard), ..
        } = &job.target
            && let Some(raft) = self.engine.raft_shard(shard)
        {
            return self.publish_on_raft(job, lane, raft);
        }
        match &job.target {
            PublishTarget::Resolved { handle, .. } if handle.is_durable() => {
                let slots = self.flush_slots(handle.id());
                match Arc::clone(&slots).try_acquire_owned() {
                    Ok(slot) => self.claim(job, held, slot, lane).await,
                    // This shard has as many flushes outstanding as it may.
                    // Wait for one off the executor; the lane stays held,
                    // because the claim still has to go in order.
                    Err(_) => {
                        let this = Arc::clone(self);
                        self.work.spawn(async move {
                            let slot = slots
                                .acquire_owned()
                                .await
                                .expect("flush slots are never closed");
                            this.claim(job, held, slot, lane).await;
                        });
                    }
                }
            }
            PublishTarget::Resolved { .. } => self.publish_in_memory(job, held, lane).await,
            // Held for the sequence check and the append, which are one
            // ordered step and can wait on a rollover, so it runs off the
            // executor. The flush is not ordered and does not hold the lane.
            PublishTarget::Idempotent { .. } => {
                let this = Arc::clone(self);
                self.work
                    .spawn(async move { this.publish_idempotent(job, held, lane).await });
            }
            // Held for the whole round trip. A forward can be retried or
            // redirected, so a later batch sent before this one is answered
            // could land ahead of it. Only this shard's later publishes wait.
            PublishTarget::Forward { target, .. } => match &self.peers {
                Some(pool) => {
                    let pool = Arc::clone(pool);
                    let budget = self.forward_budget;
                    self.work.spawn(async move {
                        let result = forward(&pool, &job, budget).await;
                        drop(lane);
                        settle(job.response, job.acked_on_enqueue, None, result);
                    });
                }
                // The route said forward and there is nothing to forward
                // with. Refusing beats writing another broker's shard locally.
                None => {
                    let refused = ClientError::internal(format!(
                        "no peer transport: this broker cannot forward to {}",
                        target.node_id
                    ))
                    .with_retry(felix_wire::RetryClass::Retry);
                    drop(lane);
                    settle(
                        job.response,
                        job.acked_on_enqueue,
                        None,
                        Err(refused.into()),
                    );
                }
            },
            #[cfg(test)]
            PublishTarget::Named { stream, .. } if stream == tests::PANICKING_STREAM => {
                panic!("injected publish worker panic")
            }
            #[cfg(test)]
            PublishTarget::Named {
                tenant_id,
                namespace,
                stream,
            } => {
                let result = self
                    .broker
                    .publish_batch(tenant_id, namespace, stream, 0, &job.payloads)
                    .await
                    .map(|_| None)
                    .map_err(Into::into);
                drop(lane);
                settle(job.response, job.acked_on_enqueue, None, result);
            }
        }
    }

    /// Claim a durable publish's offsets on its lane, together with the
    /// publishes queued behind it there, then let the lane go and finish the
    /// flush, fanout and quorum wait on a task of its own, so the flushes
    /// overlap and group commit has something to coalesce (#535).
    ///
    /// Claimed together, the jobs are one append, one commit wait and one
    /// fanout, which is most of what an unbatched durable publish costs. Each
    /// still gets its own offsets and its own answer, in lane order.
    async fn claim(
        &self,
        job: PublishJob,
        mut held: Option<FenceGuard>,
        slot: OwnedSemaphorePermit,
        lane: LaneGuard,
    ) {
        let PublishJob {
            target,
            mut payloads,
            headers,
            publisher,
            response,
            acked_on_enqueue,
            admission_permit: _permit,
            fenced: _,
        } = job;
        let PublishTarget::Resolved {
            handle,
            shard,
            generation,
            ..
        } = target
        else {
            unreachable!("only durable local publishes are claimed")
        };
        // Held until the publish is durable and fanned out, so a drained
        // report cannot go out while it is landing. Entering is also the
        // lease check, against the clock: see `fence`.
        let fenced = match fence::enter_or_keep(
            &mut held,
            self.ingress.as_deref(),
            shard.as_ref(),
            generation,
        ) {
            Ok(fenced) => fenced,
            Err(refused) => {
                drop(lane);
                settle(
                    response,
                    acked_on_enqueue,
                    shard.as_ref(),
                    Err(refused.into()),
                );
                return;
            }
        };
        let mut group = ClaimGroup {
            members: vec![GroupMember {
                response,
                acked_on_enqueue,
                records: payloads.len(),
            }],
            fences: vec![fenced],
        };
        // Released with the first job's, when this returns.
        let mut permits = Vec::new();
        // An empty publish claims no offsets, so there is nothing to share. A
        // publish with headers is claimed alone, so the claim's headers stay
        // one per payload without merging two jobs' lists.
        if !payloads.is_empty() && headers.is_none() {
            self.take_queued(
                &handle,
                &shard,
                &lane,
                publisher.as_ref(),
                &mut payloads,
                &mut group,
                &mut permits,
            );
        }
        metrics::histogram!(PUBLISH_CLAIM_JOBS).record(group.members.len() as f64);
        // The only ordered part: offsets are consumed here, so the order
        // claims return in is the order records land on disk.
        felix_storage::hops::mark(felix_storage::hops::Stage::Handed);
        let claimed = self
            .broker
            .claim_publish(&handle, &payloads, publisher.as_ref(), headers.as_deref())
            .await;
        felix_storage::hops::mark(felix_storage::hops::Stage::Written);
        drop(lane);
        let claimed = match claimed {
            Ok(claimed) => claimed,
            Err(err) => {
                group.fail(shard.as_ref(), err.into());
                return;
            }
        };
        let broker = Arc::clone(&self.broker);
        let engine = Arc::clone(&self.engine);
        let quorum_timeout = self.quorum_timeout;
        let ingress = self.ingress.clone();
        self.work.spawn(async move {
            let ClaimGroup { members, fences } = group;
            // Every member entered the fence at the open generation, which
            // is never below the first's, so the first's covers them all.
            super::direct::finish_claimed(
                &broker,
                &handle,
                shard.as_ref(),
                claimed,
                fences,
                generation,
                &engine,
                quorum_timeout,
                |result| {
                    let result =
                        fence::answer(ingress.as_deref(), shard.as_ref(), generation, result);
                    settle_group(members, shard.as_ref(), result);
                },
            )
            .await;
            drop(slot);
        });
    }

    /// Move the publishes queued on `lane` behind the one being claimed into
    /// its claim, as many as fit. Each is fenced on its own; one the fence
    /// refuses is answered now and left out, as it would have been alone.
    #[allow(clippy::too_many_arguments)]
    fn take_queued(
        &self,
        handle: &felix_broker::StreamHandle,
        shard: &Option<ShardKey>,
        lane: &LaneGuard,
        publisher: Option<&Bytes>,
        payloads: &mut Vec<Bytes>,
        group: &mut ClaimGroup,
        permits: &mut Vec<super::AdmissionPermit>,
    ) {
        let mut bytes = payload_bytes(payloads);
        // A claim records one publisher for all of it.
        let records_publishers = self.broker.records_publishers();
        let taken = lane.take_more(CLAIM_MAX_JOBS - 1, |next, _| {
            let joins = (!records_publishers || next.publisher.as_ref() == publisher)
                && next.headers.is_none()
                && matches!(
                &next.target,
                PublishTarget::Resolved { handle: next_handle, .. } if next_handle.id() == handle.id()
            ) && !next.payloads.is_empty()
                && bytes + payload_bytes(&next.payloads) <= CLAIM_MAX_BYTES;
            if joins {
                bytes += payload_bytes(&next.payloads);
            }
            joins
        });
        for mut next in taken {
            let PublishTarget::Resolved { generation, .. } = &next.target else {
                unreachable!("only plain local publishes join a claim")
            };
            let mut held = next.fenced.take();
            match fence::enter_or_keep(
                &mut held,
                self.ingress.as_deref(),
                shard.as_ref(),
                *generation,
            ) {
                Ok(fenced) => {
                    group.members.push(GroupMember {
                        response: next.response,
                        acked_on_enqueue: next.acked_on_enqueue,
                        records: next.payloads.len(),
                    });
                    group.fences.push(fenced);
                    permits.extend(next.admission_permit);
                    payloads.append(&mut next.payloads);
                }
                Err(refused) => settle(
                    next.response,
                    next.acked_on_enqueue,
                    shard.as_ref(),
                    Err(refused.into()),
                ),
            }
        }
    }

    /// A publish to a shard a Raft group runs. Proposed on the lane, so the
    /// group's order is the lane's, and answered off the lane: at its commit
    /// (a written majority on a relaxed `Quorum` stream), or for a `Leader` stream once it is on the leader's log inside the
    /// group's leader lease.
    /// It never enters the hybrid's fence or touches its log.
    ///
    /// An idempotent batch whose producer's turn is taken cannot be
    /// proposed yet. The lane is not held for that wait: it lasts until the
    /// producer's batch before is on this broker's log, and every other
    /// publish to the shard would wait with it. The batch waits off the
    /// lane instead, and the later publishes of its own connection to the
    /// shard queue behind it ([`Waiting`]), because a connection's
    /// publishes to a shard are committed in the order they were read.
    fn publish_on_raft(self: &Arc<Self>, job: PublishJob, lane: LaneGuard, raft: RaftShard) {
        let place = place_of(&job);
        let job = match place {
            Some(place) => self.waiting.join(place, job),
            None => Some(job),
        };
        // A job that goes now uses the group `run` found. One queued behind
        // its connection's earlier publish looks it up again at its turn.
        let Some((job, turn)) =
            job.and_then(|job| self.propose_on_raft(job, Some(&lane), Some(&raft)))
        else {
            return;
        };
        let this = Arc::clone(self);
        match place {
            Some(place) => {
                let line = self.waiting.open(place);
                drop(lane);
                self.work
                    .spawn(async move { this.propose_in_line(line, job, turn).await });
            }
            // A job that names no connection has nothing to queue the
            // publishes behind it under, so the lane keeps them in order.
            // Only tests get here: control/batch.rs, control/message.rs,
            // control/binary.rs and uni.rs build their jobs with no permit,
            // and ingress `enqueue` attaches one to every job it queues.
            None => {
                self.work.spawn(async move {
                    let turn = turn.await;
                    this.propose_at_turn(job, turn);
                    drop(lane);
                });
            }
        }
    }

    /// Propose `job` to its shard's Raft group and leave its answer to a
    /// task, or hand it back with the producer's turn it has to wait for.
    /// The turn's place in the producer's line is already taken.
    ///
    /// Proposed on its `lane`, a plain publish takes the plain publishes
    /// queued behind it into its proposal (`take_queued_on_raft`). `raft`
    /// is the group `run` found, held for the whole proposal.
    fn propose_on_raft(
        self: &Arc<Self>,
        mut job: PublishJob,
        lane: Option<&LaneGuard>,
        raft: Option<&RaftShard>,
    ) -> Option<(PublishJob, Turn)> {
        let (handle, shard, term) = match &job.target {
            PublishTarget::Resolved {
                handle,
                shard: Some(shard),
                generation,
                ..
            } => (handle, shard, *generation),
            PublishTarget::Idempotent {
                handle,
                shard: Some(_),
                producer_id,
                ..
            } => {
                // Refused here, not at its turn, so a batch that is never
                // written waits for nothing and holds nothing up. The
                // number of records is the engine's to check: a batch of
                // several may be one the log already holds.
                let mut turn: Turn = Box::pin(self.broker.producer_turn(handle, *producer_id));
                // The first poll takes the place in the producer's line.
                return match futures::FutureExt::now_or_never(turn.as_mut()) {
                    Some(turn) => {
                        self.propose_at_turn(job, turn);
                        None
                    }
                    None => Some((job, turn)),
                };
            }
            _ => unreachable!("only local publishes with a shard are proposed"),
        };
        let mut payloads = std::mem::take(&mut job.payloads);
        let mut members = vec![GroupMember {
            response: job.response.take(),
            acked_on_enqueue: job.acked_on_enqueue,
            records: payloads.len(),
        }];
        let mut permits = Vec::new();
        // As on the hybrid, a publish with headers is proposed alone.
        if let Some(lane) = lane
            && job.headers.is_none()
            && !payloads.is_empty()
        {
            self.take_queued_on_raft(
                handle,
                term,
                lane,
                job.publisher.as_ref(),
                &mut payloads,
                &mut members,
                &mut permits,
            );
            metrics::histogram!(PUBLISH_CLAIM_JOBS).record(members.len() as f64);
        }
        let attribution = felix_broker::Attribution {
            publisher: job.publisher.take(),
            headers: job.headers.take(),
        };
        felix_storage::hops::mark(felix_storage::hops::Stage::Handed);
        let timeout = self.quorum_timeout;
        let proposed = match raft {
            Some(raft) => self.engine.publish_to_raft(
                raft,
                &self.broker,
                handle,
                shard,
                term,
                payloads,
                attribution,
                timeout,
            ),
            None => self
                .engine
                .publish_on_raft(
                    &self.broker,
                    handle,
                    shard,
                    term,
                    payloads,
                    attribution,
                    timeout,
                )
                .unwrap_or(Err(crate::shards::routing::RaftRefusal::NotLeading {
                    term,
                })),
        }
        .map_err(crate::shards::routing::RaftRefusal::into_anyhow);
        match proposed {
            Ok(proposed) => {
                let proposed = if self.bound_in_acks(&members) {
                    proposed.without_deadline()
                } else {
                    proposed
                };
                // The delivery is finished on this task once the publishers
                // are answered: one task per proposal, not two. The permits
                // are held until then, as each job's own would be. The job
                // goes with it, shard key and all, so the key is not copied
                // for the answer.
                self.work.spawn(async move {
                    proposed
                        .complete_then(|result| {
                            settle_group(members, job.target.shard(), result.map_err(Into::into));
                        })
                        .await;
                    drop((job, permits));
                });
            }
            Err(err) => settle_group(members, job.target.shard(), Err(err)),
        }
        None
    }

    /// Have each member's control stream time its ack out, at the quorum
    /// wait and with the engine's error, if every member's reply can be
    /// timed out there. True then, and the proposal needs no engine timer.
    ///
    /// Otherwise nothing is armed and the proposal keeps its engine
    /// deadline, which answers every member. Either way each member has
    /// exactly one bound. Decided for all members before any is armed: a
    /// member armed here while the deadline stays would have two bounds.
    fn bound_in_acks(&self, members: &[GroupMember]) -> bool {
        let all = members.iter().all(|member| {
            member
                .response
                .as_ref()
                .is_some_and(super::PublishReply::can_answer_within)
        });
        if all {
            let timed_out =
                |timeout| crate::shards::routing::RaftPublish::timed_out(timeout).into();
            for reply in members.iter().filter_map(|member| member.response.as_ref()) {
                reply.answer_within(self.quorum_timeout, timed_out);
            }
        }
        all
    }

    /// Move the plain publishes queued on `lane` behind the one being
    /// proposed into its proposal, as many as fit. They become one batch:
    /// consecutive offsets, one answer at the point the last record reaches,
    /// sliced per publish by [`settle_group`].
    ///
    /// Only what is already queued joins, so a lone publish waits for
    /// nothing. Taking stops at the first job that cannot join, so lane
    /// order holds.
    #[allow(clippy::too_many_arguments)]
    fn take_queued_on_raft(
        &self,
        handle: &felix_broker::StreamHandle,
        term: u64,
        lane: &LaneGuard,
        publisher: Option<&Bytes>,
        payloads: &mut Vec<Bytes>,
        members: &mut Vec<GroupMember>,
        permits: &mut Vec<super::AdmissionPermit>,
    ) {
        let mut bytes = payload_bytes(payloads);
        let records_publishers = self.broker.records_publishers();
        let taken = lane.take_more(CLAIM_MAX_JOBS - 1, |next, _| {
            let joins = joins_raft_proposal(
                next,
                handle,
                term,
                publisher,
                records_publishers,
                bytes,
                &self.waiting,
            );
            if joins {
                bytes += payload_bytes(&next.payloads);
            }
            joins
        });
        for mut next in taken {
            members.push(GroupMember {
                response: next.response.take(),
                acked_on_enqueue: next.acked_on_enqueue,
                records: next.payloads.len(),
            });
            permits.extend(next.admission_permit.take());
            payloads.append(&mut next.payloads);
        }
    }

    /// Propose an idempotent batch whose producer's `turn` has come, and
    /// leave its answer to a task.
    fn propose_at_turn(self: &Arc<Self>, mut job: PublishJob, turn: felix_broker::ProducerTurn) {
        let PublishTarget::Idempotent {
            handle,
            shard: Some(shard),
            generation,
            sequence,
            reuse,
            ..
        } = &job.target
        else {
            unreachable!("only idempotent publishes with a shard wait for a turn")
        };
        let term = *generation;
        let proposed = self
            .engine
            .publish_idempotent_on_raft(
                &self.broker,
                handle,
                shard,
                term,
                turn,
                *sequence,
                *reuse,
                std::mem::take(&mut job.payloads),
                felix_broker::Attribution {
                    publisher: job.publisher.take(),
                    headers: job.headers.take(),
                },
                self.quorum_timeout,
            )
            .unwrap_or(Err(crate::shards::routing::RaftRefusal::NotLeading {
                term,
            }))
            .map_err(crate::shards::routing::RaftRefusal::into_anyhow);
        let shard = shard.clone();
        match proposed {
            Ok(proposed) => {
                // Answered first, then the delivery is finished on this task.
                self.work.spawn(async move {
                    proposed
                        .complete_then(|result| {
                            let result = result.map(|offsets| offsets.map(|(first, _)| first));
                            settle(
                                job.response,
                                job.acked_on_enqueue,
                                Some(&shard),
                                result.map_err(Into::into),
                            );
                        })
                        .await;
                });
            }
            Err(err) => settle(job.response, job.acked_on_enqueue, Some(&shard), Err(err)),
        }
    }

    /// Propose `job` once its producer's `turn` comes, then what its
    /// connection queued behind it meanwhile, in the order it was read.
    async fn propose_in_line(
        self: &Arc<Self>,
        mut line: Line,
        mut job: PublishJob,
        mut turn: Turn,
    ) {
        loop {
            self.propose_at_turn(job, turn.await);
            loop {
                let Some(next) = line.next() else {
                    return;
                };
                if let Some(waits) = self.propose_on_raft(next, None, None) {
                    (job, turn) = waits;
                    break;
                }
            }
        }
    }

    /// An ephemeral stream's publish has no flush to wait for, so it runs on
    /// the executor; only a quorum wait is handed off.
    async fn publish_in_memory(
        &self,
        job: PublishJob,
        mut held: Option<FenceGuard>,
        lane: LaneGuard,
    ) {
        let PublishTarget::Resolved {
            handle,
            shard,
            generation,
            ..
        } = &job.target
        else {
            unreachable!("only local publishes are written here")
        };
        // The commit fence, and the authoritative lease check. Everything
        // between admission and here can take arbitrarily long -- a full
        // queue, a slow fsync, a suspended process -- so a lease that was
        // valid on the way in may have lapsed, and a broker that writes after
        // losing it is writing a shard someone else may lead.
        let entered = match fence::enter_or_keep(
            &mut held,
            self.ingress.as_deref(),
            shard.as_ref(),
            *generation,
        ) {
            Ok(fenced) => self
                .engine
                .write_in_memory(
                    shard.as_ref(),
                    *generation,
                    &job.payloads,
                    job.headers.as_deref(),
                )
                .await
                .map(|turn| (fenced, turn))
                .map_err(anyhow::Error::from),
            Err(refused) => Err(refused.into()),
        };
        let published = match entered {
            Err(refused) => Err(refused),
            // On the engine a write is answered once it is in the group's
            // log, at either consistency level.
            Ok((fenced, turn))
                if handle.consistency() != felix_broker::ConsistencyLevel::Quorum
                    || turn.on_engine() =>
            {
                // Answered before the fanout, as a durable publish is. The
                // lane and the group's turn are held until the fanout is
                // done: they keep an in-memory stream's deliveries in
                // publish order.
                let response = job.response;
                let acked_on_enqueue = job.acked_on_enqueue;
                let ingress = self.ingress.as_deref();
                let turn_ref = &turn;
                let answer = |published: felix_broker::Result<felix_broker::PublishOutcome>| {
                    let result = published
                        .map(|outcome| first_offset(&outcome))
                        .map_err(Into::into);
                    let result = turn_ref.answer(ingress, shard.as_ref(), *generation, result);
                    settle(response, acked_on_enqueue, shard.as_ref(), result);
                };
                match self
                    .broker
                    .claim_publish(
                        handle,
                        &job.payloads,
                        job.publisher.as_ref(),
                        job.headers.as_deref(),
                    )
                    .await
                {
                    Ok(claimed) => {
                        self.broker
                            .complete_publish_answering(claimed, answer)
                            .await;
                    }
                    Err(err) => answer(Err(err)),
                }
                drop(fenced);
                drop(turn);
                drop(lane);
                return;
            }
            Ok((fenced, _fenced_turn)) => {
                let published = self
                    .broker
                    .publish_batch_with_outcome(
                        handle,
                        &job.payloads,
                        job.publisher.as_ref(),
                        job.headers.as_deref(),
                    )
                    .await;
                drop(fenced);
                published.map_err(anyhow::Error::from)
            }
        };
        drop(lane);
        match published {
            Ok(outcome) if handle.consistency() == felix_broker::ConsistencyLevel::Quorum => {
                let handle = handle.clone();
                let shard = shard.clone();
                let engine = Arc::clone(&self.engine);
                let quorum_timeout = self.quorum_timeout;
                let generation = *generation;
                let ingress = self.ingress.clone();
                self.work.spawn(async move {
                    let result = engine
                        .await_commit(
                            &handle,
                            shard.as_ref(),
                            &outcome,
                            generation,
                            quorum_timeout,
                        )
                        .await
                        .map(|()| first_offset(&outcome));
                    let result =
                        fence::answer(ingress.as_deref(), shard.as_ref(), generation, result);
                    settle(job.response, job.acked_on_enqueue, shard.as_ref(), result);
                });
            }
            Ok(outcome) => settle(
                job.response,
                job.acked_on_enqueue,
                shard.as_ref(),
                fence::answer(
                    self.ingress.as_deref(),
                    shard.as_ref(),
                    *generation,
                    Ok(first_offset(&outcome)),
                ),
            ),
            Err(err) => settle(job.response, job.acked_on_enqueue, shard.as_ref(), Err(err)),
        }
    }

    async fn publish_idempotent(
        &self,
        job: PublishJob,
        mut held: Option<FenceGuard>,
        lane: LaneGuard,
    ) {
        let PublishTarget::Idempotent {
            handle,
            shard,
            generation,
            producer_id,
            sequence,
            reuse,
            ..
        } = &job.target
        else {
            unreachable!("only idempotent publishes are written here")
        };
        // The same commit fence as a plain publish: see above.
        let entered = match fence::enter_or_keep(
            &mut held,
            self.ingress.as_deref(),
            shard.as_ref(),
            *generation,
        ) {
            Ok(fenced) if handle.is_durable() => Ok((fenced, None)),
            Ok(fenced) => self
                .engine
                .write_in_memory(
                    shard.as_ref(),
                    *generation,
                    &job.payloads,
                    job.headers.as_deref(),
                )
                .await
                .map(|turn| (fenced, Some(turn)))
                .map_err(anyhow::Error::from),
            Err(refused) => Err(refused.into()),
        };
        // On the engine the group's turn is held through the fanout and
        // checks the answer; it goes after the claim, as the fence does.
        let mut turn = None;
        let published = match entered {
            Err(refused) => {
                drop(lane);
                Err(refused)
            }
            Ok((fenced, held)) => {
                turn = held;
                // Only the check and the claim are ordered. Once claimed the
                // log answers the sequence as held, so the producer's next
                // batch goes on without waiting for this one's flush, and
                // group commit can take several of them at once.
                let claimed = self
                    .broker
                    .claim_batch_idempotent(
                        handle,
                        *producer_id,
                        *sequence,
                        &job.payloads,
                        *reuse,
                        job.publisher.as_ref(),
                        job.headers.as_deref(),
                    )
                    .await;
                drop(lane);
                let published = match claimed {
                    Ok(claimed) => self.broker.complete_idempotent(claimed).await,
                    Err(err) => Err(err),
                };
                drop(fenced);
                published.map_err(anyhow::Error::from)
            }
        };
        let result = match published {
            // A duplicate waits on the same quorum the original did: its
            // offsets are the original's, and the answer must mean the same
            // thing, so it reports the original's offset too.
            Ok(idempotent) => self
                .engine
                .await_commit(
                    handle,
                    shard.as_ref(),
                    &idempotent.outcome,
                    *generation,
                    self.quorum_timeout,
                )
                .await
                .map(|()| first_offset(&idempotent.outcome)),
            Err(err) => Err(err),
        };
        let result = match &turn {
            Some(turn) => turn.answer(self.ingress.as_deref(), shard.as_ref(), *generation, result),
            None => fence::answer(self.ingress.as_deref(), shard.as_ref(), *generation, result),
        };
        drop(turn);
        settle(job.response, job.acked_on_enqueue, shard.as_ref(), result);
    }

    /// The flush slots of the shard with this handle id.
    fn flush_slots(&self, handle_id: u64) -> Arc<Semaphore> {
        self.flush_slots
            .lock()
            .get_or_insert(handle_id, self.flush_concurrency)
    }
}

/// Per-shard semaphores bounding durable publishes awaiting their flush.
///
/// Per shard rather than per executor, so one shard with a slow device uses
/// up its own slots and nobody else's.
#[derive(Default)]
struct FlushSlots {
    slots: HashMap<u64, Arc<Semaphore>>,
    /// Map size at which to next sweep out shards with nothing in flight.
    prune_at: usize,
}

impl FlushSlots {
    fn get_or_insert(&mut self, handle_id: u64, permits: usize) -> Arc<Semaphore> {
        if let Some(slots) = self.slots.get(&handle_id) {
            return Arc::clone(slots);
        }
        // Kept while a shard has flushes in flight, so the bound holds across
        // a lane that empties and refills; swept in bulk so the map tracks
        // busy shards, not every shard ever written.
        if self.slots.len() >= self.prune_at {
            self.slots
                .retain(|_, slots| slots.available_permits() < permits);
            self.prune_at = (self.slots.len() * 2).max(FLUSH_SLOTS_PRUNE_MIN);
        }
        let slots = Arc::new(Semaphore::new(permits));
        self.slots.insert(handle_id, Arc::clone(&slots));
        slots
    }
}

/// Below this many shards the flush-slot map is not worth sweeping.
const FLUSH_SLOTS_PRUNE_MIN: usize = 1024;

/// Most publishes one claim takes from its lane, the first included.
const CLAIM_MAX_JOBS: usize = 64;
/// Most payload bytes the publishes joining a claim may bring it to. The first
/// is claimed whatever its size.
const CLAIM_MAX_BYTES: usize = 1024 * 1024;

/// Publishes per durable claim. Close to 1 means the lanes are not backing up.
const PUBLISH_CLAIM_JOBS: &str = "felix_broker_publish_claim_jobs";

/// Publishes claimed as one append, in lane order.
struct ClaimGroup {
    members: Vec<GroupMember>,
    /// Every member's place in the write fence, held until the group is
    /// durable and fanned out.
    fences: Vec<Option<FenceGuard>>,
}

impl ClaimGroup {
    /// Answer every member with the claim's error: nothing was appended.
    fn fail(self, shard: Option<&ShardKey>, err: anyhow::Error) {
        settle_group(self.members, shard, Err(err));
    }
}

/// One publish in a [`ClaimGroup`].
struct GroupMember {
    response: Option<super::PublishReply>,
    acked_on_enqueue: bool,
    records: usize,
}

/// Answer a group's members in order from the group's result. On success
/// each gets the offset of its own first record; on failure each gets the
/// same error, because the members were one append, one flush and one quorum
/// wait, and none of them can have succeeded without the rest.
fn settle_group(members: Vec<GroupMember>, shard: Option<&ShardKey>, result: super::PublishResult) {
    match result {
        Ok(first) => {
            let mut next = first;
            for member in members {
                let records = member.records as u64;
                settle(member.response, member.acked_on_enqueue, shard, Ok(next));
                next = next.map(|offset| offset + records);
            }
        }
        // Alone, the error goes out as it came, so a single publish is
        // answered exactly as before claims were grouped.
        Err(err) if members.len() == 1 => {
            let member = members.into_iter().next().expect("one member");
            settle(member.response, member.acked_on_enqueue, shard, Err(err));
        }
        Err(err) => {
            let shared = ClientError::from_anyhow(&err);
            for member in members {
                settle(
                    member.response,
                    member.acked_on_enqueue,
                    shard,
                    Err(shared.clone().into()),
                );
            }
        }
    }
}

/// Whether `next`, queued behind a plain publish proposed to a Raft shard,
/// may join its proposal, which then holds `bytes` of payload. Anything not
/// listed here is refused, so a new kind of job is proposed alone until it
/// is added on purpose. It joins only if:
///
/// - it is a plain local publish (`Resolved`). Idempotent batches carry
///   producer marks and wait for their producer's turn; forwards are not
///   ours to write.
/// - it is for the same stream shard, admitted at the same `term`. A term
///   the group moved past is refused, and must be refused alone.
/// - it has no headers and at least one record. A batch stores headers one
///   per record; an empty publish claims no offset.
/// - its publisher is the first's, when publishers are recorded: a batch
///   stores one publisher on every record.
/// - the proposal stays within [`CLAIM_MAX_BYTES`], far below the Raft
///   record limit, so joining cannot make the batch too large.
/// - its connection has no idempotent batch waiting for a turn on the
///   shard: its later publishes queue behind that batch ([`Waiting`]).
///   Lines on the shard open only on its lane, which the caller holds, so
///   none opens before the proposal. Lock order: scheduler, then lines.
///
/// The ack level is the stream's and the timeout the broker's, so every
/// member is answered at the point it would be alone. Every refusal of one
/// publish (authorisation, quotas, rates, payload size) happens at
/// admission, before it is queued.
fn joins_raft_proposal(
    next: &PublishJob,
    handle: &felix_broker::StreamHandle,
    term: u64,
    publisher: Option<&Bytes>,
    records_publishers: bool,
    bytes: usize,
    waiting: &Waiting,
) -> bool {
    let PublishTarget::Resolved {
        handle: next_handle,
        shard: Some(_),
        generation,
        ..
    } = &next.target
    else {
        return false;
    };
    next_handle.id() == handle.id()
        && *generation == term
        && next.headers.is_none()
        && !next.payloads.is_empty()
        && (!records_publishers || next.publisher.as_ref() == publisher)
        && bytes + payload_bytes(&next.payloads) <= CLAIM_MAX_BYTES
        && place_of(next).is_none_or(|place| !waiting.holds(place))
}

fn payload_bytes(payloads: &[Bytes]) -> usize {
    payloads.iter().map(Bytes::len).sum()
}

/// Send a forwarded batch and wait for the owner's answer.
async fn forward(
    pool: &impl felix_replication::peer::PeerRequester,
    job: &PublishJob,
    budget: Duration,
) -> super::PublishResult {
    let PublishTarget::Forward {
        target,
        key,
        ack,
        credential,
    } = &job.target
    else {
        unreachable!("only forwards are forwarded")
    };
    crate::serving::forward::forward_publish(
        pool,
        target,
        key,
        *ack,
        credential,
        job.payloads.clone(),
        job.headers.clone(),
        None,
        budget,
    )
    .await
    .map(|placed| placed.map(|(first, _)| first))
    .map_err(|err| headers_unsupported(err, job.headers.is_some()))
}

/// An owner that cannot take header blocks is refused, never sent the batch
/// without them: the client would think they were kept. The pool declines the
/// frame for an owner that did not offer the capability, and an owner whose
/// own gate is not open yet answers `UnsupportedKind`; either way the batch
/// was not written.
fn headers_unsupported(
    err: crate::serving::forward::ForwardError,
    has_headers: bool,
) -> anyhow::Error {
    use crate::serving::forward::ForwardError;
    match &err {
        ForwardError::Refused {
            code: Some(felix_wire::internal::ErrorCode::UnsupportedKind),
            detail,
            ..
        } if has_headers => {
            // The owner's refusal only travels as text; its message names the
            // feature it still waits on, so name that one to the client.
            let (feature, message) = if detail
                .contains(felix_common::fleet::RAFT_RECORD_HEADERS.name())
            {
                (
                    felix_common::fleet::RAFT_RECORD_HEADERS.name(),
                    "the shard's owner has not finalized `raft_record_headers`; publish without headers or retry once it has",
                )
            } else {
                (
                    felix_common::fleet::RECORD_HEADERS.name(),
                    "the shard's owner does not accept record headers yet; publish without them or to the owner",
                )
            };
            ClientError::from_broker(
                &felix_broker::BrokerError::RecordHeadersNotEnabled { feature },
                message,
            )
            .into()
        }
        _ => err.into(),
    }
}

/// Run a publish executor, starting a fresh one on the same queue whenever it
/// panics.
///
/// An executor that died unsupervised would take its share of the broker's
/// publish throughput with it while `/ready` stayed green. The job it was
/// running is lost -- its client is answered with an error, and its lane
/// guard frees the lane -- but the rest of the queue is served.
async fn supervise<F, Fut>(executor: usize, runtime: Option<tokio::runtime::Handle>, make_worker: F)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    loop {
        let worker = make_worker();
        let joined = match &runtime {
            Some(runtime) => runtime.spawn(worker).await,
            None => tokio::spawn(worker).await,
        };
        match joined {
            // Every sender is gone and the queue is drained.
            Ok(()) => return,
            Err(err) if err.is_panic() => {
                metrics::counter!(PUBLISH_WORKER_RESTARTS_TOTAL).increment(1);
                tracing::error!(
                    executor,
                    "publish executor panicked; starting a replacement"
                );
            }
            // Cancelled: the runtime is shutting down.
            Err(_) => return,
        }
    }
}

/// Publish executors restarted after a panic.
const PUBLISH_WORKER_RESTARTS_TOTAL: &str = "felix_broker_publish_worker_restarts_total";

/// Hand a job's outcome to whoever is waiting for it.
///
/// A job acknowledged on enqueue has nobody waiting, so a failure here means
/// the client holds an ack for a record that was not written. This is the only
/// place that is visible, so it is counted and logged rather than dropped.
fn settle(
    response: Option<super::PublishReply>,
    acked_on_enqueue: bool,
    shard: Option<&ShardKey>,
    result: super::PublishResult,
) {
    felix_storage::hops::mark(felix_storage::hops::Stage::Answered);
    match (response, result) {
        (Some(response), result) => {
            response.send(result);
        }
        (None, Err(err)) if acked_on_enqueue => {
            // `fenced`: the broker lost the shard or its lease first, so nothing
            // was written. `failed`: the write itself went wrong.
            let reason = match ClientError::from_anyhow(&err).code() {
                felix_wire::ErrorCode::ShardUnavailable => "fenced",
                _ => "failed",
            };
            metrics::counter!(ACKED_PUBLISHES_DROPPED_TOTAL, "reason" => reason).increment(1);
            tracing::warn!(
                shard = ?shard,
                reason,
                error = %err,
                "a publish acknowledged on enqueue was not written",
            );
        }
        // Fire-and-forget has nobody to refuse, so a batch the broker will not
        // store with its headers is dropped, counted and logged.
        (None, Err(err))
            if *ClientError::from_anyhow(&err).code()
                == felix_wire::ErrorCode::FeatureNotEnabled =>
        {
            crate::serving::quic::telemetry::count_publish("headers_refused");
            tracing::warn!(
                shard = ?shard,
                error = %err,
                "dropping an unacknowledged publish with record headers"
            );
        }
        // Counted as accepted when it was queued, and nobody is told it
        // was not written.
        (None, Err(err)) => {
            crate::serving::quic::telemetry::count_publish("unacked_failed");
            tracing::debug!(
                shard = ?shard,
                error = %err,
                "an unacknowledged publish was not written"
            );
        }
        (None, Ok(_)) => {}
    }
}

/// Publishes the client was told succeeded when they were queued and that
/// could not then be written, by `reason`.
const ACKED_PUBLISHES_DROPPED_TOTAL: &str = "felix_broker_acked_publishes_dropped_total";

/// How much lease a publish needs left to be acknowledged before it is
/// written: long enough to wait out a full queue and then commit. Derived from
/// the two waits the broker already bounds rather than configured apart from
/// them. A `Leader` publish does not wait for a quorum, so the raw ack wait is
/// the commit allowance, not `ack_wait_timeout()`.
fn lease_headroom(config: &BrokerConfig) -> Duration {
    Duration::from_millis(
        config
            .publish_queue_wait_timeout_ms
            .saturating_add(config.ack_wait_timeout_ms),
    )
}

#[cfg(test)]
mod tests;
