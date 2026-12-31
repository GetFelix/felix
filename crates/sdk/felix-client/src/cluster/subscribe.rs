//! Subscribing through a [`Client`], following each shard to the
//! broker that owns it.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};

use super::follow::ClusterSubscription;
use super::retry::Pace;
use super::sharded::{ShardOffsets, ShardedGroup, ShardedSubscription};
use super::{Attempt, Client, MAX_REDIRECTS, Next, Retrying};
use crate::client::Connection;

impl Client {
    /// Subscribe, following the cluster to whichever broker owns the shard,
    /// and following the shard again whenever it moves.
    ///
    /// A broker that does not own it answers `NotLeader` naming the one that
    /// does; this connects there and asks again. See [`ClusterSubscription`]
    /// for what happens when the shard later moves.
    ///
    /// The client this wrapper holds is **not** replaced. A redirect is about
    /// one shard, not about which broker is generally worth talking to, and
    /// moving every future publish because one stream lives elsewhere would be
    /// a much larger claim than the answer supports.
    pub async fn subscribe(
        self: &Arc<Self>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
    ) -> Result<ClusterSubscription> {
        self.subscribe_from(tenant_id, namespace, stream, None)
            .await
    }

    /// Like [`Client::subscribe`], but starting where the caller says.
    ///
    /// `None` is the tail, identical to `subscribe`. An offset is the first
    /// record the caller has *not* seen, so a client resuming after a
    /// disconnect passes the offset it last handled plus one.
    pub async fn subscribe_from(
        self: &Arc<Self>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        start: Option<felix_wire::StartPosition>,
    ) -> Result<ClusterSubscription> {
        self.subscribe_shard(tenant_id, namespace, stream, 0, start)
            .await
    }

    /// Like [`Client::subscribe_from`], for one chosen shard of a
    /// stream rather than shard 0.
    ///
    /// The subscription follows that shard to its owner and again whenever
    /// it moves, exactly as [`ClusterSubscription`] describes. It reads that
    /// shard only; [`Self::subscribe_sharded`] reads them all.
    ///
    /// A shard past the stream's width is refused by the broker, not
    /// checked here.
    pub async fn subscribe_shard(
        self: &Arc<Self>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        start: Option<felix_wire::StartPosition>,
    ) -> Result<ClusterSubscription> {
        let (client, subscription) = self
            .open_shard(tenant_id, namespace, stream, shard, start)
            .await?;
        Ok(ClusterSubscription::new(
            Arc::clone(self),
            tenant_id,
            namespace,
            stream,
            shard,
            client,
            subscription,
        ))
    }

    /// Subscribe to **every** shard of a stream, merged into one channel.
    ///
    /// A subscription reads one shard, so this opens one per shard and follows
    /// each shard's own redirect to its owner. What comes back states its
    /// ordering guarantee rather than letting a caller infer one: see
    /// [`ShardedSubscription`].
    ///
    /// The shard count is asked of the broker, so this needs one that advertises
    /// `FEATURE_STREAM_SHARDS`. A broker that does not know the stream reports
    /// zero shards and this fails, rather than reading shard 0 and calling it
    /// the stream.
    ///
    /// Fails if **any** shard cannot be opened. A partial subscription looks
    /// exactly like a complete one to everything downstream, which makes quiet
    /// incompleteness the worst of the available answers.
    pub async fn subscribe_sharded(
        self: &Arc<Self>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        start: Option<felix_wire::StartPosition>,
    ) -> Result<ShardedSubscription> {
        self.subscribe_sharded_from(tenant_id, namespace, stream, ShardOffsets::new(), start)
            .await
    }

    /// Resume a sharded subscription from where each shard had reached.
    ///
    /// `offsets` comes from [`ShardedSubscription::positions`]. Each listed
    /// shard resumes at `offset + 1`; a shard not listed starts wherever
    /// `start` says. That skips or repeats records of a shard that had
    /// delivered nothing; [`Self::subscribe_sharded_from`] does not.
    pub async fn resubscribe_sharded(
        self: &Arc<Self>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        offsets: ShardOffsets,
        start: Option<felix_wire::StartPosition>,
    ) -> Result<ShardedSubscription> {
        let from = offsets
            .into_iter()
            .map(|(shard, last)| (shard, last.saturating_add(1)))
            .collect();
        self.subscribe_sharded_from(tenant_id, namespace, stream, from, start)
            .await
    }

    /// Resume a sharded subscription where another one stopped.
    ///
    /// `from` comes from [`ShardedSubscription::resume_offsets`]. Each listed
    /// shard starts at its offset; a shard not listed starts wherever `start`
    /// says.
    pub async fn subscribe_sharded_from(
        self: &Arc<Self>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        from: ShardOffsets,
        start: Option<felix_wire::StartPosition>,
    ) -> Result<ShardedSubscription> {
        let shards = self
            .stream_shard_count(tenant_id, namespace, stream)
            .await?;
        super::sharded::subscribe_sharded(self, tenant_id, namespace, stream, shards, start, from)
            .await
    }

    /// One consumer group read across **every** shard of a stream.
    ///
    /// A group is bound to one shard, and only that shard's leader serves it,
    /// so this keeps one group per shard and follows each shard's own redirect
    /// to its leader. See [`ShardedGroup`] for how shards are visited
    /// and what ordering is promised.
    ///
    /// Needs a broker that advertises `FEATURE_STREAM_SHARDS`, to learn the
    /// shard count, and brokers that answer a group request for a shard they do
    /// not lead with a redirect rather than a refusal.
    pub async fn group_sharded(
        self: &Arc<Self>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        group: &str,
    ) -> Result<ShardedGroup> {
        let shards = self
            .stream_shard_count(tenant_id, namespace, stream)
            .await?;
        Ok(ShardedGroup::new(
            Arc::clone(self),
            tenant_id,
            namespace,
            stream,
            group,
            shards,
        ))
    }

    /// Open one shard for a new subscription, waiting out a refusal that
    /// clears by itself.
    ///
    /// An owner that was just placed or promoted answers `not_ready` until it
    /// has opened the shard, which for a replicated leader includes fencing a
    /// majority. That is a moment, not an answer about the stream, so it and
    /// the other retryable refusals get the policy's attempts and backoff, as
    /// a publish does. A fatal refusal is returned at once.
    ///
    /// A broker that keeps answering `not_ready` must not pin the client to
    /// it: each further `not_ready` moves the next attempt to the next broker
    /// in the book, starting from the entry broker. A redirect or a named
    /// leader is still followed at once, inside each attempt.
    pub(crate) async fn open_shard(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        start: Option<felix_wire::StartPosition>,
    ) -> Result<(Arc<Connection>, crate::Subscription)> {
        let mut pace = Pace::new(&self.policy);
        let mut retrying = Retrying::default();
        let cursor = AtomicUsize::new(0);
        loop {
            let error = match self
                .subscribe_shard_rotating(&cursor, None, tenant_id, namespace, stream, shard, start)
                .await
            {
                Ok(opened) => return Ok(opened),
                Err(err) => err,
            };
            let at_least = match retrying.next(&error, Attempt::default()) {
                Next::Fail => return Err(error),
                Next::Reroute => Duration::ZERO,
                Next::Backoff { at_least } => at_least,
            };
            if !pace.wait(&error, at_least).await {
                return Err(error);
            }
        }
    }

    /// One attempt to open a shard, asking the broker `cursor` points at in
    /// the book: the entry broker, then every other endpoint in order,
    /// wrapping round. Each `not_ready` moves `cursor` on, so a retry loop
    /// that keeps `cursor` between attempts never stays on a broker that is
    /// still opening the shard. A broker that cannot be dialled is stepped
    /// over within the attempt. A success resets `cursor`; any other refusal
    /// leaves it on the broker that gave it.
    ///
    /// Shared by every loop that waits for a shard to open, so they rotate
    /// the same way. The resume position is `start`, passed through as is.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn subscribe_shard_rotating(
        &self,
        cursor: &AtomicUsize,
        entry_failed: Option<&AtomicBool>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        start: Option<felix_wire::StartPosition>,
    ) -> Result<(Arc<Connection>, crate::Subscription)> {
        let from = cursor.load(Ordering::Relaxed);
        let entry = self.client().await;
        let entry_addr = entry.dialled();
        let mut book = vec![entry_addr];
        book.extend(
            self.endpoints()
                .await
                .into_iter()
                .filter(|addr| *addr != entry_addr),
        );
        let mut unreachable = None;
        for step in 0..book.len() {
            let at = from + step;
            let addr = book[at % book.len()];
            let first = if addr == entry_addr {
                Arc::clone(&entry)
            } else {
                match self.connect_to(addr).await {
                    Ok(client) => client,
                    Err(err) => {
                        unreachable = Some(
                            err.context(format!("connect to {addr} to ask for shard {shard}")),
                        );
                        continue;
                    }
                }
            };
            // A redirect target that has lost the shard sends the ask back to
            // the broker this attempt started from, not to the entry broker,
            // which may be the one that is not ready.
            let back = Some(Arc::clone(&first));
            let opened = self
                .subscribe_shard_from(
                    first,
                    back,
                    entry_failed,
                    tenant_id,
                    namespace,
                    stream,
                    shard,
                    start,
                )
                .await;
            let next = match &opened {
                Ok(_) => 0,
                Err(error) if is_not_ready(error) => at + 1,
                Err(_) => at,
            };
            cursor.store(next, Ordering::Relaxed);
            return opened;
        }
        cursor.store(from + book.len(), Ordering::Relaxed);
        Err(unreachable.expect("the book is never empty"))
    }

    /// One shard, following the cluster to whichever broker owns *that shard*,
    /// asking `first` before anyone else.
    ///
    /// The redirect loop is per shard because ownership is: two shards of one
    /// stream can live on two brokers, and an answer about one says nothing
    /// about the other.
    pub(crate) async fn subscribe_shard_via(
        &self,
        first: Arc<Connection>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        start: Option<felix_wire::StartPosition>,
    ) -> Result<(Arc<Connection>, crate::Subscription)> {
        self.subscribe_shard_from(
            first, None, None, tenant_id, namespace, stream, shard, start,
        )
        .await
    }

    /// [`Self::subscribe_shard_via`], going back to `back` instead of the
    /// entry broker when a redirect target turns out to have lost the shard.
    #[allow(clippy::too_many_arguments)]
    async fn subscribe_shard_from(
        &self,
        first: Arc<Connection>,
        back: Option<Arc<Connection>>,
        entry_failed: Option<&AtomicBool>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        start: Option<felix_wire::StartPosition>,
    ) -> Result<(Arc<Connection>, crate::Subscription)> {
        let mut client = first;
        // Every broker this attempt has already asked. A cluster mid-rebalance
        // can name an owner that names another, and two brokers that disagree
        // would otherwise bounce a client between them until its deadline.
        let mut visited: Vec<String> = Vec::new();
        let mut went_back = false;

        for _ in 0..=MAX_REDIRECTS {
            let error = match client
                .subscribe_shard(tenant_id, namespace, stream, shard, start)
                .await
            {
                Ok(subscription) => return Ok((client, subscription)),
                Err(err) => err,
            };
            // An owner reached by redirect that answers `shard_unavailable` or
            // `draining` has lost the shard since it was named. The entry broker
            // routes by the current assignment, so ask it again, once.
            if !visited.is_empty() && !went_back && super::route_went_stale(&error) {
                went_back = true;
                visited.clear();
                client = match &back {
                    Some(back) => Arc::clone(back),
                    None => self.client().await,
                };
                continue;
            }
            let Some(redirect) = error.downcast_ref::<crate::NotLeaderError>().cloned() else {
                if visited.is_empty()
                    && !went_back
                    && !error.is::<crate::SubscribeCursorError>()
                    && super::wants_reconnect(&error)
                    && Arc::ptr_eq(&client, &*self.client.read().await)
                    && let Some(flag) = entry_failed
                {
                    flag.store(true, Ordering::Relaxed);
                }
                return Err(error);
            };
            if visited.iter().any(|seen| seen == &redirect.node_id) {
                return Err(error.context(format!(
                    "redirected back to {}, which has already been asked",
                    redirect.node_id
                )));
            }
            let Some(addr) = redirect.addr.clone() else {
                return Err(error.context(
                    "the owner's client address is not published, so there is nowhere to follow to",
                ));
            };
            let addr = self
                .resolve(&addr)
                .await
                .with_context(|| format!("the owner's address {addr:?} is not usable"))?;
            visited.push(redirect.node_id.clone());
            client = self
                .connect_to(addr)
                .await
                .with_context(|| format!("connect to the shard owner at {addr}"))?;
        }

        Err(anyhow::anyhow!(
            "still being redirected after {MAX_REDIRECTS} hops; the cluster has not settled on an owner"
        ))
    }

    /// How many shards a stream has, reconnecting once if the broker in hand
    /// cannot answer.
    pub(crate) async fn stream_shard_count(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
    ) -> Result<u32> {
        // Asking costs a round trip to whichever broker this client holds, and
        // that broker can be the one that just died. Reconnect and ask again
        // rather than reporting its death as an answer about the stream —
        // reconnecting is the whole reason this wrapper exists.
        let client = self.client().await;
        let shards = match self
            .stream_shards_once(&client, tenant_id, namespace, stream)
            .await
        {
            Ok(shards) => shards,
            // A token failure is final: a new connection would call the
            // provider again.
            Err(first) if super::retry::is_terminal(&first) => return Err(first),
            Err(first) => {
                self.reconnect(&client).await.map_err(|reconnect_err| {
                    first.context(format!(
                        "and no other broker answered either: {reconnect_err:#}"
                    ))
                })?;
                self.stream_shards_once(&*self.client().await, tenant_id, namespace, stream)
                    .await
                    .with_context(|| format!("ask how many shards {stream} has"))?
            }
        };
        anyhow::ensure!(
            shards > 0,
            "the broker knows of no stream {stream} in {tenant_id}/{namespace}"
        );
        Ok(shards)
    }

    /// Ask the broker in hand how many shards a stream has, once.
    async fn stream_shards_once(
        &self,
        client: &Connection,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
    ) -> Result<u32> {
        client
            .stream_shards(tenant_id, namespace, stream)
            .await
            .with_context(|| format!("ask how many shards {stream} has"))
    }

    /// [`Connection::subscribe_range`], on whichever broker leads the shard.
    ///
    /// Returns the plain [`crate::Subscription`], not a [`ClusterSubscription`]:
    /// a followed subscription resubscribes without the bound after a move,
    /// which would run past `end`. If the shard moves mid-range the
    /// subscription fails with [`crate::SubscriptionLost`] (or, in the live
    /// phase, ends with [`crate::Subscription::shard_moved`] set), and the
    /// caller continues from the offset after its last event with a new
    /// range.
    pub async fn subscribe_range(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        start: felix_wire::StartPosition,
        end: u64,
    ) -> Result<crate::Subscription> {
        let key = (
            tenant_id.to_string(),
            namespace.to_string(),
            stream.to_string(),
            shard,
        );
        self.on_group_read(key, |client| async move {
            client
                .subscribe_range(tenant_id, namespace, stream, shard, start, end)
                .await
        })
        .await
    }

    /// [`Connection::read`], on whichever broker leads the shard.
    #[allow(clippy::too_many_arguments)]
    pub async fn read(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        from: u64,
        end: Option<u64>,
        max_records: u32,
    ) -> Result<crate::StreamPage> {
        let key = (
            tenant_id.to_string(),
            namespace.to_string(),
            stream.to_string(),
            shard,
        );
        self.on_group_read(key, |client| async move {
            client
                .read(tenant_id, namespace, stream, shard, from, end, max_records)
                .await
        })
        .await
    }

    /// The first offset on one shard of a durable stream whose record was
    /// appended at or after `at_micros` (microseconds since the Unix epoch),
    /// asked of whichever broker leads the shard. Subscribe at it with
    /// [`StartPosition::Offset`] to replay from a time.
    ///
    /// `None` when no committed record is that recent yet: subscribe at
    /// [`StartPosition::Latest`] to wait for one. A time older than every
    /// record the shard holds answers with the oldest. Times are the leading
    /// broker's clock at append, so if that clock stepped back the answer is
    /// near the first such record rather than exactly it. Needs the
    /// `stream.subscribe` permission.
    pub async fn offset_for_time(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        at_micros: u64,
    ) -> Result<Option<u64>> {
        let key = (
            tenant_id.to_string(),
            namespace.to_string(),
            stream.to_string(),
            shard,
        );
        self.on_group_read(key, |client| async move {
            client
                .offset_for_time(tenant_id, namespace, stream, shard, at_micros)
                .await
        })
        .await
    }
}

/// Whether `error` is a broker saying the shard is still opening.
fn is_not_ready(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<crate::BrokerError>()
        .is_some_and(|broker| {
            broker.code == felix_wire::ErrorCode::ShardUnavailable
                && broker.reason() == Some("not_ready")
        })
}
