//! Consumer-group operations on one shard, sent to whichever broker leads it.
//!
//! A group's cursor and claims live with its shard's leader, and any other
//! broker answers with `NotLeader`. That includes the old leader once a move
//! has cut over, so a consumer that stays connected to one broker stops working
//! on the first rebalance unless something follows the redirect. This does,
//! and remembers where each shard was served so the next call goes straight
//! there. A lost answer on a group write returns [`crate::outcome_unknown`]
//! without retrying; a lost `group_poll` stays a plain error because a
//! consumer loop always recovers by polling again.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use felix_wire::{ErrorCode, GroupClaims, RetryClass, StartPosition};
use tokio::time::Instant;

use super::{Client, MAX_REDIRECTS, ShardKey, expired};
use crate::BrokerError;

use crate::client::{Connection, GroupInfo, GroupPosition};

/// How long a redirect target that would not connect is left alone.
const REDIRECT_TARGET_DOWN_FOR: Duration = Duration::from_secs(5);

impl Client {
    /// [`Connection::group_poll`], on whichever broker leads the shard.
    pub async fn group_poll(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
        max_records: u32,
    ) -> Result<Vec<felix_wire::GroupRecord>> {
        self.group_poll_wait(
            tenant_id,
            namespace,
            stream,
            shard,
            group,
            max_records,
            Duration::ZERO,
        )
        .await
    }

    /// [`Connection::group_poll_wait`], on whichever broker leads the shard.
    #[allow(clippy::too_many_arguments)]
    pub async fn group_poll_wait(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
        max_records: u32,
        wait: Duration,
    ) -> Result<Vec<felix_wire::GroupRecord>> {
        self.on_group_shard(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_poll_wait(
                        tenant_id,
                        namespace,
                        stream,
                        shard,
                        group,
                        max_records,
                        wait,
                    )
                    .await
            },
        )
        .await
    }

    /// [`Connection::group_poll_as`], on whichever broker leads the shard.
    #[allow(clippy::too_many_arguments)]
    pub async fn group_poll_as(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
        member: Option<&crate::GroupMember>,
        max_records: u32,
        wait: Duration,
    ) -> Result<Vec<felix_wire::GroupRecord>> {
        self.on_group_shard(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_poll_as(
                        tenant_id,
                        namespace,
                        stream,
                        shard,
                        group,
                        member,
                        max_records,
                        wait,
                    )
                    .await
            },
        )
        .await
    }

    /// [`Connection::group_ack`], on whichever broker leads the shard.
    pub async fn group_ack(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
        offset: u64,
    ) -> Result<()> {
        self.on_group_shard(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_ack(tenant_id, namespace, stream, shard, group, offset)
                    .await
            },
        )
        .await
    }

    /// [`Connection::group_ack_record`], on whichever broker leads the shard.
    pub async fn group_ack_record(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
        record: &felix_wire::GroupRecord,
    ) -> Result<()> {
        self.on_group_shard(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_ack_record(tenant_id, namespace, stream, shard, group, record)
                    .await
            },
        )
        .await
    }

    /// [`Connection::group_nack`], on whichever broker leads the shard.
    pub async fn group_nack(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
        record: &felix_wire::GroupRecord,
    ) -> Result<()> {
        self.on_group_shard(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_nack(tenant_id, namespace, stream, shard, group, record)
                    .await
            },
        )
        .await
    }

    /// [`Connection::group_poll_with`], on whichever broker leads the shard.
    #[allow(clippy::too_many_arguments)]
    pub async fn group_poll_with(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
        max_records: u32,
        options: &crate::GroupPollOptions,
    ) -> Result<Vec<felix_wire::GroupRecord>> {
        self.on_group_shard(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_poll_with(
                        tenant_id,
                        namespace,
                        stream,
                        shard,
                        group,
                        max_records,
                        options,
                    )
                    .await
            },
        )
        .await
    }

    /// [`Connection::group_nack_after`], on whichever broker leads the shard.
    #[allow(clippy::too_many_arguments)]
    pub async fn group_nack_after(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
        record: &felix_wire::GroupRecord,
        delay: Duration,
    ) -> Result<()> {
        self.on_group_shard(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_nack_after(tenant_id, namespace, stream, shard, group, record, delay)
                    .await
            },
        )
        .await
    }

    /// [`Connection::group_extend`], on whichever broker leads the shard.
    #[allow(clippy::too_many_arguments)]
    pub async fn group_extend(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
        record: &felix_wire::GroupRecord,
        extend: Duration,
    ) -> Result<Duration> {
        self.on_group_shard(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_extend(tenant_id, namespace, stream, shard, group, record, extend)
                    .await
            },
        )
        .await
    }

    /// [`Connection::group_dead_letter`], on whichever broker leads the shard.
    pub async fn group_dead_letter(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
        offset: u64,
    ) -> Result<()> {
        self.on_group_shard(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_dead_letter(tenant_id, namespace, stream, shard, group, offset)
                    .await
            },
        )
        .await
    }

    /// [`Connection::group_dead_letters`], on whichever broker leads the shard.
    pub async fn group_dead_letters(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
    ) -> Result<Vec<u64>> {
        self.on_group_read(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_dead_letters(tenant_id, namespace, stream, shard, group)
                    .await
            },
        )
        .await
    }

    /// [`Connection::group_discard`], on whichever broker leads the shard.
    pub async fn group_discard(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
        offset: u64,
    ) -> Result<()> {
        self.on_group_shard(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_discard(tenant_id, namespace, stream, shard, group, offset)
                    .await
            },
        )
        .await
    }

    /// [`Connection::group_redrive`], on whichever broker leads the shard.
    pub async fn group_redrive(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
        offset: u64,
    ) -> Result<()> {
        self.on_group_shard(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_redrive(tenant_id, namespace, stream, shard, group, offset)
                    .await
            },
        )
        .await
    }

    /// [`Connection::group_seek`], on whichever broker leads the shard.
    pub async fn group_seek(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
        start: StartPosition,
    ) -> Result<GroupPosition> {
        self.on_group_shard(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_seek(tenant_id, namespace, stream, shard, group, start)
                    .await
            },
        )
        .await
    }

    /// [`Connection::group_create`], on whichever broker leads the shard.
    pub async fn group_create(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
        start: StartPosition,
    ) -> Result<GroupPosition> {
        self.on_group_shard(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_create(tenant_id, namespace, stream, shard, group, start)
                    .await
            },
        )
        .await
    }

    /// [`Connection::group_describe`], on whichever broker leads the shard.
    pub async fn group_describe(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
    ) -> Result<GroupInfo> {
        self.on_group_read(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_describe(tenant_id, namespace, stream, shard, group)
                    .await
            },
        )
        .await
    }

    /// [`Connection::group_delete`], on whichever broker leads the shard.
    pub async fn group_delete(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
    ) -> Result<bool> {
        self.on_group_shard(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_delete(tenant_id, namespace, stream, shard, group)
                    .await
            },
        )
        .await
    }

    /// [`Connection::group_configure`], on whichever broker leads the shard.
    pub async fn group_configure(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        group: &str,
        claims: GroupClaims,
    ) -> Result<GroupClaims> {
        self.on_group_shard(
            shard_key(tenant_id, namespace, stream, shard),
            |client| async move {
                client
                    .group_configure(tenant_id, namespace, stream, shard, group, claims)
                    .await
            },
        )
        .await
    }

    /// [`Client::group_seek`] on every shard of `stream`, in shard
    /// order. Returns each shard's position, indexed by shard.
    ///
    /// One request per shard, not one cut across them: `Latest` is each
    /// shard's tail when its own seek lands. An `Offset` is refused for a
    /// stream with more than one shard, since offsets are per shard. A
    /// failure partway leaves the earlier shards moved; the call is safe to
    /// repeat.
    pub async fn group_seek_stream(
        self: &Arc<Self>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        group: &str,
        start: StartPosition,
    ) -> Result<Vec<GroupPosition>> {
        let started = Instant::now();
        let shards = self
            .group_shards(started, tenant_id, namespace, stream, start)
            .await?;
        let mut positions = Vec::with_capacity(shards as usize);
        for shard in 0..shards {
            self.before_next_shard(started, shard)?;
            positions.push(
                self.on_group_shard_since(
                    started,
                    false,
                    shard_key(tenant_id, namespace, stream, shard),
                    |client| async move {
                        client
                            .group_seek(tenant_id, namespace, stream, shard, group, start)
                            .await
                    },
                )
                .await
                .with_context(|| format!("seek {group} on shard {shard} of {stream}"))?,
            );
        }
        Ok(positions)
    }

    /// [`Client::group_create`] on every shard of `stream`, as
    /// [`Client::group_seek_stream`] does. A shard where the group
    /// already exists is left alone.
    pub async fn group_create_stream(
        self: &Arc<Self>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        group: &str,
        start: StartPosition,
    ) -> Result<Vec<GroupPosition>> {
        let started = Instant::now();
        let shards = self
            .group_shards(started, tenant_id, namespace, stream, start)
            .await?;
        let mut positions = Vec::with_capacity(shards as usize);
        for shard in 0..shards {
            self.before_next_shard(started, shard)?;
            positions.push(
                self.on_group_shard_since(
                    started,
                    false,
                    shard_key(tenant_id, namespace, stream, shard),
                    |client| async move {
                        client
                            .group_create(tenant_id, namespace, stream, shard, group, start)
                            .await
                    },
                )
                .await
                .with_context(|| format!("create {group} on shard {shard} of {stream}"))?,
            );
        }
        Ok(positions)
    }

    /// [`Client::group_describe`] for every shard of `stream`, indexed
    /// by shard.
    pub async fn group_describe_stream(
        self: &Arc<Self>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        group: &str,
    ) -> Result<Vec<GroupInfo>> {
        let started = Instant::now();
        let shards = self
            .shard_count_since(started, tenant_id, namespace, stream)
            .await?;
        let mut infos = Vec::with_capacity(shards as usize);
        for shard in 0..shards {
            self.before_next_shard(started, shard)?;
            infos.push(
                self.on_group_shard_since(
                    started,
                    true,
                    shard_key(tenant_id, namespace, stream, shard),
                    |client| async move {
                        client
                            .group_describe(tenant_id, namespace, stream, shard, group)
                            .await
                    },
                )
                .await
                .with_context(|| format!("describe {group} on shard {shard} of {stream}"))?,
            );
        }
        Ok(infos)
    }

    /// [`Client::group_delete`] on every shard of `stream`. Returns
    /// whether any shard had anything to delete. Safe to repeat after a
    /// failure partway.
    pub async fn group_delete_stream(
        self: &Arc<Self>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        group: &str,
    ) -> Result<bool> {
        let started = Instant::now();
        let shards = self
            .shard_count_since(started, tenant_id, namespace, stream)
            .await?;
        let mut existed = false;
        for shard in 0..shards {
            self.before_next_shard(started, shard)?;
            existed |= self
                .on_group_shard_since(
                    started,
                    false,
                    shard_key(tenant_id, namespace, stream, shard),
                    |client| async move {
                        client
                            .group_delete(tenant_id, namespace, stream, shard, group)
                            .await
                    },
                )
                .await
                .with_context(|| format!("delete {group} on shard {shard} of {stream}"))?;
        }
        Ok(existed)
    }

    /// [`Client::group_configure`] on every shard of `stream`, in shard
    /// order. Safe to repeat after a failure partway: a shard already set
    /// writes nothing.
    pub async fn group_configure_stream(
        self: &Arc<Self>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        group: &str,
        claims: GroupClaims,
    ) -> Result<()> {
        let started = Instant::now();
        let shards = self
            .shard_count_since(started, tenant_id, namespace, stream)
            .await?;
        for shard in 0..shards {
            self.before_next_shard(started, shard)?;
            self.on_group_shard_since(
                started,
                false,
                shard_key(tenant_id, namespace, stream, shard),
                |client| async move {
                    client
                        .group_configure(tenant_id, namespace, stream, shard, group, claims)
                        .await
                },
            )
            .await
            .with_context(|| format!("configure {group} on shard {shard} of {stream}"))?;
        }
        Ok(())
    }

    /// The shards a stream-wide seek covers, refusing an offset that would
    /// mean something different on each.
    async fn group_shards(
        &self,
        started: Instant,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        start: StartPosition,
    ) -> Result<u32> {
        let shards = self
            .shard_count_since(started, tenant_id, namespace, stream)
            .await?;
        if let StartPosition::Offset(offset) = start {
            anyhow::ensure!(
                shards == 1,
                "{stream} has {shards} shards, and offset {offset} names a record on only one; \
                 seek each shard with Client::group_seek instead"
            );
        }
        Ok(shards)
    }

    /// The shard count, asked under the same clock as the per-shard calls that
    /// follow.
    async fn shard_count_since(
        &self,
        started: Instant,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
    ) -> Result<u32> {
        self.paced_since(started, true, |_| {
            self.stream_shard_count(tenant_id, namespace, stream)
        })
        .await
    }

    /// Stop a stream-wide call once its deadline has passed, rather than
    /// starting another shard.
    fn before_next_shard(&self, started: Instant, shard: u32) -> Result<()> {
        let pace = super::retry::Pace::since(&self.policy, started);
        anyhow::ensure!(
            !expired(pace.deadline()),
            "the reconnect deadline passed before shard {shard} was reached"
        );
        Ok(())
    }

    /// Run `op` against the broker that leads the shard, following redirects,
    /// and again under the client's [`super::ReconnectPolicy`] when a broker
    /// refuses with a retryable code. Such a refusal says nothing was applied,
    /// so sending it again cannot repeat an effect. Any other failure is
    /// returned as it came.
    pub(crate) async fn on_group_shard<T, F, Fut>(&self, key: ShardKey, op: F) -> Result<T>
    where
        F: Fn(Arc<Connection>) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        self.on_group_shard_since(Instant::now(), false, key, op)
            .await
    }

    /// [`Self::on_group_shard`] for a call that only reads, so it is also
    /// sent again after a failure that says nothing about whether it applied.
    pub(crate) async fn on_group_read<T, F, Fut>(&self, key: ShardKey, op: F) -> Result<T>
    where
        F: Fn(Arc<Connection>) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        self.on_group_shard_since(Instant::now(), true, key, op)
            .await
    }

    /// The shared form: the deadline counts from `started`, so a call over
    /// every shard of a stream spends one budget of time, not one per shard.
    async fn on_group_shard_since<T, F, Fut>(
        &self,
        started: Instant,
        read: bool,
        key: ShardKey,
        op: F,
    ) -> Result<T>
    where
        F: Fn(Arc<Connection>) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        self.paced_since(started, read, |deadline| {
            self.follow_shard(key.clone(), read, deadline, &op)
        })
        .await
    }

    /// One try at `op` against the broker that leads the shard, following
    /// redirects until `deadline`.
    ///
    /// Starts from the broker that last served the shard, or the client in use
    /// when there is none. The remembered broker is forgotten on any failure,
    /// so the next call asks afresh instead of repeating a question to a broker
    /// that has stopped answering or lost the shard. A `read` whose client
    /// in use does not answer at all replaces that client once and asks the
    /// new one; anything else may have been applied, so it is not sent again.
    pub(crate) async fn follow_shard<T, F, Fut>(
        &self,
        key: ShardKey,
        read: bool,
        deadline: Option<Instant>,
        op: F,
    ) -> Result<T>
    where
        F: Fn(Arc<Connection>) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let cached = self.group_routes.read().await.get(&key).cloned();
        let cached_route = cached.is_some();
        let mut client = match cached {
            Some(client) => client,
            None => self.client().await,
        };
        let mut visited: Vec<String> = Vec::new();
        let mut went_back = false;
        let mut reconnected = false;
        let mut asked: Vec<SocketAddr> = vec![client.dialled()];

        for _ in 0..=MAX_REDIRECTS {
            let error = match op(Arc::clone(&client)).await {
                Ok(value) => {
                    self.group_routes.write().await.insert(key, client);
                    return Ok(value);
                }
                Err(err) => err,
            };
            self.group_routes.write().await.remove(&key);
            if expired(deadline) {
                return Err(error);
            }
            // The broker in use did not answer: replace it once rather than
            // dial it on every retry. `reconnect` is a no-op if another task did.
            if read
                && !reconnected
                && visited.is_empty()
                && super::retry::wants_reconnect(&error)
                && !error.is::<crate::NotLeaderError>()
                && !error.is::<crate::SubscribeCursorError>()
            {
                reconnected = true;
                if let Err(err) = self.reconnect(&client).await {
                    return Err(error.context(format!("and no other broker answered: {err:#}")));
                }
                client = self.client().await;
                asked = vec![client.dialled()];
                continue;
            }
            // A remembered or redirected-to leader that answers
            // `shard_unavailable` or `draining` has lost the shard since it was
            // named. The broker in use routes by the current assignment, so ask
            // it again, once.
            if (cached_route || !visited.is_empty())
                && !went_back
                && super::route_went_stale(&error)
            {
                went_back = true;
                visited.clear();
                client = self.client().await;
                asked = vec![client.dialled()];
                continue;
            }
            let Some(redirect) = error.downcast_ref::<crate::NotLeaderError>().cloned() else {
                return Err(error);
            };
            let Some(addr) = redirect.addr.clone() else {
                return Err(error.context(
                    "the owner's client address is not published, so there is nowhere to follow to",
                ));
            };
            let addr = self
                .resolve(&addr)
                .await
                .with_context(|| format!("the owner's address {addr:?} is not usable"))?;
            // A target that would not connect a moment ago is not dialled
            // again: a broker that still names it gets the question answered
            // by another one instead of the same redirect. With no other
            // broker left it is dialled anyway, since a slow new leader is
            // the only way forward.
            if self.redirect_target_down(addr) {
                if let Some(other) = self.another_broker(&mut asked).await? {
                    client = other;
                    continue;
                }
                self.down_redirects
                    .lock()
                    .expect("down redirects")
                    .remove(&addr);
            }
            if visited.iter().any(|seen| seen == &redirect.node_id) {
                return Err(error.context(format!(
                    "redirected back to {}, which has already been asked",
                    redirect.node_id
                )));
            }
            visited.push(redirect.node_id.clone());
            match self.connect_to(addr).await {
                Ok(connected) => {
                    asked.push(addr);
                    client = connected;
                }
                Err(err) => {
                    // A refused credential says nothing about the broker.
                    if err.downcast_ref::<crate::AuthError>().is_some() {
                        return Err(err.context(format!("connect to the shard owner at {addr}")));
                    }
                    tracing::debug!(error = %err, %addr, "redirect target unreachable; asking another broker");
                    self.mark_redirect_target_down(addr);
                    client = match self.another_broker(&mut asked).await? {
                        Some(other) => other,
                        None => return Err(owner_unreachable(&err)),
                    };
                }
            }
        }

        Err(anyhow::anyhow!(
            "still being redirected after {MAX_REDIRECTS} hops; the cluster has not settled on an owner"
        ))
    }
}

impl Client {
    fn redirect_target_down(&self, addr: SocketAddr) -> bool {
        let mut down = self.down_redirects.lock().expect("down redirects");
        down.retain(|_, at| at.elapsed() < REDIRECT_TARGET_DOWN_FOR);
        down.contains_key(&addr)
    }

    fn mark_redirect_target_down(&self, addr: SocketAddr) {
        self.down_redirects
            .lock()
            .expect("down redirects")
            .insert(addr, Instant::now());
    }

    /// A connection to a broker not asked yet, skipping the ones marked down.
    /// Every broker answers a group call with the shard's owner, so any of
    /// them can stand in for the unreachable one. `None` when none is
    /// left to ask or none answers.
    async fn another_broker(&self, asked: &mut Vec<SocketAddr>) -> Result<Option<Arc<Connection>>> {
        let mut candidates = self.endpoints().await;
        candidates.retain(|addr| !asked.contains(addr) && !self.redirect_target_down(*addr));
        if candidates.is_empty() {
            return Ok(None);
        }
        let connected = match self.nodes.connect_any(&candidates).await {
            Ok(connected) => connected,
            // A refused credential says nothing about the brokers.
            Err(err) if err.downcast_ref::<crate::AuthError>().is_some() => return Err(err),
            // Stand-ins that are down too leave the caller as it was with
            // none: it dials the target itself or gives up.
            Err(_) => return Ok(None),
        };
        asked.push(connected.dialled());
        Ok(Some(connected))
    }
}

/// Nothing was applied and the owner is not reachable yet. Coded so the
/// retry loops treat it as a redirect that has not settled, not a dead end.
fn owner_unreachable(cause: &anyhow::Error) -> anyhow::Error {
    anyhow::Error::new(BrokerError::new(
        ErrorCode::NotLeader,
        RetryClass::Redirect,
        format!("the shard owner is unreachable and no other broker is left to ask: {cause:#}"),
    ))
}

fn shard_key(tenant_id: &str, namespace: &str, stream: &str, shard: u32) -> ShardKey {
    (
        tenant_id.to_string(),
        namespace.to_string(),
        stream.to_string(),
        shard,
    )
}
