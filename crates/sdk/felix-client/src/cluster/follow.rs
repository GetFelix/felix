//! Following a subscription's or cache watch's shard when it moves to another
//! broker.
//!
//! A broker that stops serving a shard ends its subscriptions and cache
//! watches with a `shard_moved` frame saying where the shard went and where to
//! resume. Each is bound to the old broker's connection, so following means a
//! new one on the new owner, started where the old one left off.

mod cache_watch;

pub use cache_watch::ClusterCacheWatch;
pub(crate) use cache_watch::{WatchProgress, WatchStep, WatchTarget};

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use felix_wire::StartPosition;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::{Attempt, Client, Next, next_step, wants_reconnect};
use crate::client::Connection;
use crate::subscribe::{Event, ShardMoved, Subscription};
use crate::{SubscriptionLagged, SubscriptionLost};

/// How long to keep trying the new owner when the policy sets no deadline.
///
/// The broker says the shard moved at the fence, before the new owner takes
/// over, so the first attempts can be refused. The cut-over takes a fraction
/// of a second; this is room for a slow one, not a wait anyone should hit.
const FOLLOW_DEADLINE: Duration = Duration::from_secs(30);

/// A subscription to one shard that follows the shard when it moves.
///
/// When the shard's owner hands it to another broker, the old owner ends the
/// subscription and says where to resume; [`Self::next_event`] subscribes on
/// the new owner and carries on, so a move shows up as a pause rather than an
/// end. On a durable stream the resume is exact: nothing is repeated and
/// nothing is skipped that the subscriber's own queue did not drop. An
/// in-memory stream has no offsets to resume from, so it resumes at the tail,
/// as a resubscribe would.
///
/// A subscription that fell behind and had records dropped
/// ([`crate::SubscriptionLagged`]) resubscribes after its last event, which
/// replays the dropped records from the log. On an in-memory stream there is
/// no log to replay from, so a drop ends the subscription with
/// [`crate::SubscriptionDropped`] rather than resuming at the tail and hiding
/// the hole.
///
/// A lost connection is followed the same way when there is an offset to
/// resume from: the last one delivered plus one, or where the subscription
/// started if it delivered nothing. Without one (an in-memory stream, or a
/// broker that sends no offsets) resuming would skip whatever was published
/// meanwhile without saying so, so the [`crate::SubscriptionLost`] error is
/// returned instead.
pub struct ClusterSubscription {
    cluster: Arc<Client>,
    tenant_id: String,
    namespace: String,
    stream: String,
    shard: u32,
    /// Held because dropping it closes the connection the events arrive on.
    client: Arc<Connection>,
    subscription: Subscription,
    /// The highest offset handed out, so a move resumes after it.
    last_offset: Option<u64>,
    moves: u64,
    reconnects: u64,
    /// A loss that could not be resumed from yet, retried on the next call.
    lost: Option<anyhow::Error>,
    /// A resubscribe in progress.
    pending: Option<Pending>,
}

impl ClusterSubscription {
    pub(crate) fn new(
        cluster: Arc<Client>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        client: Arc<Connection>,
        subscription: Subscription,
    ) -> Self {
        Self {
            cluster,
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
            shard,
            client,
            subscription,
            last_offset: None,
            moves: 0,
            reconnects: 0,
            lost: None,
            pending: None,
        }
    }

    /// The client connected to the broker currently serving this
    /// subscription. It changes when the shard moves.
    pub fn client(&self) -> &Arc<Connection> {
        &self.client
    }

    /// [`Subscription::start_offset`] of the current subscription, which
    /// after a move is where it resumed.
    pub fn start_offset(&self) -> Option<u64> {
        self.subscription.start_offset()
    }

    /// [`Subscription::live_offset`] of the current subscription.
    pub fn live_offset(&self) -> Option<u64> {
        self.subscription.live_offset()
    }

    /// [`Subscription::queue_capacity`] of the current subscription.
    pub fn queue_capacity(&self) -> Option<u32> {
        self.subscription.queue_capacity()
    }

    /// How many times this subscription has followed its shard to a new owner.
    pub fn moves(&self) -> u64 {
        self.moves
    }

    /// The next event, or `None` once the broker has closed the event stream
    /// for a reason other than the shard moving.
    ///
    /// Following a move or a lost connection happens inside this call. If no
    /// broker can be subscribed to within the client's reconnect deadline, the
    /// error is returned; calling again retries.
    ///
    /// Cancel-safe: dropping the call partway, as a read under a timeout does,
    /// loses nothing. A resubscribe in progress carries on in the background
    /// and the next call picks it up.
    pub async fn next_event(&mut self) -> Result<Option<Event>> {
        loop {
            if let Some(pending) = self.pending.as_mut() {
                let outcome = (&mut pending.task).await;
                let reason = pending.reason;
                self.pending = None;
                let (client, subscription) = match outcome {
                    Ok(Ok(next)) => next,
                    // A lost connection stays in `lost`, and a move stays in
                    // the dead subscription's `shard_moved`, so the next call
                    // tries again.
                    Ok(Err(err)) => return Err(err),
                    Err(join) => return Err(anyhow::Error::new(join).context("resubscribe task")),
                };
                self.client = client;
                self.subscription = subscription;
                match reason {
                    Resubscribe::AfterLoss => {
                        self.lost = None;
                        self.reconnects += 1;
                    }
                    Resubscribe::AfterMove => self.moves += 1,
                }
                continue;
            }
            // `lost` stays set until the resubscribe lands. Cleared any earlier,
            // a failed or cancelled attempt would send the next call to the dead
            // subscription's closed queue, which reads as a clean end.
            if self.lost.is_some()
                && let Some(start) = self.resume_point()
            {
                let cluster = Arc::clone(&self.cluster);
                let lost_client = Arc::clone(&self.client);
                let (tenant_id, namespace, stream, shard) = self.shard_key();
                self.pending = Some(Pending::spawn(Resubscribe::AfterLoss, async move {
                    cluster
                        .resume_after_loss(
                            &lost_client,
                            &tenant_id,
                            &namespace,
                            &stream,
                            shard,
                            start,
                        )
                        .await
                }));
                continue;
            }
            let next = match self.subscription.next_event().await {
                Ok(next) => next,
                // Falling behind is followed like a loss, resuming after the
                // last event rather than at `resume_from`: a frame dropped on
                // the way out can sit below that.
                Err(err)
                    if err.chain().any(|cause| {
                        cause.is::<SubscriptionLost>() || cause.is::<SubscriptionLagged>()
                    }) =>
                {
                    if self.resume_point().is_none() {
                        return Err(err);
                    }
                    self.lost = Some(err);
                    continue;
                }
                Err(err) => return Err(err),
            };
            if let Some(event) = next {
                if let Some(offset) = event.offset {
                    self.last_offset = Some(self.last_offset.map_or(offset, |at| at.max(offset)));
                }
                return Ok(Some(event));
            }
            let Some(moved) = self.subscription.shard_moved().cloned() else {
                return Ok(None);
            };
            let cluster = Arc::clone(&self.cluster);
            let last_offset = self.last_offset;
            let started = self.started();
            let (tenant_id, namespace, stream, shard) = self.shard_key();
            self.pending = Some(Pending::spawn(Resubscribe::AfterMove, async move {
                cluster
                    .follow_moved_shard(
                        &tenant_id,
                        &namespace,
                        &stream,
                        shard,
                        &moved,
                        last_offset,
                        started,
                    )
                    .await
            }));
        }
    }

    /// Whether the subscription ended because its stream was deleted. Check
    /// it once [`Self::next_event`] returns `None`.
    pub fn stream_deleted(&self) -> bool {
        self.subscription.stream_deleted()
    }

    /// How many times this subscription has resubscribed after losing its
    /// connection.
    pub fn reconnects(&self) -> u64 {
        self.reconnects
    }

    /// Where to resume after a lost connection, if anywhere is exact.
    fn resume_point(&self) -> Option<StartPosition> {
        self.last_offset
            .map(|last| last.saturating_add(1))
            .or(self.started())
            .map(StartPosition::Offset)
    }

    /// Where this subscription began, as the broker answered it.
    fn started(&self) -> Option<u64> {
        self.subscription
            .start_offset()
            .or(self.subscription.live_offset())
    }

    fn shard_key(&self) -> (String, String, String, u32) {
        (
            self.tenant_id.clone(),
            self.namespace.clone(),
            self.stream.clone(),
            self.shard,
        )
    }
}

/// Why a [`ClusterSubscription`] is resubscribing.
#[derive(Clone, Copy)]
enum Resubscribe {
    AfterLoss,
    AfterMove,
}

/// A resubscribe on a task of its own, aborted if the subscription is dropped
/// before it lands.
struct Pending {
    reason: Resubscribe,
    task: JoinHandle<Result<(Arc<Connection>, Subscription)>>,
}

impl Pending {
    fn spawn<F>(reason: Resubscribe, resubscribe: F) -> Self
    where
        F: Future<Output = Result<(Arc<Connection>, Subscription)>> + Send + 'static,
    {
        Self {
            reason,
            task: tokio::spawn(resubscribe),
        }
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Client {
    /// Resubscribe to a shard from `start` on whichever broker owns it now,
    /// reconnecting first when the client in use is `lost_client`, the one
    /// whose connection was lost.
    async fn resume_after_loss(
        &self,
        lost_client: &Arc<Connection>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        start: StartPosition,
    ) -> Result<(Arc<Connection>, Subscription)> {
        let cursor = AtomicUsize::new(0);
        self.reopen_after_loss(lost_client, |entry_failed| {
            let cursor = &cursor;
            async move {
                self.subscribe_shard_rotating(
                    cursor,
                    Some(&entry_failed),
                    tenant_id,
                    namespace,
                    stream,
                    shard,
                    Some(start),
                )
                .await
            }
        })
        .await
        .with_context(|| {
            format!("resubscribe to shard {shard} of {stream} after losing the connection")
        })
    }

    /// Open a reader again with `open` after its connection to `lost_client`
    /// was lost, retrying under the client's policy until a broker takes it.
    pub(crate) async fn reopen_after_loss<T, F, Fut>(
        &self,
        lost_client: &Arc<Connection>,
        open: F,
    ) -> Result<T>
    where
        F: Fn(Arc<AtomicBool>) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let deadline = Instant::now() + self.policy.budget(FOLLOW_DEADLINE);
        let mut attempt = 0usize;
        let mut replace_entry = false;
        let entry_failed = Arc::new(AtomicBool::new(false));
        loop {
            // Reconnect when the entry broker itself is the lost connection,
            // its transport is no longer usable, or the previous attempt
            // failed on the entry broker itself rather than on a redirect
            // target.
            let current = self.client().await;
            if (replace_entry || Arc::ptr_eq(&current, lost_client) || !current.is_usable())
                && let Err(err) = self.reconnect(&current).await
            {
                tracing::debug!(error = %err, "no broker answered while reopening");
            }
            entry_failed.store(false, Ordering::Relaxed);
            let error = match open(Arc::clone(&entry_failed)).await {
                Ok(reopened) => return Ok(reopened),
                Err(err) => err,
            };
            replace_entry = entry_failed.load(Ordering::Relaxed);
            if next_step(&error, Attempt::default()) == Next::Fail {
                return Err(error);
            }
            let delay = self.policy.delay_before(attempt);
            if Instant::now() + delay >= deadline {
                return Err(error.context("no broker took it back before the deadline"));
            }
            tokio::time::sleep(delay).await;
            attempt += 1;
        }
    }

    /// Subscribe to a shard on its new owner after `moved` ended the old
    /// subscription, resuming where that one left off. `started` is where the
    /// old subscription began; see [`resume_position`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn follow_moved_shard(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        moved: &ShardMoved,
        last_offset: Option<u64>,
        started: Option<u64>,
    ) -> Result<(Arc<Connection>, Subscription)> {
        let start = resume_position(last_offset, moved.resume_from, started);
        self.on_new_owner(moved, |first| {
            self.subscribe_shard_via(first, tenant_id, namespace, stream, shard, Some(start))
        })
        .await
        .with_context(|| format!("follow shard {shard} of {stream} after it moved"))
    }

    /// The `rotation`th broker of the entry broker and then every other
    /// known one, falling back to the entry broker when it cannot be dialled.
    async fn rotated_entry(&self, rotation: usize) -> Arc<Connection> {
        let entry = self.client().await;
        if rotation == 0 {
            return entry;
        }
        let entry_addr = entry.dialled();
        let mut book = vec![entry_addr];
        book.extend(
            self.endpoints()
                .await
                .into_iter()
                .filter(|addr| *addr != entry_addr),
        );
        let addr = book[rotation % book.len()];
        if addr == entry_addr {
            return entry;
        }
        match self.connect_to(addr).await {
            Ok(client) => client,
            Err(err) => {
                tracing::debug!(error = %err, %addr, "broker unreachable; asking the entry broker");
                entry
            }
        }
    }

    /// Open a reader of a moved shard on its new owner with `open`, given the
    /// broker to ask first.
    ///
    /// The broker named in `moved` is asked first, since it is usually right;
    /// otherwise the entry broker, which redirects. The new owner can refuse
    /// until it has taken over, so this retries with backoff until the
    /// policy's deadline. Without a named owner, a broker that refuses with
    /// `shard_unavailable` or does not answer gives way to the next known
    /// broker.
    pub(crate) async fn on_new_owner<T, F, Fut>(&self, moved: &ShardMoved, open: F) -> Result<T>
    where
        F: Fn(Arc<Connection>) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let deadline = Instant::now() + self.policy.budget(FOLLOW_DEADLINE);
        let mut hint: Option<SocketAddr> = match moved.addr.as_deref() {
            Some(addr) => self.resolve(addr).await,
            None => None,
        };
        let mut hinted: Option<Arc<Connection>> = None;
        let mut attempt = 0usize;
        // Which known broker to ask when no owner is named. A move with none
        // can come from a member that lost its leader, and the entry broker
        // may be that member, cut off with no leader to hear of.
        let mut rotation = 0usize;
        loop {
            let (first, via_entry) = match (&hinted, hint) {
                (Some(client), _) => (Arc::clone(client), false),
                (None, Some(addr)) => match self.connect_to(addr).await {
                    Ok(client) => (Arc::clone(hinted.insert(client)), false),
                    Err(err) => {
                        tracing::debug!(error = %err, %addr, "new owner unreachable; asking the entry broker");
                        hint = None;
                        (self.client().await, true)
                    }
                },
                (None, None) => (self.rotated_entry(rotation).await, true),
            };
            let error = match open(Arc::clone(&first)).await {
                Ok(opened) => return Ok(opened),
                Err(err) => err,
            };
            if next_step(&error, Attempt::default()) == Next::Fail {
                return Err(error);
            }
            if via_entry && moved_on_from(&error) {
                rotation += 1;
            }
            let delay = self.policy.delay_before(attempt);
            if Instant::now() + delay >= deadline {
                return Err(error.context("the new owner did not take it before the deadline"));
            }
            tokio::time::sleep(delay).await;
            // The entry broker is often the one that handed the shard off on
            // its way down, so asking it again only waits out the deadline.
            if via_entry
                && wants_reconnect(&error)
                && let Err(err) = self.reconnect(&first).await
            {
                tracing::debug!(error = %err, "no broker answered while following a moved shard");
            }
            attempt += 1;
        }
    }
}

/// Whether a broker asked for a moved shard should give way to the next one
/// known: it cannot serve the shard yet, or did not answer.
fn moved_on_from(error: &anyhow::Error) -> bool {
    match error.downcast_ref::<crate::BrokerError>() {
        Some(broker) => broker.code == felix_wire::ErrorCode::ShardUnavailable,
        None => true,
    }
}

/// Where to resume a subscription that moved or was lost, given the last
/// offset it delivered, the broker's `resume_from`, and where it `started`.
///
/// `resume_from` is the stream position: every record below it was offered to
/// the subscriber. Taking the max with `last + 1` matters because a record
/// fanned out just before the move can still reach the subscriber, putting
/// `last + 1` past it. Records the subscriber's queue dropped stay dropped, as
/// they would without a move. With neither (a deposed Raft leader's move, or a
/// lost connection, before any event), it resumes where it started: `Latest`
/// would skip whatever the new owner committed in between, with no offset jump
/// to show it. The tail only when even that is unknown.
pub(crate) fn resume_position(
    last_offset: Option<u64>,
    resume_from: Option<u64>,
    started: Option<u64>,
) -> StartPosition {
    let after_last = last_offset.map(|last| last.saturating_add(1));
    match (after_last, resume_from) {
        (Some(next), Some(from)) => StartPosition::Offset(next.max(from)),
        (None, Some(from)) => StartPosition::Offset(from),
        (Some(next), None) => StartPosition::Offset(next),
        (None, None) => started.map_or(StartPosition::Latest, StartPosition::Offset),
    }
}

#[cfg(test)]
mod tests;
