//! Replacing the broker a [`Client`] is using when it fails.

use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;

use anyhow::Result;
use tokio::sync::{Mutex, RwLock};
use tokio::time::Instant;

use super::Client;
use super::nodes::Nodes;
use super::publish::ended_publish_stream;
use super::retry::{finishing, lost_only_a_listener, until, wants_reconnect};
use super::seeds::Seeds;
use crate::client::Connection;
use crate::publish::{Cutoff, Publisher};

impl Client {
    /// Replace `failed`, the client an operation just saw fail. See
    /// [`Reconnects::reconnect`].
    pub(crate) async fn reconnect(&self, failed: &Arc<Connection>) -> Result<()> {
        // Boxed, since every call can end in one and few do.
        Box::pin(self.reconnects.reconnect(failed)).await
    }

    /// [`Self::reconnect`], waited for until `deadline`. `None` means the
    /// deadline came first; the dial goes on, so a later call finds it done.
    pub(super) async fn reconnect_by(
        &self,
        failed: &Arc<Connection>,
        deadline: Option<Instant>,
    ) -> Option<Result<()>> {
        let Some(at) = deadline else {
            return Some(self.reconnect(failed).await);
        };
        // The turn is taken here, so calls that keep hitting their deadline
        // leave one dial running and not one each.
        let turn = pin!(Arc::clone(&self.reconnects.turn).lock_owned());
        let turn = until(deadline, turn).await?;
        let (reconnects, failed) = (Arc::clone(&self.reconnects), Arc::clone(failed));
        finishing(at, async move {
            let _turn = turn;
            reconnects.replace(&failed).await
        })
        .await
    }

    /// A publisher over `client` for one publish that has to be over by
    /// `deadline`. A broker that never answers what the publish left behind is
    /// replaced, as it is when the publish itself waits that long. One that is
    /// only slow is kept.
    pub(super) fn publisher(
        &self,
        client: &Arc<Connection>,
        deadline: Option<Instant>,
    ) -> Publisher {
        let cutoff = deadline.map(|at| {
            // Weak, so what a publish left behind does not keep a dropped
            // client alive.
            let reconnects = Arc::downgrade(&self.reconnects);
            let failed = Arc::downgrade(client);
            Cutoff::new(
                at,
                Arc::new(move |err| {
                    let (reconnects, failed) = (reconnects.upgrade(), failed.upgrade());
                    Box::pin(async move {
                        if let (Some(reconnects), Some(failed)) = (reconnects, failed) {
                            reconnects.after_late(&failed, err).await;
                        }
                    })
                }),
            )
        });
        client.publisher_handle().cut_off_by(cutoff)
    }
}

/// What a reconnect needs of the client, shared with the tasks that outlive
/// a call.
pub(super) struct Reconnects {
    client: Arc<RwLock<Arc<Connection>>>,
    nodes: Arc<Nodes>,
    seeds: Arc<Seeds>,
    endpoints: Arc<RwLock<Vec<SocketAddr>>>,
    /// Held across a reconnect's dial, so one failure builds one replacement
    /// without holding `client` while it does.
    turn: Arc<Mutex<()>>,
}

impl Reconnects {
    pub(super) fn new(
        client: &Arc<RwLock<Arc<Connection>>>,
        nodes: &Arc<Nodes>,
        seeds: &Arc<Seeds>,
        endpoints: &Arc<RwLock<Vec<SocketAddr>>>,
    ) -> Self {
        Self {
            client: Arc::clone(client),
            nodes: Arc::clone(nodes),
            seeds: Arc::clone(seeds),
            endpoints: Arc::clone(endpoints),
            turn: Arc::default(),
        }
    }

    /// See [`Client::refresh_topology`].
    pub(super) async fn refresh_topology(&self) -> Result<usize> {
        let client = Arc::clone(&*self.client.read().await);
        let reported = client.topology().await?;
        self.seeds
            .set_advertised(reported.iter().map(|broker| broker.addr.clone()));
        let advertised: Vec<String> = reported.iter().map(|broker| broker.addr.clone()).collect();
        let discovered = self.nodes.resolve_all(&advertised).await;

        let mut endpoints = self.endpoints.write().await;
        // Rebuilt rather than appended to, so a broker that has left the
        // cluster stops being tried -- while the configured seeds stay whatever
        // the answer was.
        let mut next = discovered.clone();
        for seed in self.seeds.addrs() {
            if !next.contains(&seed) {
                next.push(seed);
            }
        }
        *endpoints = next;
        Ok(reported.len())
    }

    /// Replace `failed`, the client an operation just saw fail, with one
    /// connected to a broker that answers, trying `failed`'s broker last, and
    /// resolving names again when no address in hand answers.
    ///
    /// Does nothing when the client in use is no longer `failed`: someone
    /// else has already replaced it, and every operation that failed on the
    /// same broker must not each throw away the replacement and dial again.
    /// Reconnects take turns, so they do not build several replacements for
    /// one failure, but the dial happens outside the client lock: publishes
    /// keep reading it, and fail on the dead client, rather than queueing
    /// behind the dial. Every address is tried, each bounded by
    /// `connect_timeout`, so the walk is bounded by their count.
    async fn reconnect(&self, failed: &Arc<Connection>) -> Result<()> {
        let _turn = self.turn.lock().await;
        self.replace(failed).await
    }

    /// Replace `failed` if `err`, which came after the publish it belongs to
    /// was cut off, would have replaced it in time.
    async fn after_late(&self, failed: &Arc<Connection>, err: anyhow::Error) {
        if !Arc::ptr_eq(&*self.client.read().await, failed) {
            return;
        }
        let gone = ended_publish_stream(&err)
            || (wants_reconnect(&err) && !lost_only_a_listener(failed, &err).await);
        if gone && let Err(failure) = self.reconnect(failed).await {
            tracing::debug!(error = %format!("{failure:#}"), "no other broker answered");
        }
    }

    /// [`Self::reconnect`] with the turn already held.
    async fn replace(&self, failed: &Arc<Connection>) -> Result<()> {
        if !Arc::ptr_eq(&*self.client.read().await, failed) {
            return Ok(());
        }
        // Read after taking the turn, so a reconnect that queued behind another
        // one dials what that one left, not what was there before it.
        let mut endpoints = self.endpoints.read().await.clone();
        // The broker in use just failed, so it is dialled afresh rather
        // than handed back from the shared clients. It goes last because
        // a draining broker still completes handshakes and would be
        // picked again until it exits.
        self.nodes.forget(failed).await;
        let failed_addr = failed.dialled();
        endpoints.sort_by_key(|addr| *addr == failed_addr);
        // A token that cannot be fetched fails every address alike, so it ends
        // the turn here instead of being tried again by name.
        self.nodes.prefetch().await?;
        match self.nodes.connect_any_prefetched(&endpoints).await {
            Ok(client) => *self.client.write().await = client,
            Err(err) => self.reconnect_by_name(&endpoints, err).await?,
        }
        // After the swap, and outside the write lock: the broker that answered
        // is the one that knows what the cluster looks like now, and a failover
        // is exactly when the answer has changed.
        self.discover().await;
        Ok(())
    }

    /// Every address in hand failed. Without this the client could only get
    /// back in through one of them, and after a rollout that moved every
    /// broker none will ever answer again.
    ///
    /// Resolves and dials outside the client lock, since both can take seconds
    /// and every operation reads the client. Called with the reconnect turn
    /// held, so nobody else replaces the client meanwhile.
    async fn reconnect_by_name(&self, tried: &[SocketAddr], err: anyhow::Error) -> Result<()> {
        let fresh: Vec<SocketAddr> = self
            .seeds
            .resolve(&self.nodes)
            .await
            .into_iter()
            .filter(|addr| !tried.contains(addr))
            .collect();
        if fresh.is_empty() {
            return Err(err);
        }
        let client = self
            .nodes
            .connect_any_prefetched(&fresh)
            .await
            .map_err(|by_name| {
                anyhow::anyhow!("{err:#}; nor did the names resolved again ({by_name:#})")
            })?;
        *self.client.write().await = client;
        // Every address tried just failed, so only the new ones and the
        // configured seeds are kept. Discovery adds the rest back.
        let mut next = fresh;
        for seed in self.seeds.addrs() {
            if !next.contains(&seed) {
                next.push(seed);
            }
        }
        *self.endpoints.write().await = next;
        Ok(())
    }

    /// Refresh if the broker supports it, and carry on if it does not.
    ///
    /// Discovery is an improvement on the seed list, never a precondition for
    /// using one: a cluster that cannot be asked leaves the client exactly as
    /// well off as it was before it asked.
    pub(super) async fn discover(&self) {
        let client = Arc::clone(&*self.client.read().await);
        if !client.supports_topology() {
            return;
        }
        if let Err(err) = self.refresh_topology().await {
            tracing::debug!(error = %err, "topology refresh failed; keeping the endpoints in hand");
        }
    }
}
