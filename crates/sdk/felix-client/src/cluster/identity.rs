//! A cluster client acting as another principal over the same connections.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use tokio::sync::RwLock;

use super::Client;
use super::nodes::Nodes;
use crate::auth::{StaticToken, TokenProvider};

impl Client {
    /// A cluster client that acts as another principal over this one's
    /// connections, and follows shards and failovers as this one does.
    ///
    /// It is [`Connection::with_identity`](crate::Connection::with_identity) for
    /// every broker this client reaches: each stream it opens authenticates
    /// with `tenant_id` and a token from `tokens`, and the broker checks each
    /// request against that token's grants alone. When it needs a broker,
    /// such as the new owner of a moved shard or a replacement for a failed
    /// one, it uses this client's connections to that broker, opening one only
    /// where this client would, so a gateway's connection count does not grow
    /// with the users it serves.
    ///
    /// Routing state (shard owners, widths, group and cache routes) is its
    /// own, learned from its own requests. It starts from this client's
    /// endpoints and connects to the broker this client is using now, opening
    /// one publish stream and one cache stream there before returning, so a
    /// refused token fails here. Dropping it closes its streams and leaves the
    /// connections, and every other identity on them, alone.
    ///
    /// The limits are those of `Connection::with_identity`: per-identity publish
    /// admission on the client, and on each broker a per-identity
    /// subscription cap and publish byte budget under a ceiling the identities
    /// on a connection share. A refused publish ends the stream it was
    /// sent on, so a gateway that forwards publishes its users may not make
    /// should replace the client after a refusal.
    pub async fn with_identity(
        &self,
        tenant_id: impl Into<String>,
        tokens: Arc<dyn TokenProvider>,
    ) -> Result<Client> {
        let nodes = Arc::new(Nodes::for_identity(&self.nodes, tenant_id.into(), tokens));
        let mut endpoints = self.endpoints().await;
        // The broker in use first, so an identity starts where its parent is.
        let in_use = self.client().await.dialled();
        endpoints.sort_by_key(|addr| *addr != in_use);
        let client = nodes.connect_any(&endpoints).await?;
        let holder = Arc::new(RwLock::new(client));
        let owners = Arc::new(RwLock::new(HashMap::new()));
        let widths = super::cluster_widths(&holder);
        let endpoints = Arc::new(RwLock::new(self.endpoints().await));
        Ok(Client {
            reconnects: Arc::new(super::reconnect::Reconnects::new(
                &holder,
                &nodes,
                &self.seeds,
                &endpoints,
            )),
            discovery: super::discovery::Discovery::new(&holder, &widths, &nodes, &owners),
            seeds: Arc::clone(&self.seeds),
            endpoints,
            policy: self.policy.clone(),
            widths,
            client: holder,
            owners,
            group_routes: RwLock::new(HashMap::new()),
            down_redirects: std::sync::Mutex::new(HashMap::new()),
            cache_routes: RwLock::new(HashMap::new()),
            nodes,
            publish_resends: Default::default(),
        })
    }

    /// [`Client::with_identity`] with a fixed token, for one that will
    /// not outlive the returned client.
    pub async fn with_identity_token(
        &self,
        tenant_id: impl Into<String>,
        token: impl Into<String>,
    ) -> Result<Client> {
        self.with_identity(tenant_id, Arc::new(StaticToken(token.into())))
            .await
    }
}
