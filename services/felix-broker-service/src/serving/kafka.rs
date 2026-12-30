//! The Kafka listener: accepting connections, TLS, and answering
//! `felix_kafka`'s questions about this cluster.
//!
//! The protocol work is in the `felix-kafka` crate. This module is what only
//! the broker service knows: how tokens are verified, who leads each shard,
//! and where every broker's Kafka listener is.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use felix_authz::AuthzError;
use felix_broker::{
    Attribution, Broker, IdempotentOutcome, PublishOutcome, SequenceReuse, StreamHandle,
};
use felix_kafka::{
    Cluster, Endpoint, KafkaService, Placement, Principal, Produce, ProduceError, Proposed,
    Settings, ShardRef, WriteError, WritePermit,
};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::cluster::client_endpoints::ClientEndpoints;
use crate::config::KafkaListenerConfig;
use crate::observability::tenants;
use crate::serving::auth::BrokerAuth;
use crate::serving::limits::{PerIpLimiter, TenantRates};
use crate::shards::lifecycle::fence;
use crate::shards::routing::{Dispatch, Reason, StreamEngine, dispatch, dispatch_write};
use crate::shards::write::{self, ShardWrite, WriteAt, WriteFailure};
use crate::shards::{ShardKey, ShardKind};
use felix_replication::engine::CommitError;

/// A TLS handshake that has not finished by now is abandoned, so a client
/// that connects and sends nothing does not hold a connection slot.
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// The node id a broker outside a cluster answers as.
pub const STANDALONE_NODE_ID: &str = "felix";

/// [`Cluster`] for this broker.
pub struct BrokerCluster {
    auth: Arc<BrokerAuth>,
    endpoints: Option<Arc<ClientEndpoints>>,
    local: Endpoint,
    /// What a write waits on and how far a fetch may read.
    replication: Arc<StreamEngine>,
    quorum_timeout: Duration,
    quotas: Arc<TenantRates>,
}

impl BrokerCluster {
    /// `local_node_id` is the membership node id, or [`STANDALONE_NODE_ID`]
    /// outside a cluster; `advertise` is this broker's Kafka address.
    pub fn new(
        auth: Arc<BrokerAuth>,
        engine: Arc<StreamEngine>,
        endpoints: Option<Arc<ClientEndpoints>>,
        local_node_id: &str,
        advertise: &str,
    ) -> Result<Self> {
        let local = Endpoint::parse(local_node_id, advertise)
            .with_context(|| format!("Kafka advertise address {advertise:?}"))?;
        Ok(Self {
            auth,
            replication: engine,
            endpoints,
            local,
            quorum_timeout: Duration::from_secs(5),
            quotas: Arc::new(TenantRates::unlimited()),
        })
    }

    #[cfg(test)]
    pub(crate) fn engine(&self) -> &Arc<StreamEngine> {
        &self.replication
    }

    /// The tenant publish quotas a produce is charged to: the broker's own,
    /// so a tenant's QUIC and Kafka publishes share one budget.
    pub(crate) fn with_quotas(mut self, quotas: Arc<TenantRates>) -> Self {
        self.quotas = quotas;
        self
    }

    /// How long a write waits on the quorum marks a `Quorum` stream's write
    /// waits for, as the QUIC publish path does.
    pub fn with_writes(mut self, quorum_timeout: Duration) -> Self {
        self.quorum_timeout = quorum_timeout;
        self
    }

    fn key(shard: &ShardRef<'_>) -> ShardKey {
        ShardKey {
            tenant_id: shard.tenant_id.to_string(),
            namespace: shard.namespace.to_string(),
            stream: shard.stream.to_string(),
            shard: shard.shard,
            kind: ShardKind::Stream,
        }
    }

    /// Whether `handle`'s stream is written only by its shard's Raft group,
    /// as every durable stream is on a broker that runs Raft. True too while
    /// the shard closes, when the group is gone and the stream still open.
    fn written_on_raft(&self, handle: &StreamHandle) -> bool {
        self.replication.runs_raft() && handle.is_durable()
    }
}

#[async_trait]
impl Cluster for BrokerCluster {
    async fn authenticate(&self, tenant_id: &str, token: &str) -> Result<Principal, String> {
        self.authenticate_peer(tenant_id, token, &[]).await
    }

    async fn authenticate_peer(
        &self,
        tenant_id: &str,
        token: &str,
        peer_certs: &[Vec<u8>],
    ) -> Result<Principal, String> {
        let certs: Vec<rustls::pki_types::CertificateDer<'_>> = peer_certs
            .iter()
            .map(|der| rustls::pki_types::CertificateDer::from(der.as_slice()))
            .collect();
        let peer = (!certs.is_empty()).then_some(certs.as_slice());
        match self.auth.authenticate_peer(tenant_id, token, peer).await {
            Ok(context) => {
                let revocable = context.revocable;
                let watched = revocable.clone();
                Ok(
                    Principal::with_permissions(tenant_id, context.scope.into_matcher())
                        .with_revocation(move || revocable.is_revoked())
                        .with_end(move || {
                            let watched = watched.clone();
                            Box::pin(async move { watched.revoked().await })
                        }),
                )
            }
            Err(err) if err.is::<crate::serving::revocation::Revoked>() => {
                Err("token rejected: credential revoked".to_string())
            }
            // The token's own fault is safe to say. Anything else is the
            // control plane being unreachable, whose error text can carry its
            // URL, so it is logged here and not handed to the client.
            Err(err) if err.is::<crate::serving::auth::CredentialRefused>() => Err(err.to_string()),
            Err(err) => match err.downcast_ref::<AuthzError>() {
                Some(authz) => Err(format!("token rejected: {authz}")),
                None => {
                    tracing::warn!(error = %err, "kafka authentication could not verify a token");
                    Err("the broker could not verify the token right now".to_string())
                }
            },
        }
    }

    fn anonymous(&self, tenant_id: &str, peer_certs: &[Vec<u8>]) -> Result<Principal, String> {
        let principal = Principal::anonymous(tenant_id);
        if peer_certs.is_empty() {
            return Ok(principal);
        }
        let certs: Vec<rustls::pki_types::CertificateDer<'_>> = peer_certs
            .iter()
            .map(|der| rustls::pki_types::CertificateDer::from(der.as_slice()))
            .collect();
        // The same end a token on this connection would get, so the dev
        // switch never keeps a connection open past its certificate.
        let revocable = self
            .auth
            .chain_only(tenant_id, &certs)
            .map_err(|err| err.to_string())?;
        let watched = revocable.clone();
        Ok(principal
            .with_revocation(move || revocable.is_revoked())
            .with_end(move || {
                let watched = watched.clone();
                Box::pin(async move { watched.revoked().await })
            }))
    }

    fn brokers(&self) -> Vec<Endpoint> {
        let mut brokers = vec![self.local.clone()];
        let Some(endpoints) = &self.endpoints else {
            return brokers;
        };
        for endpoint in endpoints.kafka_snapshot().iter() {
            if endpoint.node_id == self.local.node_id {
                continue;
            }
            match Endpoint::parse(endpoint.node_id.clone(), &endpoint.addr) {
                Some(parsed) => brokers.push(parsed),
                None => tracing::warn!(
                    node_id = %endpoint.node_id,
                    addr = %endpoint.addr,
                    "skipping a broker whose Kafka address does not parse",
                ),
            }
        }
        brokers
    }

    fn local_node_id(&self) -> String {
        self.local.node_id.clone()
    }

    fn placement(&self, shard: &ShardRef<'_>) -> Placement {
        let key = Self::key(shard);
        let route = self
            .replication
            .serving()
            .and_then(|ingress| ingress.route(&key));
        let engine_placed = self
            .replication
            .serving()
            .and_then(|ingress| ingress.engine_placement(&key));
        let replicas_for = |leader: &str| -> Vec<String> {
            if let Some(route) = &route {
                return route
                    .replicas
                    .iter()
                    .map(|replica| replica.node_id.clone())
                    .collect();
            }
            let Some(placed) = &engine_placed else {
                return Vec::new();
            };
            let mut out = Vec::new();
            for node in std::iter::once(&placed.leader).chain(&placed.replicas) {
                if !node.is_empty()
                    && node != leader
                    && !out.iter().any(|existing| existing == node)
                {
                    out.push(node.clone());
                }
            }
            out
        };
        let dispatched = dispatch(
            self.replication.serving().map(|ingress| &**ingress),
            &self.replication,
            &key,
        );
        // Only the elected leader of a Raft shard takes its produce and
        // fetch. `dispatch` names where a forward goes, which can be no
        // broker at all when the leader is in a region this broker does not
        // forward to or has no address for here. A Kafka client connects to
        // the leader itself, so it is told the leader the member here follows.
        if !matches!(dispatched, Dispatch::Local { .. })
            && let Some(leader) = self
                .replication
                .serving()
                .and_then(|ingress| ingress.engine_elected_leader(&key))
        {
            let replicas = replicas_for(&leader);
            return Placement::Remote { leader, replicas };
        }
        match dispatched {
            Dispatch::Local { .. } => Placement::Local {
                replicas: replicas_for(&self.local.node_id),
            },
            Dispatch::Forward { node_id, .. } => {
                let replicas = replicas_for(&node_id);
                Placement::Remote {
                    leader: node_id,
                    replicas,
                }
            }
            // This broker will not forward across regions, but a Kafka client
            // connects to the leader itself.
            Dispatch::Unavailable(Reason::RegionNotRoutable { .. }) => {
                let leader = route
                    .as_ref()
                    .map(|route| route.leader.node_id.clone())
                    .or_else(|| {
                        engine_placed
                            .as_ref()
                            .filter(|placed| !placed.leader.is_empty())
                            .map(|placed| placed.leader.clone())
                    });
                match leader {
                    Some(leader) => {
                        let replicas = replicas_for(&leader);
                        Placement::Remote { leader, replicas }
                    }
                    None => Placement::Unavailable,
                }
            }
            Dispatch::Unavailable(_) => Placement::Unavailable,
        }
    }

    async fn admit_write(&self, shard: &ShardRef<'_>) -> Result<WritePermit, WriteError> {
        // The same gates as a QUIC publish (`route.rs`, then the worker's
        // check): the shard dispatched here, and the lease against the clock,
        // except on a shard whose followers decide its acks.
        let key = Self::key(shard);
        // A Raft shard is written at the term this broker leads;
        // `produce` proposes it.
        let on_raft = self.replication.on_raft(&key);
        if on_raft && let Some(term) = self.replication.raft_term(&key) {
            return Ok(WritePermit::at(term));
        }
        let ingress = self.replication.serving().map(|ingress| &**ingress);
        match dispatch_write(ingress, &self.replication, &key).await {
            Dispatch::Local { .. } if on_raft => Err(WriteError::NotLeader),
            Dispatch::Local { .. } => match fence::enter(ingress, Some(&key)) {
                Ok(()) => Ok(WritePermit::default()),
                Err(_) => Err(WriteError::NotLeader),
            },
            // A Kafka client goes to the leader itself, so nothing is
            // forwarded: it is sent back to Metadata.
            _ => Err(WriteError::NotLeader),
        }
    }

    fn refuses_record_headers(
        &self,
        broker: &Broker,
        shard: &ShardRef<'_>,
    ) -> Option<&'static str> {
        (self.replication.on_raft(&Self::key(shard)) && !broker.raft_record_headers_allowed())
            .then(|| felix_common::fleet::RAFT_RECORD_HEADERS.name())
    }

    async fn produce(
        &self,
        broker: &Broker,
        shard: &ShardRef<'_>,
        handle: &StreamHandle,
        permit: &WritePermit,
        produce: Produce<'_>,
    ) -> Option<Result<Proposed, ProduceError>> {
        if !self.written_on_raft(handle) {
            return None;
        }
        // Its group may have closed since the write was admitted. That is
        // refused as not the leader, with nothing written.
        let key = Self::key(shard);
        Some(
            self.produce_on_raft(broker, &key, handle, permit.generation(), produce)
                .await,
        )
    }

    async fn await_consistency(
        &self,
        shard: &ShardRef<'_>,
        handle: &StreamHandle,
        outcome: &PublishOutcome,
        _generation: u64,
    ) -> Result<(), WriteError> {
        // `produce` answered at what the level asks for, or later. A group
        // that closed since does not undo that, and an error here would have
        // the producer write the batch again.
        if self.written_on_raft(handle) {
            return Ok(());
        }
        let serving = self.replication.serving();
        let key = serving.map(|_| Self::key(shard));
        let committed = self
            .replication
            .check_acknowledgeable(handle, key.as_ref(), outcome);
        fence::answer(serving.map(|ingress| &**ingress), key.as_ref(), committed).map_err(|err| {
            match err.downcast_ref::<CommitError>() {
                Some(CommitError::TimedOut { .. }) => WriteError::QuorumTimeout,
                _ => WriteError::LeadershipLost,
            }
        })
    }

    fn committed_until(
        &self,
        shard: &ShardRef<'_>,
        handle: &StreamHandle,
    ) -> Result<Option<u64>, felix_kafka::Unreadable> {
        let key = Self::key(shard);
        self.replication
            .read_bound(Some(handle.consistency()), &key)
            .map_err(|unreadable| match unreadable {
                felix_replication::engine::Unreadable::NotServed => {
                    felix_kafka::Unreadable::NotServed
                }
                felix_replication::engine::Unreadable::Settling => {
                    felix_kafka::Unreadable::Settling
                }
            })
    }

    fn admit_produce(&self, tenant_id: &str, records: u64, bytes: u64) -> Duration {
        tenants::record_published(tenant_id, records, bytes);
        let hold = self.quotas.charge(tenant_id, records, bytes);
        if !hold.is_zero() {
            tenants::record_throttled(tenant_id, tenants::THROTTLE_DELAYED);
        }
        hold
    }
}

impl BrokerCluster {
    /// Propose a produce to `key`'s Raft group at `term`, and return its
    /// commit to wait on. The next produce can be proposed behind it
    /// straight away: a later entry never commits without the ones before it.
    ///
    /// An idempotent producer's records are each a batch of their own at
    /// their own sequence, which is how the hybrid stores them
    /// (`Broker::publish_records_idempotent`) and the one-record batch a
    /// Raft shard takes. They are checked and proposed together, under one
    /// turn, so a request costs one round through the group, not one per
    /// record. A re-send finds the records the log holds and writes the
    /// rest.
    async fn produce_on_raft(
        &self,
        broker: &Broker,
        key: &ShardKey,
        handle: &StreamHandle,
        term: u64,
        produce: Produce<'_>,
    ) -> Result<Proposed, ProduceError> {
        // `refuses_record_headers` turned away headers the group cannot
        // store yet, before the quota was charged.
        let headers = produce.headers;
        let at = WriteAt {
            broker,
            handle,
            term,
            timeout: self.quorum_timeout,
        };
        let Some((producer_id, sequence)) = produce.producer else {
            let attribution = Attribution {
                publisher: None,
                headers: headers.map(<[_]>::to_vec),
            };
            let write = ShardWrite::Plain {
                payloads: produce.payloads.to_vec(),
                attribution,
            };
            let proposed = self.replication.write(key, at, write);
            return produced(proposed);
        };
        let first = broker.record_sequence(handle, producer_id, sequence);
        let turn = broker.producer_turn(handle, producer_id).await;
        let attribution = Attribution {
            publisher: None,
            headers: headers.map(<[_]>::to_vec),
        };
        let write = ShardWrite::IdempotentRecords {
            turn,
            first_sequence: first,
            // Kafka answers a re-send by its numbers alone.
            reuse: SequenceReuse::AnswerDuplicate,
            payloads: produce.payloads.to_vec(),
            attribution,
        };
        produced(self.replication.write(key, at, write))
    }
}

/// What a Raft write of a produce answers the client.
fn produced(proposed: Result<write::Proposed, WriteFailure>) -> Result<Proposed, ProduceError> {
    let proposed = proposed.map_err(produce_error)?;
    Ok(Box::pin(async move {
        let written = proposed.complete().await.map_err(produce_error)?;
        Ok(IdempotentOutcome {
            outcome: PublishOutcome {
                subscribers: 0,
                offsets: written.offsets,
            },
            duplicate: written.duplicate,
        })
    }))
}

fn produce_error(failed: WriteFailure) -> ProduceError {
    match failed {
        WriteFailure::NotLeading(_) => ProduceError::Write(WriteError::NotLeader),
        WriteFailure::Broker(err) => ProduceError::Broker(err),
        WriteFailure::Engine(CommitError::TimedOut { .. }) => {
            ProduceError::Write(WriteError::QuorumTimeout)
        }
        // The group can never take the batch, so sending it again is no use.
        WriteFailure::Engine(CommitError::TooLarge { .. } | CommitError::TooManyRecords { .. }) => {
            ProduceError::Write(WriteError::TooLarge)
        }
        WriteFailure::Engine(_) => ProduceError::Write(WriteError::LeadershipLost),
    }
}

/// A bound Kafka listener, not yet accepting.
pub struct KafkaListener {
    listener: TcpListener,
    tls: Option<TlsAcceptor>,
    service: KafkaService,
    max_connections: usize,
    per_ip: Arc<PerIpLimiter>,
}

impl KafkaListener {
    /// Bind the listener. `tls` is required when the config asks for TLS.
    pub async fn bind(
        config: &KafkaListenerConfig,
        tls: Option<Arc<rustls::ServerConfig>>,
        broker: Arc<Broker>,
        cluster: Arc<dyn Cluster>,
        cluster_id: String,
    ) -> Result<Self> {
        let listener = TcpListener::bind(config.listen)
            .await
            .with_context(|| format!("bind the Kafka listener on {}", config.listen))?;
        let tls = match (config.tls, tls) {
            (true, Some(server)) => Some(TlsAcceptor::from(server)),
            (true, None) => anyhow::bail!("FELIX_KAFKA_TLS is on but no certificate was given"),
            (false, _) => None,
        };
        let service = KafkaService::new(
            broker,
            cluster,
            Settings {
                anonymous_tenant: config.anonymous_tenant.clone(),
                default_namespace: config.default_namespace.clone(),
                cluster_id,
                auth_timeout: Duration::from_millis(config.auth_timeout_ms),
                record_headers: config.record_headers,
            },
        );
        Ok(Self {
            listener,
            tls,
            service,
            max_connections: config.max_connections,
            per_ip: PerIpLimiter::new(config.max_connections_per_ip),
        })
    }

    pub fn local_addr(&self) -> Result<std::net::SocketAddr> {
        Ok(self.listener.local_addr()?)
    }

    /// Accept until `shutdown`, serving each connection on `connections` so a
    /// drain waits for it. A connection sees the same token and closes
    /// between requests, or ends a long-polling fetch early.
    pub async fn serve(self, shutdown: CancellationToken, connections: TaskTracker) {
        let slots = Arc::new(Semaphore::new(self.max_connections));
        loop {
            let accepted = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                accepted = self.listener.accept() => accepted,
            };
            let (socket, peer) = match accepted {
                Ok(accepted) => accepted,
                Err(err) => {
                    tracing::warn!(error = %err, "kafka accept failed");
                    // Out of descriptors, the pending connection stays queued
                    // and the next accept fails at once; pause rather than spin.
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    continue;
                }
            };
            // Per address first, so one host at its cap is refused without
            // taking a slot from the shared pool even briefly.
            let Some(per_ip) = self.per_ip.try_acquire(peer.ip()) else {
                tracing::debug!(%peer, max = self.per_ip.max(), "kafka per-address connection limit reached; closing");
                metrics::counter!("felix_kafka_refused_total", "reason" => "per_ip_limit")
                    .increment(1);
                continue;
            };
            let Ok(slot) = Arc::clone(&slots).try_acquire_owned() else {
                tracing::warn!(%peer, max = self.max_connections, "kafka connection limit reached; closing");
                metrics::counter!("felix_kafka_refused_total", "reason" => "connection_limit")
                    .increment(1);
                continue;
            };
            let _ = socket.set_nodelay(true);
            let tls = self.tls.clone();
            let service = self.service.clone();
            let shutdown = shutdown.clone();
            connections.spawn(async move {
                let _slot = slot;
                let _per_ip = per_ip;
                match tls {
                    None => service.serve_connection(socket, shutdown).await,
                    Some(tls) => {
                        match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, tls.accept(socket)).await
                        {
                            Ok(Ok(stream)) => {
                                // Kept for SASL, which binds the token to the
                                // certificate when the broker is set to.
                                let peer_certs = stream
                                    .get_ref()
                                    .1
                                    .peer_certificates()
                                    .map(|chain| chain.iter().map(|der| der.to_vec()).collect())
                                    .unwrap_or_default();
                                service
                                    .serve_connection_with_peer(stream, peer_certs, shutdown)
                                    .await;
                            }
                            Ok(Err(err)) => {
                                tracing::debug!(%peer, error = %err, "kafka TLS handshake failed");
                            }
                            Err(_) => tracing::debug!(%peer, "kafka TLS handshake timed out"),
                        }
                    }
                }
            });
        }
    }
}

/// The TLS config the Kafka listener serves, from the broker's certificate.
pub fn tls_config(
    cert: rustls::pki_types::CertificateDer<'static>,
    key: rustls::pki_types::PrivateKeyDer<'static>,
) -> Result<Arc<rustls::ServerConfig>> {
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_protocol_versions(rustls::ALL_VERSIONS)
    .context("kafka TLS protocol versions")?
    .with_no_client_auth()
    .with_single_cert(vec![cert], key)
    .context("kafka TLS certificate")?;
    Ok(Arc::new(config))
}

#[cfg(test)]
mod tests;
