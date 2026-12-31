//! The running cluster a test holds.
//!
//! What a test does with it is split by what it touches, one file per concern
//! below; each extends `impl Cluster`. They are children of this module so the
//! fields that are not part of the API can stay private.

mod caches;
mod faults;
mod fleet;
mod groups;
mod kept_logs;
mod metrics;
mod ownership;
mod placement;
mod power_loss;
mod restarts;
mod startup;
mod streams;

pub(crate) use kept_logs::capture_control_plane;
pub use ownership::Assignment;
pub(crate) use placement::ShardStatus;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use crate::node::{BrokerNode, FAILURE_LOG_LINES};
use crate::proxy::Links;
use crate::{ClusterConfig, ControlPlane, Credentials, session};

/// How long any single start-up wait may take before the harness gives up.
const READY_TIMEOUT: Duration = Duration::from_secs(30);

/// A running cluster.
pub struct Cluster {
    pub control_plane: Option<ControlPlane>,
    pub nodes: Vec<BrokerNode>,
    pub tenant_id: String,
    pub namespace: String,
    /// Mints every token on use, so none expires while the cluster runs.
    credentials: Credentials,
    /// Keeps each broker's token file current; stops with the cluster.
    _node_token_renewal: tokio_util::task::AbortOnDropHandle<()>,
    http: reqwest::Client,
    /// Kept so a broker that loses the port race can be started again.
    binary: PathBuf,
    config: ClusterConfig,
    /// The proxies every link runs through, when the config asked for them.
    /// Dropped after the brokers, which is the order `Drop` fields run in.
    links: Option<Links>,
    /// What has been injected and not yet healed.
    faults: std::sync::Mutex<faults::Injected>,
    /// The control plane while [`Self::crash_control_plane`] has it down.
    crashed_control_plane: Option<crate::controlplane::StoppedControlPlane>,
    /// Held so the data directories outlive the brokers and are removed with
    /// the cluster.
    _root: tempfile::TempDir,
}

impl Cluster {
    /// The control plane's address. Panics once it has been stopped, which is
    /// deliberate: a caller reading this after `stop_control_plane` is asking
    /// for a service that is gone.
    pub fn control_plane_url(&self) -> &str {
        &self.control_plane().base_url
    }

    /// What the harness mints its tokens with.
    pub fn credentials(&self) -> &Credentials {
        &self.credentials
    }

    /// Presented to brokers over QUIC. See [`Credentials::client_token`].
    pub fn client_token(&self) -> String {
        self.credentials.client_token()
    }

    /// Presented to brokers by a writer that trims stream heads. See
    /// [`Credentials::trimmer_token`].
    pub fn trimmer_token(&self) -> String {
        self.credentials.trimmer_token()
    }

    /// Claims leases in `cache` and holds the template for their outputs. See
    /// [`Credentials::lease_node_token`].
    pub fn lease_node_token(&self, namespace: &str, cache: &str) -> String {
        self.credentials.lease_node_token(namespace, cache)
    }

    /// Presented to the control plane's HTTP API for reads.
    pub fn admin_token(&self) -> String {
        self.credentials.admin_token()
    }

    /// Presented for membership writes, which reads alone cannot do.
    pub fn operator_token(&self) -> String {
        self.credentials.operator_token()
    }

    /// May subscribe, may not publish.
    pub fn subscribe_only_token(&self) -> String {
        self.credentials.subscribe_only_token()
    }

    /// Presented to brokers to inspect what they hold.
    pub fn inspector_token(&self) -> String {
        self.credentials.inspector_token()
    }

    /// Presented to brokers to redrive or discard a dead letter.
    pub fn group_operator_token(&self) -> String {
        self.credentials.group_operator_token()
    }

    /// Give `tenant_id` an encryption key sealed under this cluster's root key.
    pub async fn enable_tenant_encryption(&self, tenant_id: &str) -> anyhow::Result<()> {
        let key_file = self._root.path().join("encryption-root.key");
        self.control_plane()
            .enable_tenant_encryption(tenant_id, &key_file)
            .await
    }

    /// Create another tenant, namespace, and stream on a running cluster and
    /// return a client token for that tenant.
    pub async fn seed_tenant_stream(
        &self,
        tenant_id: &str,
        namespace: &str,
        spec: &crate::StreamSpec,
    ) -> anyhow::Result<String> {
        use anyhow::Context as _;
        let cp = self.control_plane();
        cp.seed_tenant(tenant_id).await?;
        let creds = cp.credentials(tenant_id);
        let admin = creds.admin_token();
        let base = &cp.base_url;
        self.http
            .post(format!("{base}/v1/tenants/{tenant_id}/namespaces"))
            .bearer_auth(&admin)
            .json(&serde_json::json!({
                "tenant_id": tenant_id,
                "namespace": namespace,
                "display_name": namespace,
            }))
            .send()
            .await
            .context("send create namespace")?
            .error_for_status()
            .context("create namespace")?;
        self.http
            .post(format!(
                "{base}/v1/tenants/{tenant_id}/namespaces/{namespace}/streams"
            ))
            .bearer_auth(&admin)
            .json(&serde_json::json!({
                "tenant_id": tenant_id,
                "namespace": namespace,
                "stream": spec.name,
                "kind": "Stream",
                "shards": spec.shards,
                "replication_factor": spec.replication_factor,
                "retention": { "max_age_seconds": null, "max_size_bytes": null },
                "consistency": spec.consistency,
                "region": spec.region,
                "delivery": "AtLeastOnce",
                "durable": spec.durable,
                "mount": spec.mount,
            }))
            .send()
            .await
            .context("send create stream")?
            .error_for_status()
            .context("create stream")?;
        Ok(creds.client_token())
    }

    /// Everything another process needs to talk to this cluster. Its tokens
    /// are fresh as of this call; see [`Credentials::renew_interval`].
    pub fn session(&self) -> session::Session {
        session::Session {
            control_plane: self.control_plane_url().to_string(),
            tenant_id: self.tenant_id.clone(),
            namespace: self.namespace.clone(),
            client_token: self.client_token(),
            admin_token: self.admin_token(),
            nodes: self
                .nodes
                .iter()
                .map(|node| session::SessionNode {
                    node_id: node.node_id.clone(),
                    client_addr: node.client_addr,
                    metrics_addr: node.metrics_addr,
                    cert_file: Some(node.client_certificate()),
                })
                .collect(),
        }
    }

    /// Every broker's id, in start order.
    pub fn node_ids(&self) -> Vec<String> {
        self.nodes.iter().map(|n| n.node_id.clone()).collect()
    }

    /// The broker named `node_id`, if the cluster has one.
    pub fn node(&self, node_id: &str) -> Option<&BrokerNode> {
        self.nodes.iter().find(|node| node.node_id == node_id)
    }

    /// Every broker's client address, for a seed list.
    pub fn broker_addrs(&self) -> Vec<SocketAddr> {
        self.nodes.iter().map(|node| node.client_addr).collect()
    }

    /// Stop everything. Called by `Drop` too, so an aborted test leaves nothing
    /// behind — this exists for the case where a caller wants to wait for it.
    pub async fn shutdown(mut self) {
        self.kill_brokers();
        if let Some(control_plane) = self.control_plane.take() {
            control_plane.shutdown().await;
        }
    }

    /// The Raft target the control plane holds for `stream`'s shard
    /// `shard`, as copy id by broker. `None` while it has none.
    pub async fn raft_target(
        &self,
        stream: &str,
        shard: u32,
    ) -> anyhow::Result<Option<std::collections::BTreeMap<String, u64>>> {
        self.raft_target_of(
            felix_controlplane_service::model::ShardKind::Stream,
            stream,
            shard,
        )
        .await
    }

    /// [`Self::raft_target`] for a stream or a cache shard.
    pub async fn raft_target_of(
        &self,
        kind: felix_controlplane_service::model::ShardKind,
        name: &str,
        shard: u32,
    ) -> anyhow::Result<Option<std::collections::BTreeMap<String, u64>>> {
        let record = self
            .control_plane()
            .shard_record(&self.shard_key(kind, name, shard))
            .await?;
        Ok(record.raft.target().map(|target| target.members.clone()))
    }

    /// Whether `stream`'s shard `shard` can change its Raft set: the control
    /// plane stores a target for the current set and a leader of that group
    /// has reported it formed. A move or replacement is refused until then.
    pub async fn raft_set_settled(&self, stream: &str, shard: u32) -> anyhow::Result<bool> {
        self.raft_set_settled_of(
            felix_controlplane_service::model::ShardKind::Stream,
            stream,
            shard,
        )
        .await
    }

    /// [`Self::raft_set_settled`] for a stream or a cache shard.
    pub async fn raft_set_settled_of(
        &self,
        kind: felix_controlplane_service::model::ShardKind,
        name: &str,
        shard: u32,
    ) -> anyhow::Result<bool> {
        let record = self
            .control_plane()
            .shard_record(&self.shard_key(kind, name, shard))
            .await?;
        let targeted = record.raft.target().is_some_and(|target| {
            target
                .members
                .keys()
                .eq(record.nodes().collect::<std::collections::BTreeSet<_>>())
        });
        Ok(targeted && !record.holds_unformed_set())
    }

    fn shard_key(
        &self,
        kind: felix_controlplane_service::model::ShardKind,
        name: &str,
        shard: u32,
    ) -> felix_controlplane_service::model::ShardKey {
        felix_controlplane_service::model::ShardKey {
            tenant_id: self.tenant_id.clone(),
            namespace: self.namespace.clone(),
            stream: name.to_string(),
            shard,
            kind,
        }
    }

    fn control_plane(&self) -> &ControlPlane {
        self.control_plane
            .as_ref()
            .expect("control plane is only taken during shutdown")
    }

    fn kill_brokers(&mut self) {
        self.stop_following_clock();
        for node in &mut self.nodes {
            if let Some(mut process) = node.take_process() {
                let _ = process.kill();
                let _ = process.wait();
            }
        }
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        // On the way out of a failing test, say what the brokers were saying.
        //
        // Otherwise an assertion failure gives the assertion and nothing else:
        // the data root is a `TempDir` and takes every broker log with it. A CI
        // failure like "broker-2 never started forwarding after it moved" would
        // leave no way to ask *why* without reproducing it, which is the one
        // thing a timing-dependent failure will not do on request.
        //
        // Only while panicking, so a passing run stays quiet. Brokers only:
        // the control plane runs in-process, so its tracing is already on this
        // test's stderr.
        if std::thread::panicking() {
            eprintln!("\n--- broker logs (printed because the test failed) ---");
            for node in &self.nodes {
                eprintln!("{}", node.failure_log(FAILURE_LOG_LINES));
            }
            eprintln!("--- end broker logs ---\n");
        }

        // A panicking test must not leave broker processes running. The data
        // root is a `TempDir`, so it goes with this too — but only after the
        // processes holding it are gone.
        self.kill_brokers();
        self.keep_logs();
    }
}
