//! Periodic broker-to-control-plane storage usage reports and answer handling.
//!
//! Every 5 seconds (and after registration or a control-plane term change) a
//! broker reports the counted sizes (`max(log + snapshot, 1 MiB)`) of the
//! durable stream and cache shards it leads, its per-tenant `.kept/` bytes,
//! and whether its own disk is low. It assembles paginated answers whole
//! before applying them, echoes the last applied `answer_version`, and feeds
//! `low_disk_nodes` into [`felix_broker::StorageGuard`].
//!
//! See `docs/tenant-storage-quotas-design.md`, "The report".

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use felix_broker::{DiskRoom, StorageGuard};
use felix_replication::controlplane_link::ControlPlaneLink;
use felix_replication::{ShardKey, ShardKind};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::RaftShards;
use crate::cluster::credential::NodeCredential;
use crate::cluster::membership::RootSequenceSlot;

/// How often storage usage is reported to the control plane.
pub(crate) const INTERVAL: Duration = Duration::from_secs(5);

/// Maximum shards carried in one request.
const MAX_BATCH: usize = 1024;

/// Timeout for one HTTP report call.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Metric: age in seconds since the last complete storage-usage answer.
const ANSWER_AGE_SECONDS: &str = "felix_storage_usage_answer_age_seconds";

/// One led shard sample collected from the local Raft runtime.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ShardSample {
    pub(crate) tenant_id: String,
    pub(crate) namespace: String,
    pub(crate) stream: String,
    pub(crate) kind: ShardKind,
    pub(crate) shard: u32,
    pub(crate) incarnation: u64,
    pub(crate) term: u64,
    pub(crate) bytes: u64,
}

impl ShardSample {
    fn key(&self) -> (ShardKey, u64) {
        (
            ShardKey {
                tenant_id: self.tenant_id.clone(),
                namespace: self.namespace.clone(),
                stream: self.stream.clone(),
                kind: self.kind,
                shard: self.shard,
            },
            self.incarnation,
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ReportRequest {
    pub(crate) incarnation: u64,
    pub(crate) storage_id: String,
    pub(crate) sequence: u64,
    pub(crate) control_plane_term: u64,
    pub(crate) full: bool,
    pub(crate) disk_low: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) answer_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) answers_after: Option<String>,
    #[serde(default)]
    pub(crate) shards: Vec<ShardSample>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) kept_bytes: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TenantUsageAnswer {
    pub(crate) tenant_id: String,
    #[serde(default)]
    pub(crate) limit_bytes: Option<u64>,
    pub(crate) used_bytes: u64,
    pub(crate) settled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct NamespaceUsageAnswer {
    pub(crate) tenant_id: String,
    pub(crate) namespace: String,
    #[serde(default)]
    pub(crate) limit_bytes: Option<u64>,
    pub(crate) used_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ShardUsageAnswer {
    pub(crate) tenant_id: String,
    pub(crate) namespace: String,
    pub(crate) stream: String,
    pub(crate) kind: ShardKind,
    pub(crate) shard: u32,
    pub(crate) incarnation: u64,
    pub(crate) term: u64,
    pub(crate) bytes: u64,
    pub(crate) replicas: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(crate) struct ReportResponse {
    pub(crate) control_plane_term: u64,
    pub(crate) answer_version: String,
    pub(crate) full: bool,
    #[serde(default)]
    pub(crate) next_cursor: Option<String>,
    #[serde(default)]
    pub(crate) tenants: Vec<TenantUsageAnswer>,
    #[serde(default)]
    pub(crate) namespaces: Vec<NamespaceUsageAnswer>,
    #[serde(default)]
    pub(crate) shards: Vec<ShardUsageAnswer>,
    #[serde(default)]
    pub(crate) low_disk_nodes: Vec<String>,
}

/// Persisted on-disk copy of the last complete storage-usage answer so a
/// broker restarted during a control-plane outage still enforces quotas.
pub(crate) const ANSWER_FILE_NAME: &str = "storage-usage-answer.json";
const ANSWER_TMP_NAME: &str = "storage-usage-answer.json.tmp";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PersistedAnswer {
    pub(crate) control_plane_term: u64,
    #[serde(default)]
    pub(crate) answer_version: Option<String>,
    #[serde(default)]
    pub(crate) tenants: Vec<TenantUsageAnswer>,
    #[serde(default)]
    pub(crate) namespaces: Vec<NamespaceUsageAnswer>,
    #[serde(default)]
    pub(crate) shards: Vec<ShardUsageAnswer>,
}

impl PersistedAnswer {
    pub(crate) fn to_guard_input(&self) -> felix_broker::StorageAnswerInput {
        felix_broker::StorageAnswerInput {
            control_plane_term: self.control_plane_term,
            full: true,
            tenants: self
                .tenants
                .iter()
                .map(|t| felix_broker::TenantAnswerInput {
                    tenant_id: t.tenant_id.clone(),
                    limit_bytes: t.limit_bytes,
                    used_bytes: t.used_bytes,
                    settled: t.settled,
                })
                .collect(),
            namespaces: self
                .namespaces
                .iter()
                .map(|ns| felix_broker::NamespaceAnswerInput {
                    tenant_id: ns.tenant_id.clone(),
                    namespace: ns.namespace.clone(),
                    limit_bytes: ns.limit_bytes,
                    used_bytes: ns.used_bytes,
                })
                .collect(),
            shards: self
                .shards
                .iter()
                .map(|s| felix_broker::ShardAnswerInput {
                    key: felix_broker::ShardQuotaKey::new(
                        &s.tenant_id,
                        &s.namespace,
                        &s.stream,
                        s.kind == ShardKind::Cache,
                        s.shard,
                    ),
                    incarnation: s.incarnation,
                    bytes: s.bytes,
                    replicas: s.replicas,
                })
                .collect(),
        }
    }
}

/// Write `answer` atomically beside the existing file and rename it into place.
/// On failure (e.g. a full disk), the previous file stays intact.
pub(crate) fn persist_answer(
    root: &std::path::Path,
    answer: &PersistedAnswer,
) -> std::io::Result<()> {
    use std::io::Write;
    let bytes = serde_json::to_vec(answer)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    let tmp = root.join(ANSWER_TMP_NAME);
    let target = root.join(ANSWER_FILE_NAME);
    let mut file = std::fs::File::create(&tmp)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, &target)?;
    Ok(())
}

/// Load the last persisted answer from `root`, or return `None` (logging why)
/// when missing or unreadable.
pub(crate) fn load_persisted_answer(root: &std::path::Path) -> Option<PersistedAnswer> {
    let path = root.join(ANSWER_FILE_NAME);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            tracing::info!(
                path = %path.display(),
                "no persisted storage-usage answer file; enforcing quotas once first control-plane answer arrives"
            );
            return None;
        }
        Err(err) => {
            tracing::warn!(
                path = %path.display(),
                error = %err,
                "could not read persisted storage-usage answer file; enforcing nothing until first control-plane answer arrives"
            );
            return None;
        }
    };
    match serde_json::from_slice(&bytes) {
        Ok(parsed) => Some(parsed),
        Err(err) => {
            tracing::warn!(
                path = %path.display(),
                error = %err,
                "could not decode persisted storage-usage answer file; enforcing nothing until first control-plane answer arrives"
            );
            None
        }
    }
}

/// Complete usage answer assembled from one or more pages and applied locally.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct AppliedAnswer {
    pub(crate) tenants: BTreeMap<String, TenantUsageAnswer>,
    pub(crate) namespaces: BTreeMap<(String, String), NamespaceUsageAnswer>,
    pub(crate) shards: BTreeMap<(ShardKey, u64), ShardUsageAnswer>,
    pub(crate) low_disk_nodes: BTreeSet<String>,
}

impl AppliedAnswer {
    fn to_persisted(
        &self,
        control_plane_term: u64,
        answer_version: Option<String>,
    ) -> PersistedAnswer {
        PersistedAnswer {
            control_plane_term,
            answer_version,
            tenants: self.tenants.values().cloned().collect(),
            namespaces: self.namespaces.values().cloned().collect(),
            shards: self.shards.values().cloned().collect(),
        }
    }

    fn apply(&mut self, full: bool, pages: Vec<ReportResponse>) {
        if full {
            self.tenants.clear();
            self.namespaces.clear();
            self.shards.clear();
        }
        // Low-disk peers always reflect the complete latest answer so nodes
        // that recovered are cleared immediately.
        self.low_disk_nodes.clear();
        for page in pages {
            for tenant in page.tenants {
                self.tenants.insert(tenant.tenant_id.clone(), tenant);
            }
            for ns in page.namespaces {
                self.namespaces
                    .insert((ns.tenant_id.clone(), ns.namespace.clone()), ns);
            }
            for shard in page.shards {
                let key = (
                    ShardKey {
                        tenant_id: shard.tenant_id.clone(),
                        namespace: shard.namespace.clone(),
                        stream: shard.stream.clone(),
                        kind: shard.kind,
                        shard: shard.shard,
                    },
                    shard.incarnation,
                );
                self.shards.insert(key, shard);
            }
            for node in page.low_disk_nodes {
                self.low_disk_nodes.insert(node);
            }
        }
    }
}

/// Stateful driver for one broker's storage-usage reporting loop.
#[derive(Debug, Default)]
pub(crate) struct Reporter {
    incarnation: Option<u64>,
    sequence: u64,
    control_plane_term: u64,
    need_full_report: bool,
    last_answer_version: Option<String>,
    last_answer_at: Option<Instant>,
    /// Last `(term, bytes)` accepted by the control plane for each led shard.
    sent: BTreeMap<(ShardKey, u64), (u64, u64)>,
    applied: AppliedAnswer,
}

impl Reporter {
    #[cfg(test)]
    pub(crate) fn applied(&self) -> &AppliedAnswer {
        &self.applied
    }

    #[cfg(test)]
    pub(crate) fn last_answer_version(&self) -> Option<&str> {
        self.last_answer_version.as_deref()
    }

    /// Run one reporting round: send changed (or full) led shard sizes in
    /// batches of at most 1024, assemble any multi-page answer whole, apply
    /// it, and update `guard`'s low-disk peer set and quota estimates.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn round<L: ControlPlaneLink>(
        &mut self,
        link: &L,
        node_id: &str,
        bearer: Option<&str>,
        incarnation: u64,
        storage_id: &str,
        led: &[ShardSample],
        kept_bytes: BTreeMap<String, u64>,
        guard: &StorageGuard,
    ) -> bool {
        self.round_with_local(
            link,
            node_id,
            bearer,
            incarnation,
            storage_id,
            led,
            Vec::new(),
            kept_bytes,
            guard,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn round_with_local<L: ControlPlaneLink>(
        &mut self,
        link: &L,
        node_id: &str,
        bearer: Option<&str>,
        incarnation: u64,
        storage_id: &str,
        led: &[ShardSample],
        local_shards: Vec<felix_broker::LocalShardSample>,
        kept_bytes: BTreeMap<String, u64>,
        guard: &StorageGuard,
        persist_dir: Option<&std::path::Path>,
    ) -> bool {
        if self.incarnation != Some(incarnation) {
            self.incarnation = Some(incarnation);
            self.sent.clear();
            self.need_full_report = true;
            self.last_answer_version = None;
        }

        // Drop shards we no longer lead from `sent`.
        let led_keys: BTreeSet<(ShardKey, u64)> = led.iter().map(ShardSample::key).collect();
        self.sent.retain(|key, _| led_keys.contains(key));

        let to_send: Vec<ShardSample> = if self.need_full_report {
            led.to_vec()
        } else {
            led.iter()
                .filter(|sample| self.sent.get(&sample.key()) != Some(&(sample.term, sample.bytes)))
                .cloned()
                .collect()
        };

        let disk_low = guard.disk_room() != DiskRoom::Enough;
        let chunks: Vec<&[ShardSample]> = if to_send.is_empty() {
            vec![&[]]
        } else {
            to_send.chunks(MAX_BATCH).collect()
        };

        let mut last_pages: Option<Vec<ReportResponse>> = None;
        let mut new_term_seen = false;

        for (idx, chunk) in chunks.iter().enumerate() {
            let full_flag = self.need_full_report && idx == 0;
            let body = ReportRequest {
                incarnation,
                storage_id: storage_id.to_string(),
                sequence: self.next_sequence(),
                control_plane_term: self.control_plane_term,
                full: full_flag,
                disk_low,
                answer_version: self.last_answer_version.clone(),
                answers_after: None,
                shards: chunk.to_vec(),
                kept_bytes: if idx == 0 {
                    kept_bytes.clone()
                } else {
                    BTreeMap::new()
                },
            };
            let Some(first_page) = self.send_one(link, node_id, bearer, &body).await else {
                self.record_age_metric();
                return false;
            };

            // Mark this chunk accepted.
            for sample in *chunk {
                self.sent.insert(sample.key(), (sample.term, sample.bytes));
            }
            if first_page.control_plane_term > self.control_plane_term {
                if self.control_plane_term != 0 {
                    new_term_seen = true;
                }
                self.control_plane_term = first_page.control_plane_term;
            }

            // Assemble all remaining pages of this answer before applying.
            let mut pages = vec![first_page];
            let mut complete = true;
            while let Some(cursor) = pages.last().and_then(|p| p.next_cursor.clone()) {
                let next_req = ReportRequest {
                    incarnation,
                    storage_id: storage_id.to_string(),
                    sequence: self.next_sequence(),
                    control_plane_term: self.control_plane_term,
                    full: false,
                    disk_low,
                    answer_version: self.last_answer_version.clone(),
                    answers_after: Some(cursor),
                    shards: Vec::new(),
                    kept_bytes: BTreeMap::new(),
                };
                match self.send_one(link, node_id, bearer, &next_req).await {
                    Some(page) => pages.push(page),
                    None => {
                        complete = false;
                        break;
                    }
                }
            }
            if complete {
                last_pages = Some(pages);
            } else {
                self.record_age_metric();
                return false;
            }
        }

        self.need_full_report = new_term_seen;
        if let Some(pages) = last_pages
            && let Some(first) = pages.first()
        {
            let full = first.full;
            let version = first.answer_version.clone();
            self.applied.apply(full, pages);
            self.last_answer_version = Some(version);
            let now = Instant::now();
            self.last_answer_at = Some(now);
            guard.set_low_disk_peers(self.applied.low_disk_nodes.iter().cloned(), now);
            let persisted = self
                .applied
                .to_persisted(self.control_plane_term, self.last_answer_version.clone());
            guard.apply_storage_answer(persisted.to_guard_input(), local_shards, now);
            if let Some(dir) = persist_dir {
                let dir = dir.to_path_buf();
                let to_save = persisted;
                if let Err(err) =
                    tokio::task::spawn_blocking(move || persist_answer(&dir, &to_save))
                        .await
                        .unwrap_or_else(|e| Err(std::io::Error::other(e)))
                {
                    tracing::warn!(
                        error = %err,
                        "could not persist storage-usage answer file; previous file remains in force"
                    );
                }
            }
        }
        self.record_age_metric();
        true
    }

    fn next_sequence(&mut self) -> u64 {
        self.sequence = self.sequence.saturating_add(1);
        self.sequence
    }

    async fn send_one<L: ControlPlaneLink>(
        &self,
        link: &L,
        node_id: &str,
        bearer: Option<&str>,
        body: &ReportRequest,
    ) -> Option<ReportResponse> {
        let sent = link
            .report_storage_usage(bearer, node_id, body, REQUEST_TIMEOUT)
            .await;
        match sent {
            Ok(answer) if answer.status == reqwest::StatusCode::OK => match answer.json() {
                Ok(parsed) => Some(parsed),
                Err(err) => {
                    tracing::debug!(error = %err, "could not decode storage usage answer");
                    None
                }
            },
            Ok(answer) => {
                tracing::debug!(
                    status = %answer.status,
                    "the control plane did not accept storage usage report; retrying"
                );
                None
            }
            Err(err) => {
                tracing::debug!(error = %err, "could not send storage usage report; retrying");
                None
            }
        }
    }

    fn record_age_metric(&self) {
        if let Some(at) = self.last_answer_at {
            metrics::gauge!(ANSWER_AGE_SECONDS).set(at.elapsed().as_secs_f64());
        }
    }
}

/// Measure kept-copy bytes per tenant under `root/.kept/` using the open
/// shards to map directory names back to exact tenant ids.
fn measure_kept(
    root: Option<&std::path::Path>,
    known: &[(ShardKey, u64)],
) -> BTreeMap<String, u64> {
    let Some(root) = root else {
        return BTreeMap::new();
    };
    let mut by_dir: BTreeMap<String, String> = BTreeMap::new();
    for (key, incarnation) in known {
        let storage_key = felix_storage::log::ShardKey {
            tenant: key.tenant_id.clone(),
            namespace: key.namespace.clone(),
            stream: key.stream.clone(),
            shard: key.shard,
        };
        let name =
            felix_storage::disk_log::layout::incarnation_dir_name(&storage_key, *incarnation);
        by_dir.insert(name, key.tenant_id.clone());
    }
    felix_storage::kept_bytes_by_tenant(root, |dir_name| {
        if let Some(tenant) = by_dir.get(dir_name) {
            return Some(tenant.clone());
        }
        dir_name
            .split('_')
            .next()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    })
}

fn collect_usage(shards: &RaftShards) -> (Vec<ShardSample>, Vec<felix_broker::LocalShardSample>) {
    let all = shards.all_storage_usage();
    let mut led = Vec::new();
    let mut local = Vec::with_capacity(all.len());
    for (group, leading, term, bytes, voters) in all {
        if leading {
            led.push(ShardSample {
                tenant_id: group.shard.tenant_id.clone(),
                namespace: group.shard.namespace.clone(),
                stream: group.shard.stream.clone(),
                kind: group.shard.kind,
                shard: group.shard.shard,
                incarnation: group.epoch,
                term,
                bytes,
            });
        }
        local.push(felix_broker::LocalShardSample {
            key: felix_broker::ShardQuotaKey::new(
                &group.shard.tenant_id,
                &group.shard.namespace,
                &group.shard.stream,
                group.shard.kind == ShardKind::Cache,
                group.shard.shard,
            ),
            incarnation: Some(group.epoch),
            counted_bytes: bytes,
            leading,
            replicas: voters,
        });
    }
    (led, local)
}

/// Report this broker's led shard storage sizes every [`INTERVAL`] (and at
/// once when leadership starts on a shard of a limited tenant) until `stop`.
pub(crate) async fn run<L: ControlPlaneLink>(
    shards: Arc<RaftShards>,
    link: L,
    node_id: String,
    storage_id: felix_storage::StorageId,
    credential: Option<NodeCredential>,
    registration: RootSequenceSlot,
    stop: CancellationToken,
) {
    let mut reporter = Reporter::default();
    if let Some(root) = shards.durable_root() {
        let dir = root.clone();
        if let Ok(Some(persisted)) =
            tokio::task::spawn_blocking(move || load_persisted_answer(&dir)).await
        {
            let (_, local) = collect_usage(&shards);
            shards.storage_guard().apply_storage_answer(
                persisted.to_guard_input(),
                local,
                Instant::now(),
            );
            reporter.control_plane_term = persisted.control_plane_term;
            reporter.last_answer_version = persisted.answer_version;
        }
    }
    let storage_hex = storage_id.to_hex();
    let wake = shards.storage_guard().leader_report_wake();
    let mut every = tokio::time::interval(INTERVAL);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = every.tick() => {}
            () = wake.notified() => {}
        }
        let Some((incarnation, _)) = registration.registration() else {
            continue;
        };
        let bearer = credential.as_ref().map(|credential| credential.bearer());
        let (led, local_shards) = collect_usage(&shards);
        let known = shards.known_shard_tenants();
        let root = shards.durable_root();
        let root_for_kept = root.clone();
        let kept_bytes =
            tokio::task::spawn_blocking(move || measure_kept(root_for_kept.as_deref(), &known))
                .await
                .unwrap_or_default();
        let guard = shards.storage_guard();
        let round = reporter.round_with_local(
            &link,
            &node_id,
            bearer.as_deref().map(String::as_str),
            incarnation,
            &storage_hex,
            &led,
            local_shards,
            kept_bytes,
            guard,
            root.as_deref(),
        );
        tokio::select! {
            () = stop.cancelled() => return,
            _ = round => {}
        }
    }
}

#[cfg(test)]
mod tests;
