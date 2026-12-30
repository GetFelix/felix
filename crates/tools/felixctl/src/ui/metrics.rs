//! Built-in Prometheus metrics scraper, rate calculator, and ring buffer for
//! `felixctl ui`.
//!
//! Scrapes broker `/metrics` endpoints directly from the local `felixctl`
//! process so Mission Control renders live throughput, delivery, storage,
//! Raft, and slow-consumer charts with zero external Prometheus or Grafana
//! setup. Target URLs come strictly from CLI flags and registered cluster
//! nodes; no arbitrary URL is ever accepted from HTTP requests.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use tokio::sync::broadcast;

use crate::context::Settings;
use crate::controlplane::Api;

/// Maximum time-series points kept in memory (3 minutes at 1 Hz).
pub(super) const MAX_POINTS: usize = 180;

/// Scrape cadence for the background sampler.
const SAMPLE_INTERVAL: Duration = Duration::from_secs(1);

/// Timeout per broker HTTP scrape so an unreachable broker never stalls the loop.
const SCRAPE_TIMEOUT: Duration = Duration::from_millis(1500);

/// Refresh the control-plane node list at this cadence.
const NODE_REFRESH_INTERVAL: Duration = Duration::from_secs(10);

/// Static configuration for discovering broker and control-plane metrics.
#[derive(Debug, Clone)]
pub(super) struct MetricsConfig {
    pub(super) metrics_port: u16,
    pub(super) broker_overrides: BTreeMap<String, String>,
    pub(super) controlplane_url: Option<String>,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            metrics_port: 8080,
            broker_overrides: BTreeMap::new(),
            controlplane_url: None,
        }
    }
}

/// One cluster-wide point on the live time-series chart.
#[derive(Debug, Clone, Serialize)]
pub(super) struct ClusterPoint {
    pub(super) timestamp_ms: u64,
    pub(super) brokers_up: usize,
    pub(super) brokers_total: usize,
    pub(super) publish_msg_s: f64,
    pub(super) publish_req_s: f64,
    pub(super) publish_err_s: f64,
    pub(super) publish_bytes_s: f64,
    pub(super) deliver_msg_s: f64,
    pub(super) deliver_bytes_s: f64,
    pub(super) sub_dropped_s: f64,
    pub(super) storage_append_records_s: f64,
    pub(super) storage_append_bytes_s: f64,
    pub(super) storage_sync_s: f64,
    pub(super) storage_sync_avg_ms: Option<f64>,
    pub(super) storage_sync_p99_ms: Option<f64>,
    pub(super) publish_p99_ms: Option<f64>,
    pub(super) inflight_requests: u64,
    pub(super) sub_active_connections: u64,
    pub(super) sub_subscribers: u64,
    pub(super) sub_queue_len: u64,
    pub(super) sub_queue_bytes: u64,
    pub(super) replay_ring_bytes: u64,
    pub(super) raft_tail_cache_bytes: u64,
    pub(super) forwards_s: f64,
    pub(super) kafka_records_s: f64,
    pub(super) mqtt_msgs_s: f64,
}

/// Per-broker scrape status, rates, and current gauges.
#[derive(Debug, Clone, Serialize)]
pub(super) struct BrokerMetrics {
    pub(super) node_id: String,
    pub(super) url: String,
    pub(super) ok: bool,
    pub(super) scrape_ms: u64,
    pub(super) error: Option<String>,
    pub(super) series_count: usize,
    pub(super) ready: Option<bool>,
    pub(super) lease_held: Option<bool>,
    pub(super) publish_msg_s: f64,
    pub(super) publish_bytes_s: f64,
    pub(super) publish_err_s: f64,
    pub(super) deliver_msg_s: f64,
    pub(super) sub_dropped_s: f64,
    pub(super) sub_dropped_total: u64,
    pub(super) storage_append_records_s: f64,
    pub(super) storage_sync_s: f64,
    pub(super) storage_sync_p99_ms: Option<f64>,
    pub(super) storage_sync_failures_total: u64,
    pub(super) inflight_requests: u64,
    pub(super) sub_subscribers: u64,
    pub(super) sub_queue_len: u64,
    pub(super) replay_ring_bytes: u64,
    pub(super) raft_shards_led: u64,
    pub(super) raft_shards_off_placement: u64,
    pub(super) raft_shards_open_failed: u64,
    pub(super) raft_membership_stuck: u64,
    pub(super) disk_free_bytes: Option<u64>,
    pub(super) disk_low: bool,
    pub(super) peer_connections: u64,
    pub(super) heartbeat_age_s: Option<f64>,
    pub(super) quic_refused_total: u64,
    pub(super) cache_watch_lagged_total: u64,
}

/// Aggregated per-tenant throughput across all scraped brokers.
#[derive(Debug, Clone, Serialize)]
pub(super) struct TenantMetrics {
    pub(super) tenant: String,
    pub(super) publish_msg_s: f64,
    pub(super) publish_bytes_s: f64,
    pub(super) deliver_msg_s: f64,
    pub(super) deliver_bytes_s: f64,
    pub(super) published_total: u64,
    pub(super) delivered_total: u64,
    pub(super) throttled_total: u64,
}

/// Optional control-plane metrics snapshot when `--controlplane-metrics` is set.
#[derive(Debug, Clone, Serialize)]
pub(super) struct ControlPlaneMetrics {
    pub(super) url: String,
    pub(super) ok: bool,
    pub(super) scrape_ms: u64,
    pub(super) error: Option<String>,
    pub(super) placement_lease_held: Option<bool>,
    pub(super) shards_unplaceable: u64,
    pub(super) shards_under_replicated: u64,
    pub(super) shards_without_majority: u64,
    pub(super) meta_raft_is_leader: Option<bool>,
    pub(super) meta_raft_term: Option<u64>,
    pub(super) meta_raft_last_log_index: Option<u64>,
    pub(super) auth_rejected_total: u64,
}

/// Full snapshot returned by `GET /api/metrics/snapshot`.
#[derive(Debug, Clone, Serialize)]
pub(super) struct MetricsSnapshot {
    pub(super) sampled_at_ms: u64,
    pub(super) sample_interval_ms: u64,
    pub(super) metrics_port: u16,
    pub(super) latest: Option<ClusterPoint>,
    pub(super) points: Vec<ClusterPoint>,
    pub(super) brokers: Vec<BrokerMetrics>,
    pub(super) tenants: Vec<TenantMetrics>,
    pub(super) controlplane: Option<ControlPlaneMetrics>,
}

/// Compact tick payload broadcast on `GET /api/metrics/stream`.
#[derive(Debug, Clone, Serialize)]
pub(super) struct MetricsTick {
    pub(super) sampled_at_ms: u64,
    pub(super) point: ClusterPoint,
    pub(super) brokers: Vec<BrokerMetrics>,
    pub(super) tenants: Vec<TenantMetrics>,
    pub(super) controlplane: Option<ControlPlaneMetrics>,
}

/// Live metrics collector owned by `AppState`.
pub(super) struct MetricsCollector {
    config: MetricsConfig,
    http: reqwest::Client,
    inner: Mutex<History>,
    tx: broadcast::Sender<MetricsTick>,
}

#[derive(Default)]
struct History {
    prev_brokers: HashMap<String, (Instant, BrokerRaw)>,
    prev_tenants: HashMap<String, (Instant, TenantRaw)>,
    points: VecDeque<ClusterPoint>,
    brokers: Vec<BrokerMetrics>,
    tenants: Vec<TenantMetrics>,
    controlplane: Option<ControlPlaneMetrics>,
    sampled_at_ms: u64,
}

#[derive(Debug, Clone, Default)]
pub(super) struct TenantRaw {
    pub(super) published_messages: u64,
    pub(super) published_bytes: u64,
    pub(super) delivered_messages: u64,
    pub(super) delivered_bytes: u64,
    pub(super) throttled: u64,
}

/// Parsed raw counters, gauges, and summary quantiles from one broker scrape.
#[derive(Debug, Clone, Default)]
pub(super) struct BrokerRaw {
    pub(super) series_count: usize,
    pub(super) publish_requests_ok: u64,
    pub(super) publish_requests_err: u64,
    pub(super) publish_bytes: u64,
    pub(super) sub_enqueued: u64,
    pub(super) sub_dequeued: u64,
    pub(super) sub_queue_dropped: u64,
    pub(super) subscribe_dropped: u64,
    pub(super) storage_append_records: u64,
    pub(super) storage_append_bytes: u64,
    pub(super) storage_syncs: u64,
    pub(super) storage_sync_failures: u64,
    pub(super) storage_sync_sum_s: f64,
    pub(super) storage_sync_count: u64,
    pub(super) storage_sync_p99_s: Option<f64>,
    pub(super) publish_p99_ms: Option<f64>,
    pub(super) forwards_total: u64,
    pub(super) quic_refused: u64,
    pub(super) cache_watch_lagged: u64,
    pub(super) kafka_produce_records: u64,
    pub(super) kafka_fetch_records: u64,
    pub(super) mqtt_published: u64,
    pub(super) mqtt_delivered: u64,
    pub(super) ready: Option<bool>,
    pub(super) lease_held: Option<bool>,
    pub(super) inflight_requests: u64,
    pub(super) sub_active_connections: u64,
    pub(super) sub_subscribers: u64,
    pub(super) sub_queue_len: u64,
    pub(super) sub_queue_bytes: u64,
    pub(super) replay_ring_bytes: u64,
    pub(super) raft_shards_led: u64,
    pub(super) raft_shards_off_placement: u64,
    pub(super) raft_shards_open_failed: u64,
    pub(super) raft_membership_stuck: u64,
    pub(super) raft_tail_cache_bytes: u64,
    pub(super) disk_free_bytes: Option<u64>,
    pub(super) disk_low: bool,
    pub(super) peer_connections: u64,
    pub(super) heartbeat_age_s: Option<f64>,
    pub(super) tenants: BTreeMap<String, TenantRaw>,
    sync_buckets: Vec<(f64, f64)>,
    publish_buckets: Vec<(f64, f64)>,
}

impl BrokerRaw {
    fn total_published_messages(&self) -> u64 {
        let tenant_sum: u64 = self.tenants.values().map(|t| t.published_messages).sum();
        if tenant_sum > 0 {
            tenant_sum
        } else {
            self.publish_requests_ok
        }
    }

    fn total_published_bytes(&self) -> u64 {
        if self.publish_bytes > 0 {
            self.publish_bytes
        } else {
            self.tenants.values().map(|t| t.published_bytes).sum()
        }
    }

    fn total_delivered_messages(&self) -> u64 {
        let tenant_sum: u64 = self.tenants.values().map(|t| t.delivered_messages).sum();
        if tenant_sum > 0 {
            tenant_sum
        } else {
            self.sub_dequeued.max(self.sub_enqueued)
        }
    }

    fn total_delivered_bytes(&self) -> u64 {
        self.tenants.values().map(|t| t.delivered_bytes).sum()
    }

    fn total_sub_dropped(&self) -> u64 {
        self.sub_queue_dropped.max(self.subscribe_dropped)
    }

    fn effective_sync_p99_ms(&self) -> Option<f64> {
        if let Some(s) = self.storage_sync_p99_s {
            return Some(s * 1000.0);
        }
        histogram_quantile(&self.sync_buckets, 0.99).map(|s| s * 1000.0)
    }

    fn effective_publish_p99_ms(&self) -> Option<f64> {
        if let Some(ms) = self.publish_p99_ms {
            return Some(ms);
        }
        histogram_quantile(&self.publish_buckets, 0.99)
    }
}

impl MetricsCollector {
    pub(super) fn new(config: MetricsConfig) -> Self {
        let http = reqwest::Client::builder()
            .timeout(SCRAPE_TIMEOUT)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        let (tx, _) = broadcast::channel(32);
        Self {
            config,
            http,
            inner: Mutex::new(History::default()),
            tx,
        }
    }

    pub(super) fn subscribe(&self) -> broadcast::Receiver<MetricsTick> {
        self.tx.subscribe()
    }

    pub(super) fn snapshot(&self) -> MetricsSnapshot {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        MetricsSnapshot {
            sampled_at_ms: guard.sampled_at_ms,
            sample_interval_ms: SAMPLE_INTERVAL.as_millis() as u64,
            metrics_port: self.config.metrics_port,
            latest: guard.points.back().cloned(),
            points: guard.points.iter().cloned().collect(),
            brokers: guard.brokers.clone(),
            tenants: guard.tenants.clone(),
            controlplane: guard.controlplane.clone(),
        }
    }

    pub(super) fn has_samples(&self) -> bool {
        self.inner
            .lock()
            .map(|g| !g.points.is_empty())
            .unwrap_or(false)
    }

    /// Spawn the background 1 Hz sampler loop. Runs until `shutdown` resolves.
    pub(super) fn spawn_sampler(
        self: &Arc<Self>,
        settings: Settings,
        controlplane: Option<Api>,
    ) -> tokio::task::JoinHandle<()> {
        let collector = Arc::clone(self);
        tokio::spawn(async move {
            let mut cached_nodes: Vec<(String, String)> = Vec::new();
            let mut last_node_refresh = Instant::now() - NODE_REFRESH_INTERVAL;
            let mut ticker = tokio::time::interval(SAMPLE_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                ticker.tick().await;
                if last_node_refresh.elapsed() >= NODE_REFRESH_INTERVAL {
                    cached_nodes =
                        resolve_targets(&collector.config, &settings, controlplane.as_ref()).await;
                    last_node_refresh = Instant::now();
                }
                collector.scrape_targets(&cached_nodes).await;
            }
        })
    }

    /// Perform an immediate scrape so a cold snapshot request returns live data right away.
    pub(super) async fn scrape_once(&self, settings: &Settings, controlplane: Option<&Api>) {
        let targets = resolve_targets(&self.config, settings, controlplane).await;
        self.scrape_targets(&targets).await;
    }

    async fn scrape_targets(&self, targets: &[(String, String)]) {
        let mut broker_futs = Vec::with_capacity(targets.len());
        for (node_id, base_url) in targets {
            let http = self.http.clone();
            let node_id = node_id.clone();
            let url = format!("{}/metrics", base_url.trim_end_matches('/'));
            broker_futs.push(tokio::spawn(async move {
                let start = Instant::now();
                let fetched = fetch_text(&http, &url).await;
                let elapsed = start.elapsed().as_millis() as u64;
                (node_id, url, elapsed, fetched)
            }));
        }

        let cp_fut = self.config.controlplane_url.as_ref().map(|base| {
            let http = self.http.clone();
            let url = format!("{}/metrics", base.trim_end_matches('/'));
            tokio::spawn(async move {
                let start = Instant::now();
                let fetched = fetch_text(&http, &url).await;
                let elapsed = start.elapsed().as_millis() as u64;
                (url, elapsed, fetched)
            })
        });

        let mut scraped = Vec::with_capacity(broker_futs.len());
        for handle in broker_futs {
            if let Ok(item) = handle.await {
                scraped.push(item);
            }
        }
        let cp_scraped = match cp_fut {
            Some(handle) => handle.await.ok(),
            None => None,
        };

        let now = Instant::now();
        let now_ms = now_unix_ms();

        let cp_metrics = cp_scraped.map(|(url, scrape_ms, res)| match res {
            Ok(body) => parse_controlplane_metrics(&url, scrape_ms, &body),
            Err(err) => ControlPlaneMetrics {
                url,
                ok: false,
                scrape_ms,
                error: Some(err),
                placement_lease_held: None,
                shards_unplaceable: 0,
                shards_under_replicated: 0,
                shards_without_majority: 0,
                meta_raft_is_leader: None,
                meta_raft_term: None,
                meta_raft_last_log_index: None,
                auth_rejected_total: 0,
            },
        });

        let tick = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let mut brokers = Vec::with_capacity(scraped.len());
            let mut aggregated_tenants: BTreeMap<String, TenantRaw> = BTreeMap::new();

            let mut brokers_up = 0usize;
            let mut publish_msg_s = 0.0;
            let mut publish_req_s = 0.0;
            let mut publish_err_s = 0.0;
            let mut publish_bytes_s = 0.0;
            let mut deliver_msg_s = 0.0;
            let mut deliver_bytes_s = 0.0;
            let mut sub_dropped_s = 0.0;
            let mut storage_append_records_s = 0.0;
            let mut storage_append_bytes_s = 0.0;
            let mut storage_sync_s = 0.0;
            let mut sync_delta_sum_s = 0.0;
            let mut sync_delta_count = 0u64;
            let mut max_sync_p99_ms: Option<f64> = None;
            let mut max_pub_p99_ms: Option<f64> = None;
            let mut inflight_requests = 0u64;
            let mut sub_active_connections = 0u64;
            let mut sub_subscribers = 0u64;
            let mut sub_queue_len = 0u64;
            let mut sub_queue_bytes = 0u64;
            let mut replay_ring_bytes = 0u64;
            let mut raft_tail_cache_bytes = 0u64;
            let mut forwards_s = 0.0;
            let mut kafka_records_s = 0.0;
            let mut mqtt_msgs_s = 0.0;

            for (node_id, url, scrape_ms, res) in scraped {
                match res {
                    Ok(body) => {
                        brokers_up += 1;
                        let raw = parse_broker_metrics(&body);
                        let (
                            b_pub_msg_s,
                            b_pub_req_s,
                            b_pub_err_s,
                            b_pub_bytes_s,
                            b_del_msg_s,
                            b_del_bytes_s,
                            b_drop_s,
                            b_app_rec_s,
                            b_app_bytes_s,
                            b_sync_s,
                            b_sync_sum_d,
                            b_sync_cnt_d,
                            b_fwd_s,
                            b_kafka_s,
                            b_mqtt_s,
                        ) = if let Some((prev_at, prev)) = guard.prev_brokers.get(&node_id) {
                            let dt = now.duration_since(*prev_at).as_secs_f64().max(0.05);
                            let sync_cnt_d = raw
                                .storage_sync_count
                                .saturating_sub(prev.storage_sync_count);
                            let sync_sum_d = if raw.storage_sync_sum_s >= prev.storage_sync_sum_s {
                                raw.storage_sync_sum_s - prev.storage_sync_sum_s
                            } else {
                                0.0
                            };
                            (
                                rate_u64(
                                    raw.total_published_messages(),
                                    prev.total_published_messages(),
                                    dt,
                                ),
                                rate_u64(raw.publish_requests_ok, prev.publish_requests_ok, dt),
                                rate_u64(raw.publish_requests_err, prev.publish_requests_err, dt),
                                rate_u64(
                                    raw.total_published_bytes(),
                                    prev.total_published_bytes(),
                                    dt,
                                ),
                                rate_u64(
                                    raw.total_delivered_messages(),
                                    prev.total_delivered_messages(),
                                    dt,
                                ),
                                rate_u64(
                                    raw.total_delivered_bytes(),
                                    prev.total_delivered_bytes(),
                                    dt,
                                ),
                                rate_u64(raw.total_sub_dropped(), prev.total_sub_dropped(), dt),
                                rate_u64(
                                    raw.storage_append_records,
                                    prev.storage_append_records,
                                    dt,
                                ),
                                rate_u64(raw.storage_append_bytes, prev.storage_append_bytes, dt),
                                rate_u64(raw.storage_syncs, prev.storage_syncs, dt),
                                sync_sum_d,
                                sync_cnt_d,
                                rate_u64(raw.forwards_total, prev.forwards_total, dt),
                                rate_u64(
                                    raw.kafka_produce_records + raw.kafka_fetch_records,
                                    prev.kafka_produce_records + prev.kafka_fetch_records,
                                    dt,
                                ),
                                rate_u64(
                                    raw.mqtt_published + raw.mqtt_delivered,
                                    prev.mqtt_published + prev.mqtt_delivered,
                                    dt,
                                ),
                            )
                        } else {
                            (
                                0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0, 0.0, 0.0,
                                0.0,
                            )
                        };

                        publish_msg_s += b_pub_msg_s;
                        publish_req_s += b_pub_req_s;
                        publish_err_s += b_pub_err_s;
                        publish_bytes_s += b_pub_bytes_s;
                        deliver_msg_s += b_del_msg_s;
                        deliver_bytes_s += b_del_bytes_s;
                        sub_dropped_s += b_drop_s;
                        storage_append_records_s += b_app_rec_s;
                        storage_append_bytes_s += b_app_bytes_s;
                        storage_sync_s += b_sync_s;
                        sync_delta_sum_s += b_sync_sum_d;
                        sync_delta_count += b_sync_cnt_d;
                        forwards_s += b_fwd_s;
                        kafka_records_s += b_kafka_s;
                        mqtt_msgs_s += b_mqtt_s;

                        let b_sync_p99 = raw.effective_sync_p99_ms();
                        if let Some(v) = b_sync_p99 {
                            max_sync_p99_ms = Some(max_sync_p99_ms.map_or(v, |cur| cur.max(v)));
                        }
                        if let Some(v) = raw.effective_publish_p99_ms() {
                            max_pub_p99_ms = Some(max_pub_p99_ms.map_or(v, |cur| cur.max(v)));
                        }

                        inflight_requests += raw.inflight_requests;
                        sub_active_connections += raw.sub_active_connections;
                        sub_subscribers += raw.sub_subscribers;
                        sub_queue_len += raw.sub_queue_len;
                        sub_queue_bytes += raw.sub_queue_bytes;
                        replay_ring_bytes += raw.replay_ring_bytes;
                        raft_tail_cache_bytes += raw.raft_tail_cache_bytes;

                        for (tenant, t_raw) in &raw.tenants {
                            let entry = aggregated_tenants.entry(tenant.clone()).or_default();
                            entry.published_messages += t_raw.published_messages;
                            entry.published_bytes += t_raw.published_bytes;
                            entry.delivered_messages += t_raw.delivered_messages;
                            entry.delivered_bytes += t_raw.delivered_bytes;
                            entry.throttled += t_raw.throttled;
                        }

                        brokers.push(BrokerMetrics {
                            node_id: node_id.clone(),
                            url,
                            ok: true,
                            scrape_ms,
                            error: None,
                            series_count: raw.series_count,
                            ready: raw.ready,
                            lease_held: raw.lease_held,
                            publish_msg_s: round2(b_pub_msg_s),
                            publish_bytes_s: round2(b_pub_bytes_s),
                            publish_err_s: round2(b_pub_err_s),
                            deliver_msg_s: round2(b_del_msg_s),
                            sub_dropped_s: round2(b_drop_s),
                            sub_dropped_total: raw.total_sub_dropped(),
                            storage_append_records_s: round2(b_app_rec_s),
                            storage_sync_s: round2(b_sync_s),
                            storage_sync_p99_ms: b_sync_p99.map(round3),
                            storage_sync_failures_total: raw.storage_sync_failures,
                            inflight_requests: raw.inflight_requests,
                            sub_subscribers: raw.sub_subscribers,
                            sub_queue_len: raw.sub_queue_len,
                            replay_ring_bytes: raw.replay_ring_bytes,
                            raft_shards_led: raw.raft_shards_led,
                            raft_shards_off_placement: raw.raft_shards_off_placement,
                            raft_shards_open_failed: raw.raft_shards_open_failed,
                            raft_membership_stuck: raw.raft_membership_stuck,
                            disk_free_bytes: raw.disk_free_bytes,
                            disk_low: raw.disk_low,
                            peer_connections: raw.peer_connections,
                            heartbeat_age_s: raw.heartbeat_age_s.map(round2),
                            quic_refused_total: raw.quic_refused,
                            cache_watch_lagged_total: raw.cache_watch_lagged,
                        });

                        guard.prev_brokers.insert(node_id, (now, raw));
                    }
                    Err(err) => {
                        brokers.push(BrokerMetrics {
                            node_id,
                            url,
                            ok: false,
                            scrape_ms,
                            error: Some(err),
                            series_count: 0,
                            ready: None,
                            lease_held: None,
                            publish_msg_s: 0.0,
                            publish_bytes_s: 0.0,
                            publish_err_s: 0.0,
                            deliver_msg_s: 0.0,
                            sub_dropped_s: 0.0,
                            sub_dropped_total: 0,
                            storage_append_records_s: 0.0,
                            storage_sync_s: 0.0,
                            storage_sync_p99_ms: None,
                            storage_sync_failures_total: 0,
                            inflight_requests: 0,
                            sub_subscribers: 0,
                            sub_queue_len: 0,
                            replay_ring_bytes: 0,
                            raft_shards_led: 0,
                            raft_shards_off_placement: 0,
                            raft_shards_open_failed: 0,
                            raft_membership_stuck: 0,
                            disk_free_bytes: None,
                            disk_low: false,
                            peer_connections: 0,
                            heartbeat_age_s: None,
                            quic_refused_total: 0,
                            cache_watch_lagged_total: 0,
                        });
                    }
                }
            }

            let mut tenants = Vec::with_capacity(aggregated_tenants.len());
            for (tenant, t_raw) in aggregated_tenants {
                let (pub_m_s, pub_b_s, del_m_s, del_b_s) =
                    if let Some((prev_at, prev)) = guard.prev_tenants.get(&tenant) {
                        let dt = now.duration_since(*prev_at).as_secs_f64().max(0.05);
                        (
                            rate_u64(t_raw.published_messages, prev.published_messages, dt),
                            rate_u64(t_raw.published_bytes, prev.published_bytes, dt),
                            rate_u64(t_raw.delivered_messages, prev.delivered_messages, dt),
                            rate_u64(t_raw.delivered_bytes, prev.delivered_bytes, dt),
                        )
                    } else {
                        (0.0, 0.0, 0.0, 0.0)
                    };
                tenants.push(TenantMetrics {
                    tenant: tenant.clone(),
                    publish_msg_s: round2(pub_m_s),
                    publish_bytes_s: round2(pub_b_s),
                    deliver_msg_s: round2(del_m_s),
                    deliver_bytes_s: round2(del_b_s),
                    published_total: t_raw.published_messages,
                    delivered_total: t_raw.delivered_messages,
                    throttled_total: t_raw.throttled,
                });
                guard.prev_tenants.insert(tenant, (now, t_raw));
            }
            tenants.sort_by(|a, b| {
                b.publish_msg_s
                    .partial_cmp(&a.publish_msg_s)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| a.tenant.cmp(&b.tenant))
            });

            let storage_sync_avg_ms = if sync_delta_count > 0 {
                Some(round3(
                    (sync_delta_sum_s / sync_delta_count as f64) * 1000.0,
                ))
            } else {
                None
            };

            let point = ClusterPoint {
                timestamp_ms: now_ms,
                brokers_up,
                brokers_total: brokers.len(),
                publish_msg_s: round2(publish_msg_s),
                publish_req_s: round2(publish_req_s),
                publish_err_s: round2(publish_err_s),
                publish_bytes_s: round2(publish_bytes_s),
                deliver_msg_s: round2(deliver_msg_s),
                deliver_bytes_s: round2(deliver_bytes_s),
                sub_dropped_s: round2(sub_dropped_s),
                storage_append_records_s: round2(storage_append_records_s),
                storage_append_bytes_s: round2(storage_append_bytes_s),
                storage_sync_s: round2(storage_sync_s),
                storage_sync_avg_ms,
                storage_sync_p99_ms: max_sync_p99_ms.map(round3),
                publish_p99_ms: max_pub_p99_ms.map(round3),
                inflight_requests,
                sub_active_connections,
                sub_subscribers,
                sub_queue_len,
                sub_queue_bytes,
                replay_ring_bytes,
                raft_tail_cache_bytes,
                forwards_s: round2(forwards_s),
                kafka_records_s: round2(kafka_records_s),
                mqtt_msgs_s: round2(mqtt_msgs_s),
            };

            guard.sampled_at_ms = now_ms;
            guard.points.push_back(point.clone());
            while guard.points.len() > MAX_POINTS {
                guard.points.pop_front();
            }
            guard.brokers = brokers.clone();
            guard.tenants = tenants.clone();
            guard.controlplane = cp_metrics.clone();

            MetricsTick {
                sampled_at_ms: now_ms,
                point,
                brokers,
                tenants,
                controlplane: cp_metrics,
            }
        };

        let _ = self.tx.send(tick);
    }
}

/// Resolve the list of `(node_id, base_url)` targets from overrides, the
/// control plane's `/v1/nodes`, or the context's configured broker seeds.
async fn resolve_targets(
    config: &MetricsConfig,
    settings: &Settings,
    controlplane: Option<&Api>,
) -> Vec<(String, String)> {
    let mut targets: BTreeMap<String, String> = BTreeMap::new();

    if let Some(cp) = controlplane
        && let Ok(items) = cp.list("/v1/nodes", &[]).await
    {
        for item in items {
            let Some(node_id) = item["node"]["node_id"].as_str() else {
                continue;
            };
            if let Some(override_url) = config.broker_overrides.get(node_id) {
                targets.insert(node_id.to_string(), override_url.clone());
                continue;
            }
            let addr = item["node"]["spec"]["client_addr"]
                .as_str()
                .or_else(|| item["node"]["spec"]["advertise_addr"].as_str());
            if let Some(addr) = addr {
                let host = host_of(addr);
                targets.insert(
                    node_id.to_string(),
                    format!("http://{host}:{}", config.metrics_port),
                );
            }
        }
    }

    // Explicit `--broker-metrics node=url` entries always apply, even without a control plane.
    for (node_id, url) in &config.broker_overrides {
        targets.insert(node_id.clone(), url.clone());
    }

    // Fallback when neither control plane nor overrides yielded any target: use context brokers.
    if targets.is_empty() {
        let mut seen_urls = std::collections::HashSet::new();
        for (idx, addr) in settings.brokers.iter().enumerate() {
            let host = host_of(addr);
            let url = format!("http://{host}:{}", config.metrics_port);
            if seen_urls.insert(url.clone()) {
                targets.insert(format!("broker-{}", idx + 1), url);
            }
        }
    }

    targets.into_iter().collect()
}

fn host_of(addr: &str) -> &str {
    if let Some(rest) = addr.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            return &addr[..=end + 1];
        }
        return addr;
    }
    addr.rsplit_once(':').map_or(addr, |(host, _)| host)
}

async fn fetch_text(http: &reqwest::Client, url: &str) -> Result<String, String> {
    let res = http.get(url).send().await.map_err(|err| err.to_string())?;
    let status = res.status();
    if !status.is_success() {
        return Err(format!("HTTP {}", status.as_u16()));
    }
    res.text().await.map_err(|err| err.to_string())
}

/// Parse a broker's Prometheus exposition text into structured counters and gauges.
pub(super) fn parse_broker_metrics(text: &str) -> BrokerRaw {
    let mut raw = BrokerRaw::default();
    for line in text.lines() {
        let Some((name, labels, value)) = parse_prometheus_line(line) else {
            continue;
        };
        raw.series_count += 1;
        let as_u64 = value.max(0.0).round() as u64;

        match name {
            "felix_publish_requests_total" => {
                let result = label_value(&labels, "result").unwrap_or("");
                if matches!(result, "ok" | "accepted") {
                    raw.publish_requests_ok = raw.publish_requests_ok.saturating_add(as_u64);
                } else {
                    raw.publish_requests_err = raw.publish_requests_err.saturating_add(as_u64);
                }
            }
            "felix_publish_bytes_total" => {
                raw.publish_bytes = raw.publish_bytes.saturating_add(as_u64);
            }
            "felix_publish_latency_ms" => {
                if label_value(&labels, "quantile") == Some("0.99") {
                    raw.publish_p99_ms =
                        Some(raw.publish_p99_ms.map_or(value, |cur| cur.max(value)));
                }
            }
            "felix_sub_queue_enqueued_total" => {
                raw.sub_enqueued = raw.sub_enqueued.saturating_add(as_u64);
            }
            "felix_sub_queue_dequeued_total" => {
                raw.sub_dequeued = raw.sub_dequeued.saturating_add(as_u64);
            }
            "felix_sub_queue_dropped_total" => {
                raw.sub_queue_dropped = raw.sub_queue_dropped.saturating_add(as_u64);
            }
            "felix_subscribe_dropped_total" => {
                raw.subscribe_dropped = raw.subscribe_dropped.saturating_add(as_u64);
            }
            "felix_sub_active_connections" => {
                raw.sub_active_connections = raw.sub_active_connections.saturating_add(as_u64);
            }
            "felix_sub_connection_subscribers" => {
                raw.sub_subscribers = raw.sub_subscribers.saturating_add(as_u64);
            }
            "felix_sub_queue_len" => {
                raw.sub_queue_len = raw.sub_queue_len.saturating_add(as_u64);
            }
            "felix_sub_queue_bytes" => {
                raw.sub_queue_bytes = raw.sub_queue_bytes.saturating_add(as_u64);
            }
            "felix_replay_ring_bytes" => {
                raw.replay_ring_bytes = raw.replay_ring_bytes.saturating_add(as_u64);
            }
            "felix_storage_append_records_total" => {
                raw.storage_append_records = raw.storage_append_records.saturating_add(as_u64);
            }
            "felix_storage_append_bytes_total" => {
                raw.storage_append_bytes = raw.storage_append_bytes.saturating_add(as_u64);
            }
            "felix_storage_sync_total" => {
                raw.storage_syncs = raw.storage_syncs.saturating_add(as_u64);
            }
            "felix_storage_sync_failures_total" => {
                raw.storage_sync_failures = raw.storage_sync_failures.saturating_add(as_u64);
            }
            "felix_storage_sync_duration_seconds" => {
                if label_value(&labels, "quantile") == Some("0.99") {
                    raw.storage_sync_p99_s =
                        Some(raw.storage_sync_p99_s.map_or(value, |cur| cur.max(value)));
                }
            }
            "felix_storage_disk_free_bytes" => {
                raw.disk_free_bytes = Some(raw.disk_free_bytes.unwrap_or(0).saturating_add(as_u64));
            }
            "felix_storage_disk_low" => {
                if value > 0.0 {
                    raw.disk_low = true;
                }
            }
            "felix_ready_state" => {
                raw.ready = Some(value >= 0.5);
            }
            "felix_broker_lease_held" => {
                raw.lease_held = Some(value >= 0.5);
            }
            "felix_inflight_requests" => {
                raw.inflight_requests = raw.inflight_requests.saturating_add(as_u64);
            }
            "felix_broker_forwards_total" => {
                raw.forwards_total = raw.forwards_total.saturating_add(as_u64);
            }
            "felix_broker_peer_connections" => {
                raw.peer_connections = raw.peer_connections.saturating_add(as_u64);
            }
            "felix_broker_heartbeat_age_seconds" => {
                raw.heartbeat_age_s = Some(value.max(0.0));
            }
            "felix_broker_raft_shards_led" => {
                raw.raft_shards_led = raw.raft_shards_led.saturating_add(as_u64);
            }
            "felix_broker_raft_shards_off_placement" => {
                raw.raft_shards_off_placement =
                    raw.raft_shards_off_placement.saturating_add(as_u64);
            }
            "felix_broker_raft_shards_open_failed" => {
                raw.raft_shards_open_failed = raw.raft_shards_open_failed.saturating_add(as_u64);
            }
            "felix_broker_raft_membership_stuck" => {
                raw.raft_membership_stuck = raw.raft_membership_stuck.saturating_add(as_u64);
            }
            "felix_broker_raft_tail_cache_bytes" => {
                raw.raft_tail_cache_bytes = raw.raft_tail_cache_bytes.saturating_add(as_u64);
            }
            "felix_quic_connections_refused_total" | "felix_quic_handshake_failures_total" => {
                raw.quic_refused = raw.quic_refused.saturating_add(as_u64);
            }
            "felix_cache_watch_lagged_total" => {
                raw.cache_watch_lagged = raw.cache_watch_lagged.saturating_add(as_u64);
            }
            "felix_kafka_produce_records_total" => {
                raw.kafka_produce_records = raw.kafka_produce_records.saturating_add(as_u64);
            }
            "felix_kafka_fetch_records_total" => {
                raw.kafka_fetch_records = raw.kafka_fetch_records.saturating_add(as_u64);
            }
            "felix_mqtt_published_total" => {
                raw.mqtt_published = raw.mqtt_published.saturating_add(as_u64);
            }
            "felix_mqtt_delivered_total" => {
                raw.mqtt_delivered = raw.mqtt_delivered.saturating_add(as_u64);
            }
            "felix_tenant_published_messages_total" => {
                if let Some(t) = label_value(&labels, "tenant") {
                    let entry = raw.tenants.entry(t.to_string()).or_default();
                    entry.published_messages = entry.published_messages.saturating_add(as_u64);
                }
            }
            "felix_tenant_published_bytes_total" => {
                if let Some(t) = label_value(&labels, "tenant") {
                    let entry = raw.tenants.entry(t.to_string()).or_default();
                    entry.published_bytes = entry.published_bytes.saturating_add(as_u64);
                }
            }
            "felix_tenant_delivered_messages_total" => {
                if let Some(t) = label_value(&labels, "tenant") {
                    let entry = raw.tenants.entry(t.to_string()).or_default();
                    entry.delivered_messages = entry.delivered_messages.saturating_add(as_u64);
                }
            }
            "felix_tenant_delivered_bytes_total" => {
                if let Some(t) = label_value(&labels, "tenant") {
                    let entry = raw.tenants.entry(t.to_string()).or_default();
                    entry.delivered_bytes = entry.delivered_bytes.saturating_add(as_u64);
                }
            }
            "felix_tenant_publish_throttled_total" => {
                if let Some(t) = label_value(&labels, "tenant") {
                    let entry = raw.tenants.entry(t.to_string()).or_default();
                    entry.throttled = entry.throttled.saturating_add(as_u64);
                }
            }
            // Prometheus appends `_bucket`, `_sum`, and `_count` to registered
            // histogram/summary names; match those by stripping the suffix so
            // every literal in this file stays a registered metric name.
            _ => match split_prom_suffix(name) {
                Some(("felix_publish_latency_ms", "bucket")) => {
                    if let Some(le) = parse_le(&labels) {
                        raw.publish_buckets.push((le, value));
                    }
                }
                Some(("felix_storage_sync_duration_seconds", "sum")) => {
                    raw.storage_sync_sum_s += value.max(0.0);
                }
                Some(("felix_storage_sync_duration_seconds", "count")) => {
                    raw.storage_sync_count = raw.storage_sync_count.saturating_add(as_u64);
                }
                Some(("felix_storage_sync_duration_seconds", "bucket")) => {
                    if let Some(le) = parse_le(&labels) {
                        raw.sync_buckets.push((le, value));
                    }
                }
                _ => {}
            },
        }
    }
    raw
}

fn split_prom_suffix(name: &str) -> Option<(&str, &'static str)> {
    if let Some(base) = name.strip_suffix("_bucket") {
        Some((base, "bucket"))
    } else if let Some(base) = name.strip_suffix("_sum") {
        Some((base, "sum"))
    } else if let Some(base) = name.strip_suffix("_count") {
        Some((base, "count"))
    } else {
        None
    }
}

pub(super) fn parse_controlplane_metrics(
    url: &str,
    scrape_ms: u64,
    text: &str,
) -> ControlPlaneMetrics {
    let mut cp = ControlPlaneMetrics {
        url: url.to_string(),
        ok: true,
        scrape_ms,
        error: None,
        placement_lease_held: None,
        shards_unplaceable: 0,
        shards_under_replicated: 0,
        shards_without_majority: 0,
        meta_raft_is_leader: None,
        meta_raft_term: None,
        meta_raft_last_log_index: None,
        auth_rejected_total: 0,
    };
    for line in text.lines() {
        let Some((name, _labels, value)) = parse_prometheus_line(line) else {
            continue;
        };
        let as_u64 = value.max(0.0).round() as u64;
        match name {
            "felix_placement_lease_held" => cp.placement_lease_held = Some(value >= 0.5),
            "felix_shards_unplaceable" => cp.shards_unplaceable = as_u64,
            "felix_shards_under_replicated" => cp.shards_under_replicated = as_u64,
            "felix_shards_without_majority" => cp.shards_without_majority = as_u64,
            "felix_meta_raft_is_leader" => cp.meta_raft_is_leader = Some(value >= 0.5),
            "felix_meta_raft_term" => cp.meta_raft_term = Some(as_u64),
            "felix_meta_raft_last_log_index" => cp.meta_raft_last_log_index = Some(as_u64),
            "felix_controlplane_auth_rejected_total" => {
                cp.auth_rejected_total = cp.auth_rejected_total.saturating_add(as_u64);
            }
            _ => {}
        }
    }
    cp
}

pub(super) type PromSample<'a> = (&'a str, Vec<(&'a str, String)>, f64);

/// Parse one non-comment Prometheus exposition line into `(name, labels, value)`.
pub(super) fn parse_prometheus_line(line: &str) -> Option<PromSample<'_>> {
    let line = line.trim();
    if line.is_empty() || line.starts_with('#') {
        return None;
    }

    let (name, labels, rest) = if let Some(brace_start) = line.find('{') {
        let name = line[..brace_start].trim();
        let after_open = &line[brace_start + 1..];
        let mut labels = Vec::new();
        let mut idx = 0usize;
        let bytes = after_open.as_bytes();
        let mut close_idx = None;
        while idx < bytes.len() {
            while idx < bytes.len() && (bytes[idx] == b' ' || bytes[idx] == b',') {
                idx += 1;
            }
            if idx < bytes.len() && bytes[idx] == b'}' {
                close_idx = Some(idx);
                break;
            }
            let key_start = idx;
            while idx < bytes.len() && bytes[idx] != b'=' && bytes[idx] != b'}' {
                idx += 1;
            }
            if idx >= bytes.len() || bytes[idx] != b'=' {
                return None;
            }
            let key = after_open[key_start..idx].trim();
            idx += 1; // skip '='
            if idx >= bytes.len() || bytes[idx] != b'"' {
                return None;
            }
            idx += 1; // skip opening '"'
            let mut val = String::new();
            let mut closed = false;
            while idx < bytes.len() {
                let ch = after_open[idx..].chars().next()?;
                idx += ch.len_utf8();
                if ch == '\\' && idx < bytes.len() {
                    let esc = after_open[idx..].chars().next()?;
                    idx += esc.len_utf8();
                    match esc {
                        'n' => val.push('\n'),
                        '\\' => val.push('\\'),
                        '"' => val.push('"'),
                        other => val.push(other),
                    }
                } else if ch == '"' {
                    closed = true;
                    break;
                } else {
                    val.push(ch);
                }
            }
            if !closed {
                return None;
            }
            labels.push((key, val));
        }
        let close = close_idx?;
        (name, labels, after_open[close + 1..].trim())
    } else {
        let mut parts = line.split_whitespace();
        let name = parts.next()?;
        let val_str = parts.next()?;
        let value = parse_prom_float(val_str)?;
        return Some((name, Vec::new(), value));
    };

    let val_str = rest.split_whitespace().next()?;
    let value = parse_prom_float(val_str)?;
    Some((name, labels, value))
}

fn parse_prom_float(raw: &str) -> Option<f64> {
    if raw.eq_ignore_ascii_case("nan") {
        return None;
    }
    let v: f64 = raw.parse().ok()?;
    v.is_finite().then_some(v)
}

fn label_value<'a>(labels: &'a [(&'a str, String)], key: &str) -> Option<&'a str> {
    labels
        .iter()
        .find(|(k, _)| *k == key)
        .map(|(_, v)| v.as_str())
}

fn parse_le(labels: &[(&str, String)]) -> Option<f64> {
    let raw = label_value(labels, "le")?;
    if raw == "+Inf" {
        return Some(f64::INFINITY);
    }
    raw.parse().ok()
}

/// Standard Prometheus linear interpolation over cumulative histogram buckets.
fn histogram_quantile(buckets: &[(f64, f64)], q: f64) -> Option<f64> {
    if buckets.is_empty() {
        return None;
    }
    let mut sorted = buckets.to_vec();
    sorted.sort_by(|a, b| a.0.total_cmp(&b.0));
    let total = sorted.last()?.1;
    if total <= 0.0 {
        return None;
    }
    let rank = q * total;
    let mut prev_bound = 0.0;
    let mut prev_count = 0.0;
    for (bound, count) in sorted {
        if count >= rank {
            if !bound.is_finite() {
                return Some(prev_bound);
            }
            let bucket_count = (count - prev_count).max(0.0);
            if bucket_count <= 0.0 {
                return Some(bound);
            }
            let frac = ((rank - prev_count) / bucket_count).clamp(0.0, 1.0);
            return Some(prev_bound + (bound - prev_bound) * frac);
        }
        if bound.is_finite() {
            prev_bound = bound;
        }
        prev_count = count;
    }
    None
}

fn rate_u64(cur: u64, prev: u64, dt_secs: f64) -> f64 {
    if cur < prev || dt_secs <= 0.0 {
        return 0.0;
    }
    (cur - prev) as f64 / dt_secs
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
