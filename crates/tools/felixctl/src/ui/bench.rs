//! Interactive benchmark runner behind `felixctl ui`.
//!
//! Runs `felix-loadgen`'s real scenarios in-process against the active context
//! (the exact same engine as `felixctl bench`), capped to one active run at a
//! time, with cancellation and an in-memory comparison history.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use felix_loadgen::{Common, IngestOptions, Scenario};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

use crate::connect::{addresses, client_config, server_name};
use crate::context::Settings;

/// Maximum completed benchmark runs kept in memory for side-by-side comparison.
const MAX_HISTORY: usize = 25;

/// Safety bounds so a mistyped value in the browser cannot exhaust local RAM.
const MAX_TOTAL: usize = 2_000_000;
const MAX_WARMUP: usize = 50_000;
const MIN_PAYLOAD_BYTES: usize = 16;
const MAX_PAYLOAD_BYTES: usize = 65_536;
const MAX_CONCURRENCY: usize = 64;
const MAX_BATCH: usize = 1_024;
const MAX_IN_FLIGHT: usize = 64;
const MAX_KEYS: usize = 4_096;
const MAX_FANOUT: usize = 100;
const MIN_DURATION_SECS: f64 = 0.5;
const MAX_DURATION_SECS: f64 = 120.0;

#[derive(Debug, Clone, Deserialize)]
pub(super) struct StartBenchRequest {
    pub(super) scenario: String,
    pub(super) namespace: Option<String>,
    pub(super) target: String,
    pub(super) total: Option<usize>,
    pub(super) warmup: Option<usize>,
    pub(super) payload_bytes: Option<usize>,
    pub(super) concurrency: Option<usize>,
    pub(super) batch: Option<usize>,
    pub(super) in_flight: Option<usize>,
    pub(super) keys: Option<usize>,
    pub(super) duration_secs: Option<f64>,
    pub(super) fanout: Option<usize>,
}

#[derive(Debug, Clone, Serialize)]
pub(super) struct BenchParams {
    pub(super) total: usize,
    pub(super) warmup: usize,
    pub(super) payload_bytes: usize,
    pub(super) concurrency: usize,
    pub(super) batch: usize,
    pub(super) in_flight: usize,
    pub(super) keys: usize,
    pub(super) duration_secs: Option<f64>,
    pub(super) fanout: usize,
}

#[derive(Debug, Clone, Serialize)]
pub(super) struct BenchMetricLine {
    pub(super) label: &'static str,
    pub(super) rate: Option<f64>,
    pub(super) unit: &'static str,
    pub(super) mb_s: Option<f64>,
    pub(super) p50_us: Option<u64>,
    pub(super) p99_us: Option<u64>,
    pub(super) p999_us: Option<u64>,
    pub(super) max_us: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub(super) struct BenchRun {
    pub(super) id: u64,
    pub(super) scenario: String,
    pub(super) namespace: String,
    pub(super) target: String,
    pub(super) status: String,
    pub(super) started_at_ms: u64,
    pub(super) finished_at_ms: Option<u64>,
    pub(super) duration_ms: u64,
    pub(super) params: BenchParams,
    pub(super) cli_command: String,
    pub(super) summary: Vec<BenchMetricLine>,
    pub(super) raw: Option<Value>,
    pub(super) error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub(super) struct BenchStateSnapshot {
    pub(super) active: Option<BenchRun>,
    pub(super) history: Vec<BenchRun>,
}

#[derive(Debug, Clone, Serialize)]
pub(super) struct BenchEvent {
    pub(super) kind: &'static str,
    pub(super) run: BenchRun,
}

pub(super) enum StartError {
    BadRequest(String),
    Conflict(String),
}

struct ActiveHandle {
    run: BenchRun,
    started: Instant,
    task: JoinHandle<()>,
}

#[derive(Default)]
struct BenchInner {
    next_id: u64,
    active: Option<ActiveHandle>,
    history: VecDeque<BenchRun>,
}

pub(super) struct BenchRunner {
    inner: Mutex<BenchInner>,
    tx: broadcast::Sender<BenchEvent>,
}

impl BenchRunner {
    pub(super) fn new() -> Self {
        let (tx, _) = broadcast::channel(32);
        Self {
            inner: Mutex::new(BenchInner::default()),
            tx,
        }
    }

    pub(super) fn subscribe(&self) -> broadcast::Receiver<BenchEvent> {
        self.tx.subscribe()
    }

    pub(super) fn snapshot(&self) -> BenchStateSnapshot {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let active = guard.active.as_ref().map(|a| {
            let mut run = a.run.clone();
            run.duration_ms = a.started.elapsed().as_millis() as u64;
            run
        });
        BenchStateSnapshot {
            active,
            history: guard.history.iter().cloned().collect(),
        }
    }

    /// Validate parameters, reject if another run is active, and launch the scenario.
    pub(super) fn start(
        self: &Arc<Self>,
        req: StartBenchRequest,
        settings: Settings,
        on_done: Arc<dyn Fn(&BenchRun) + Send + Sync>,
    ) -> Result<BenchRun, StartError> {
        let resolved = validate_request(req, &settings)?;

        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(active) = &guard.active {
            return Err(StartError::Conflict(format!(
                "benchmark #{} ({} {}) is already running; cancel it or wait for it to finish",
                active.run.id, active.run.scenario, active.run.target
            )));
        }

        guard.next_id += 1;
        let run_id = guard.next_id;
        let started_at_ms = now_unix_ms();
        let started = Instant::now();
        let cli_command = build_cli_command(&resolved);

        let run = BenchRun {
            id: run_id,
            scenario: resolved.scenario.clone(),
            namespace: resolved.namespace.clone(),
            target: resolved.target.clone(),
            status: "running".to_string(),
            started_at_ms,
            finished_at_ms: None,
            duration_ms: 0,
            params: resolved.params.clone(),
            cli_command,
            summary: Vec::new(),
            raw: None,
            error: None,
        };

        let runner = Arc::clone(self);
        let run_for_task = run.clone();
        let task = tokio::spawn(async move {
            let outcome = execute_scenario(&resolved, &settings).await;
            let elapsed_ms = started.elapsed().as_millis() as u64;
            let finished_ms = now_unix_ms();

            let mut finished = run_for_task;
            finished.finished_at_ms = Some(finished_ms);
            finished.duration_ms = elapsed_ms;

            let event_kind = match outcome {
                Ok(raw) => {
                    finished.status = "completed".to_string();
                    finished.summary = summarize_detailed(&raw, finished.params.payload_bytes);
                    finished.raw = Some(raw);
                    "completed"
                }
                Err(err) => {
                    finished.status = "failed".to_string();
                    finished.error = Some(format!("{err:#}"));
                    "failed"
                }
            };

            let recorded = {
                let mut g = runner.inner.lock().unwrap_or_else(|e| e.into_inner());
                if g.active.as_ref().is_some_and(|a| a.run.id == run_id) {
                    g.active = None;
                    push_history(&mut g.history, finished.clone());
                    true
                } else {
                    false
                }
            };
            if recorded {
                on_done(&finished);
                let _ = runner.tx.send(BenchEvent {
                    kind: event_kind,
                    run: finished,
                });
            }
        });

        guard.active = Some(ActiveHandle {
            run: run.clone(),
            started,
            task,
        });
        let _ = self.tx.send(BenchEvent {
            kind: "started",
            run: run.clone(),
        });
        Ok(run)
    }

    /// Abort the active benchmark run if one is in progress.
    pub(super) fn cancel(&self) -> Option<BenchRun> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let active = guard.active.take()?;
        active.task.abort();
        let mut cancelled = active.run;
        cancelled.status = "cancelled".to_string();
        cancelled.finished_at_ms = Some(now_unix_ms());
        cancelled.duration_ms = active.started.elapsed().as_millis() as u64;
        cancelled.error = Some("cancelled by operator".to_string());
        push_history(&mut guard.history, cancelled.clone());
        let _ = self.tx.send(BenchEvent {
            kind: "cancelled",
            run: cancelled.clone(),
        });
        Some(cancelled)
    }
}

pub(super) struct ResolvedBench {
    pub(super) scenario: String,
    pub(super) namespace: String,
    pub(super) target: String,
    pub(super) params: BenchParams,
}

pub(super) fn validate_request(
    req: StartBenchRequest,
    settings: &Settings,
) -> Result<ResolvedBench, StartError> {
    let scenario = req.scenario.trim().to_ascii_lowercase();
    if !matches!(scenario.as_str(), "ingest" | "latency" | "fanout" | "cache") {
        return Err(StartError::BadRequest(format!(
            "unknown scenario {:?}: expected ingest, latency, fanout, or cache",
            req.scenario
        )));
    }
    let target = req.target.trim().to_string();
    if target.is_empty() {
        return Err(StartError::BadRequest(
            "target stream or cache name is required".to_string(),
        ));
    }
    let namespace = req
        .namespace
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&settings.namespace)
        .to_string();

    let default_total = if scenario == "ingest" { 20_000 } else { 2_000 };
    let total = req.total.unwrap_or(default_total);
    if total == 0 || total > MAX_TOTAL {
        return Err(StartError::BadRequest(format!(
            "total must be between 1 and {MAX_TOTAL}"
        )));
    }
    let warmup = req
        .warmup
        .unwrap_or(if scenario == "ingest" { 0 } else { 200 });
    if warmup > MAX_WARMUP {
        return Err(StartError::BadRequest(format!(
            "warmup must be at most {MAX_WARMUP}"
        )));
    }
    let payload_bytes = req.payload_bytes.unwrap_or(256);
    if !(MIN_PAYLOAD_BYTES..=MAX_PAYLOAD_BYTES).contains(&payload_bytes) {
        return Err(StartError::BadRequest(format!(
            "payload_bytes must be between {MIN_PAYLOAD_BYTES} and {MAX_PAYLOAD_BYTES}"
        )));
    }
    let default_conc = if scenario == "cache" { 8 } else { 4 };
    let concurrency = req.concurrency.unwrap_or(default_conc);
    if !(1..=MAX_CONCURRENCY).contains(&concurrency) {
        return Err(StartError::BadRequest(format!(
            "concurrency must be between 1 and {MAX_CONCURRENCY}"
        )));
    }
    let batch = req.batch.unwrap_or(64);
    if !(1..=MAX_BATCH).contains(&batch) {
        return Err(StartError::BadRequest(format!(
            "batch must be between 1 and {MAX_BATCH}"
        )));
    }
    let in_flight = req.in_flight.unwrap_or(4);
    if in_flight > MAX_IN_FLIGHT {
        return Err(StartError::BadRequest(format!(
            "in_flight must be at most {MAX_IN_FLIGHT}"
        )));
    }
    let keys = req.keys.unwrap_or(0);
    if keys > MAX_KEYS {
        return Err(StartError::BadRequest(format!(
            "keys must be at most {MAX_KEYS}"
        )));
    }
    let duration_secs = match req.duration_secs {
        Some(secs)
            if !secs.is_finite() || !(MIN_DURATION_SECS..=MAX_DURATION_SECS).contains(&secs) =>
        {
            return Err(StartError::BadRequest(format!(
                "duration_secs must be between {MIN_DURATION_SECS} and {MAX_DURATION_SECS}"
            )));
        }
        other => other,
    };
    let fanout = req.fanout.unwrap_or(10);
    if !(1..=MAX_FANOUT).contains(&fanout) {
        return Err(StartError::BadRequest(format!(
            "fanout must be between 1 and {MAX_FANOUT}"
        )));
    }

    Ok(ResolvedBench {
        scenario,
        namespace,
        target,
        params: BenchParams {
            total,
            warmup,
            payload_bytes,
            concurrency,
            batch,
            in_flight,
            keys,
            duration_secs,
            fanout,
        },
    })
}

async fn execute_scenario(resolved: &ResolvedBench, settings: &Settings) -> anyhow::Result<Value> {
    let mut common = Common::new(
        addresses(settings.brokers()?).await?,
        settings.tenant()?.to_string(),
        resolved.namespace.clone(),
        settings.token()?,
    );
    common.client_config = Some(client_config(settings)?);
    common.server_name = server_name(settings);
    common.environment = "felix-ui".to_string();
    common.prose = false;
    common.total = resolved.params.total;
    common.warmup = resolved.params.warmup;
    common.payload_bytes = resolved.params.payload_bytes;

    let scenario = match resolved.scenario.as_str() {
        "ingest" => {
            common.concurrency = resolved.params.concurrency;
            common.batch = resolved.params.batch;
            Scenario::Ingest {
                stream: resolved.target.clone(),
                options: IngestOptions {
                    keys: resolved.params.keys,
                    in_flight: resolved.params.in_flight,
                    duration: resolved
                        .params
                        .duration_secs
                        .map(std::time::Duration::from_secs_f64),
                    ..IngestOptions::default()
                },
            }
        }
        "latency" => {
            common.fanout = 1;
            Scenario::Pubsub {
                stream: resolved.target.clone(),
                binary: false,
                via_entry: false,
                rate: None,
            }
        }
        "fanout" => {
            common.fanout = resolved.params.fanout;
            Scenario::Pubsub {
                stream: resolved.target.clone(),
                binary: false,
                via_entry: false,
                rate: None,
            }
        }
        "cache" => {
            common.concurrency = resolved.params.concurrency;
            Scenario::Cache {
                cache: resolved.target.clone(),
            }
        }
        other => anyhow::bail!("unsupported scenario {other}"),
    };

    felix_loadgen::run(&common, &scenario).await
}

/// Extract detailed rate and latency percentile rows from a `felix-loadgen` JSON object.
pub(super) fn summarize_detailed(result: &Value, payload_bytes: usize) -> Vec<BenchMetricLine> {
    let lat = |v: &Value| {
        (
            v["p50"].as_u64(),
            v["p99"].as_u64(),
            v["p999"].as_u64(),
            v["max"].as_u64(),
        )
    };
    match result["scenario"].as_str() {
        Some("ingest") => {
            let (p50, p99, p999, max) = lat(&result["batch_ack_latency_us"]);
            let mut lines = vec![BenchMetricLine {
                label: "published",
                rate: result["throughput_msg_s"].as_f64(),
                unit: "msg/s",
                mb_s: result["throughput_mb_s"].as_f64(),
                p50_us: None,
                p99_us: None,
                p999_us: None,
                max_us: None,
            }];
            if result["acked_throughput_msg_s"].is_number() {
                lines.push(BenchMetricLine {
                    label: "acked (batch ack)",
                    rate: result["acked_throughput_msg_s"].as_f64(),
                    unit: "msg/s",
                    mb_s: result["acked_throughput_mb_s"].as_f64(),
                    p50_us: p50,
                    p99_us: p99,
                    p999_us: p999,
                    max_us: max,
                });
            }
            lines
        }
        Some("pubsub") => {
            let (ack_p50, ack_p99, ack_p999, ack_max) = lat(&result["ack_latency_us"]);
            let (del_p50, del_p99, del_p999, del_max) = lat(&result["delivery_latency_us"]);
            let pub_rate = result["publish_throughput_msg_s"].as_f64();
            let del_rate = result["delivered_throughput_msg_s"].as_f64();
            vec![
                BenchMetricLine {
                    label: "publish (ack latency)",
                    rate: pub_rate,
                    unit: "msg/s",
                    mb_s: pub_rate.map(|r| r * payload_bytes as f64 / 1_000_000.0),
                    p50_us: ack_p50,
                    p99_us: ack_p99,
                    p999_us: ack_p999,
                    max_us: ack_max,
                },
                BenchMetricLine {
                    label: "delivered (publish to delivery)",
                    rate: del_rate,
                    unit: "msg/s",
                    mb_s: del_rate.map(|r| r * payload_bytes as f64 / 1_000_000.0),
                    p50_us: del_p50,
                    p99_us: del_p99,
                    p999_us: del_p999,
                    max_us: del_max,
                },
            ]
        }
        Some("cache") => ["put", "get"]
            .into_iter()
            .map(|half| {
                let (p50, p99, p999, max) = lat(&result[half]["latency_us"]);
                let rate = result[half]["throughput_op_s"].as_f64();
                BenchMetricLine {
                    label: if half == "put" { "put" } else { "get" },
                    rate,
                    unit: "op/s",
                    mb_s: rate.map(|r| r * payload_bytes as f64 / 1_000_000.0),
                    p50_us: p50,
                    p99_us: p99,
                    p999_us: p999,
                    max_us: max,
                }
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn build_cli_command(resolved: &ResolvedBench) -> String {
    let ns_flag = format!("--namespace {}", shell_quote(&resolved.namespace));
    let target = shell_quote(&resolved.target);
    let p = &resolved.params;
    match resolved.scenario.as_str() {
        "ingest" => {
            let mut parts = vec![
                format!("felixctl {ns_flag} bench ingest {target}"),
                format!("--payload-bytes {}", p.payload_bytes),
                format!("--concurrency {}", p.concurrency),
                format!("--batch {}", p.batch),
                format!("--in-flight {}", p.in_flight),
            ];
            if p.keys > 0 {
                parts.push(format!("--keys {}", p.keys));
            }
            if let Some(secs) = p.duration_secs {
                parts.push(format!("--duration-secs {secs}"));
            } else {
                parts.push(format!("--total {}", p.total));
            }
            parts.join(" ")
        }
        "latency" => format!(
            "felixctl {ns_flag} bench latency {target} --total {} --warmup {} --payload-bytes {}",
            p.total, p.warmup, p.payload_bytes
        ),
        "fanout" => format!(
            "felixctl {ns_flag} bench fanout {target} --fanout {} --total {} --warmup {} --payload-bytes {}",
            p.fanout, p.total, p.warmup, p.payload_bytes
        ),
        "cache" => format!(
            "felixctl {ns_flag} bench cache {target} --concurrency {} --total {} --warmup {} --payload-bytes {}",
            p.concurrency, p.total, p.warmup, p.payload_bytes
        ),
        _ => format!("felixctl {ns_flag} bench {} {target}", resolved.scenario),
    }
}

fn shell_quote(s: &str) -> String {
    if !s.is_empty()
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | '/' | ':'))
    {
        s.to_string()
    } else {
        format!("'{}'", s.replace('\'', "'\\''"))
    }
}

fn push_history(history: &mut VecDeque<BenchRun>, run: BenchRun) {
    history.push_front(run);
    while history.len() > MAX_HISTORY {
        history.pop_back();
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
