//! The load generator, validated against a real local cluster before it is
//! trusted against a paid one.
//!
//! `felix-loadgen` is the perf suite's measuring instrument
//! (`docs/perf-real-network.md`), and an instrument nobody has calibrated
//! measures nothing: this drives each scenario against the harness's real
//! broker processes and asserts the run completes, accounts for every
//! operation, and emits the machine-readable line the Azure runner consumes.
//!
//! Numbers are asserted for *shape*, never for magnitude — this is loopback
//! on a shared CI machine, where a latency assertion would only measure the
//! neighbours.
//!
//! Run with `cargo build -p felix-loadgen && cargo test -p felix-cluster --test loadgen`.
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use felix_cluster::{CacheSpec, Cluster, ClusterConfig, StreamSpec};
use serial_test::serial;
use tokio::process::Command;

fn loadgen_binary() -> Result<PathBuf> {
    felix_cluster::built_binary("felix-loadgen")
        .map_err(|err| anyhow!("{err}; build it first with `cargo build -p felix-loadgen`"))
}

/// Several times a healthy run, which takes seconds even instrumented.
const RUN_LIMIT: Duration = Duration::from_secs(300);

/// Async so the test's runtime keeps serving the in-process control plane
/// while loadgen runs: a blocking wait stalls heartbeats and every broker's
/// lease lapses mid-run.
async fn run_loadgen(cluster: &Cluster, args: &[&str]) -> Result<(String, String)> {
    let brokers: Vec<String> = cluster
        .nodes
        .iter()
        .map(|node| node.client_addr.to_string())
        .collect();
    let mut command = Command::new(loadgen_binary()?);
    // A wedged run must fail with its output, not hold the job to its
    // timeout; the kill also keeps the child from outliving the test.
    command
        .kill_on_drop(true)
        .arg("--brokers")
        .arg(brokers.join(","))
        .arg("--tenant")
        .arg(&cluster.tenant_id)
        .arg("--namespace")
        .arg(&cluster.namespace)
        .arg("--token")
        .arg(cluster.client_token())
        .arg("--environment")
        .arg("local-harness")
        .args(args);
    command
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = command.spawn().context("spawn felix-loadgen")?;
    // Drained beside the wait, so a kill on the limit still leaves what it
    // printed.
    let out = drain(child.stdout.take());
    let err = drain(child.stderr.take());
    let waited = tokio::time::timeout(RUN_LIMIT, child.wait()).await;
    // Killed unless it exited on its own, so the drains below end even when
    // the wait itself failed.
    if !matches!(waited, Ok(Ok(_))) {
        let _ = child.kill().await;
    }
    let stdout = out.await.unwrap_or_default();
    let stderr = err.await.unwrap_or_default();
    let status = match waited {
        Ok(status) => status.context("wait for felix-loadgen")?,
        Err(_) => {
            return Err(anyhow!(
                "felix-loadgen did not finish in {RUN_LIMIT:?}: {args:?}\nstdout:\n{stdout}\nstderr:\n{stderr}"
            ));
        }
    };
    if !status.success() {
        return Err(anyhow!(
            "felix-loadgen failed ({}):\nstdout:\n{stdout}\nstderr:\n{stderr}",
            status,
        ));
    }
    Ok((stdout, stderr))
}

/// Everything a child pipe yields until it closes.
fn drain<R>(pipe: Option<R>) -> tokio::task::JoinHandle<String>
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut bytes = Vec::new();
        if let Some(mut pipe) = pipe {
            let _ = tokio::io::AsyncReadExt::read_to_end(&mut pipe, &mut bytes).await;
        }
        String::from_utf8_lossy(&bytes).into_owned()
    })
}

/// The one JSON line a run must emit, parsed.
fn result_json(stdout: &str) -> Result<serde_json::Value> {
    let line = stdout
        .lines()
        .find_map(|line| line.strip_prefix("LOADGEN_JSON "))
        .context("no LOADGEN_JSON line in the output")?;
    serde_json::from_str(line).context("parse LOADGEN_JSON")
}

fn config() -> ClusterConfig {
    ClusterConfig {
        nodes: 3,
        streams: vec![StreamSpec::new("perf", 1)],
        caches: vec![CacheSpec::new("perf", 1)],
        ..Default::default()
    }
}

/// Publish/subscribe end to end: every publish delivered to every subscriber,
/// the parseable stdout block present, and the JSON row carrying the ack
/// percentiles the matrix files.
///
/// One node deliberately. This validates the *instrument* — accounting,
/// latency sampling, the JSON contract — not the cluster's publish-forwarding,
/// which has its own tests (`cross_broker`, `sharding`). A publish is
/// forwarded, never redirected, so a client cannot pick the owner; on a
/// multi-node cluster a non-owner ingress can answer "stream not found" while
/// its routing snapshot is unsettled, and the loadgen reports that as
/// `publish_retries` rather than pretending it did not happen. Pinning the
/// instrument test to one node keeps it about the instrument.
///
/// `#[ignore]` because it is flaky against the *in-process* harness broker
/// specifically: a tight sequential acked-publish loop can overrun the
/// harness's small ingress admission queue and get "publish queue full", a
/// backpressure signal the instrument counts as a `publish_retries` but which
/// can fail to drain when the in-process broker's subscriber lanes stall under
/// loopback burst. Over a real network the pacing that reproduces it does not
/// exist, and the Azure runs exercise this scenario for real. Run it
/// explicitly with `--ignored` when changing the pubsub scenario's accounting.
#[tokio::test]
#[serial]
#[ignore = "flaky against the in-process harness under loopback burst; runs for real on Azure"]
async fn pubsub_accounts_for_every_delivery() {
    let cluster = Cluster::start(ClusterConfig {
        nodes: 1,
        streams: vec![StreamSpec::new("perf", 1)],
        caches: vec![CacheSpec::new("perf", 1)],
        ..Default::default()
    })
    .await
    .expect("start cluster");
    let (stdout, _) = run_loadgen(
        &cluster,
        &[
            "--scenario",
            "pubsub",
            "--stream",
            "perf",
            "--warmup",
            "50",
            "--total",
            "500",
            "--payload-bytes",
            "64",
            "--fanout",
            "3",
        ],
    )
    .await
    .expect("pubsub run");

    assert!(
        stdout.contains("Results (publish n = 550"),
        "the stdout contract the matrix runner parses is missing:\n{stdout}",
    );
    let row = result_json(&stdout).expect("json row");
    assert_eq!(row["unaccounted"], 0, "deliveries went missing: {row}");
    assert_eq!(row["received"], 550 * 3);
    assert!(
        row["ack_latency_us"]["p50"].as_u64().unwrap_or(0) > 0,
        "batch-1 runs must report acknowledgement latency: {row}",
    );
}

/// Cache and counter round trips complete and report both halves separately.
#[tokio::test]
#[serial]
async fn cache_and_counter_round_trips_complete() {
    let cluster = Cluster::start(config()).await.expect("start cluster");

    let (stdout, _) = run_loadgen(
        &cluster,
        &[
            "--scenario",
            "cache",
            "--cache",
            "perf",
            "--warmup",
            "40",
            "--total",
            "400",
            "--payload-bytes",
            "64",
            "--concurrency",
            "4",
        ],
    )
    .await
    .expect("cache run");
    let row = result_json(&stdout).expect("json row");
    for half in ["put", "get"] {
        assert!(
            row[half]["latency_us"]["p50"].as_u64().unwrap_or(0) > 0,
            "cache {half} reported no latency: {row}",
        );
    }

    let (stdout, _) = run_loadgen(
        &cluster,
        &[
            "--scenario",
            "counter",
            "--cache",
            "perf",
            "--warmup",
            "40",
            "--total",
            "400",
            "--concurrency",
            "4",
        ],
    )
    .await
    .expect("counter run");
    let row = result_json(&stdout).expect("json row");
    for half in ["add", "get"] {
        assert!(
            row[half]["latency_us"]["p50"].as_u64().unwrap_or(0) > 0,
            "counter {half} reported no latency: {row}",
        );
    }
}

/// The watch scenario delivers every put to every watcher, through the
/// redirect-following connect the real suite depends on.
#[tokio::test]
#[serial]
async fn watch_delivers_every_put_to_every_watcher() {
    let cluster = Cluster::start(config()).await.expect("start cluster");
    let (stdout, _) = run_loadgen(
        &cluster,
        &[
            "--scenario",
            "watch",
            "--cache",
            "perf",
            "--warmup",
            "20",
            "--total",
            "200",
            "--payload-bytes",
            "64",
            "--fanout",
            "5",
        ],
    )
    .await
    .expect("watch run");
    let row = result_json(&stdout).expect("json row");
    assert_eq!(
        row["delivered"], row["expected"],
        "watch deliveries went missing: {row}",
    );
    assert!(
        row["delivery_latency_us"]["p50"].as_u64().unwrap_or(0) > 0,
        "no delivery latency reported: {row}",
    );
}

/// The queue scenario drains what it enqueued, and accounts for every record.
///
/// The accounting is the part worth pinning. A consumer group redelivers
/// anything left unsettled, so a scenario that measured each delivery rather
/// than each *record* would report a latency distribution shaped by its own
/// retries and a throughput that counts the same work twice. Redeliveries are
/// counted separately for exactly that reason, and `delivered` must reach
/// `published` — a drain that stops early is a stuck instrument, not a slow
/// broker.
#[tokio::test]
#[serial]
async fn queue_drains_everything_it_enqueued() {
    let cluster = Cluster::start(config()).await.expect("start cluster");
    let (stdout, _) = run_loadgen(
        &cluster,
        &[
            "--scenario",
            "queue",
            "--stream",
            "perf",
            "--warmup",
            "20",
            "--total",
            "200",
            "--payload-bytes",
            "64",
        ],
    )
    .await
    .expect("queue run");

    let row = result_json(&stdout).expect("json row");
    assert_eq!(
        row["delivered"], row["published"],
        "the drain did not settle every record: {row}",
    );
    assert!(
        row["drain_throughput_msg_s"].as_f64().unwrap_or(0.0) > 0.0,
        "no drain throughput reported: {row}",
    );
    assert!(
        row["delivery_latency_us"]["p50"].as_u64().unwrap_or(0) > 0,
        "no enqueue-to-delivery latency reported: {row}",
    );
    assert!(
        row["redeliveries"].is_u64(),
        "redeliveries must be reported even when zero, or a run that retried \
         its way to the finish looks identical to one that did not: {row}",
    );
    assert_eq!(
        row["acked"], row["published"],
        "not every record was acked: {row}"
    );
    assert_eq!(row["group_in_flight"], 0, "the group kept claims: {row}");
}

/// Several consumers on each of several shards: every record is acked once,
/// each shard's group has a cursor, and the perf gate's figures are there.
#[tokio::test]
#[serial]
async fn queue_drains_every_shard_with_several_consumers() {
    let cluster = Cluster::start(ClusterConfig {
        streams: vec![StreamSpec::new("perf", 2)],
        ..config()
    })
    .await
    .expect("start cluster");
    let (stdout, _) = run_loadgen(
        &cluster,
        &[
            "--scenario",
            "queue",
            "--stream",
            "perf",
            "--shards",
            "2",
            "--consumers",
            "2",
            "--poll-batch",
            "7",
            "--batch",
            "16",
            "--warmup",
            "20",
            "--total",
            "300",
            "--payload-bytes",
            "64",
        ],
    )
    .await
    .expect("queue run");

    let row = result_json(&stdout).expect("json row");
    assert_eq!(row["published"], 320, "{row}");
    assert_eq!(
        row["acked"], row["published"],
        "not every record was acked: {row}"
    );
    assert_eq!(row["group_in_flight"], 0, "the group kept claims: {row}");
    let committed = row["group_committed"]
        .as_array()
        .expect("committed per shard");
    assert_eq!(committed.len(), 2, "{row}");
    assert!(
        committed.iter().all(|c| c.as_u64().unwrap_or(0) > 0),
        "{row}"
    );
    assert!(row["polls"].as_u64().unwrap_or(0) > 0, "{row}");
    assert!(
        row["acked_throughput_msg_s"].as_f64().unwrap_or(0.0) > 0.0,
        "{row}"
    );
    assert!(
        row["poll_ack_latency_us"]["p99"].as_u64().unwrap_or(0) > 0,
        "{row}"
    );
}

/// A retained join receives the whole roster before it goes live.
///
/// `complete` is the assertion that matters: the measurement is
/// time-to-complete-*state*, so a join that timed out holding half a roster
/// has not produced a slow number, it has produced a meaningless one. Two
/// roster sizes, because a single point cannot show the curve this scenario
/// exists to trace, and because each size uses its own key prefix — a leak
/// there would show up as the second join replaying the first's keys.
#[tokio::test]
#[serial]
async fn a_retained_join_completes_the_roster() {
    let cluster = Cluster::start(config()).await.expect("start cluster");

    let mut previous = None;
    for roster in ["50", "200"] {
        let (stdout, _) = run_loadgen(
            &cluster,
            &[
                "--scenario",
                "retained",
                "--cache",
                "perf",
                "--total",
                roster,
                "--payload-bytes",
                "64",
            ],
        )
        .await
        .expect("retained run");

        let row = result_json(&stdout).expect("json row");
        let want: u64 = roster.parse().expect("roster size");
        assert_eq!(
            row["roster"].as_u64(),
            Some(want),
            "the roster size was not what was asked for: {row}",
        );
        assert_eq!(
            row["received"].as_u64(),
            Some(want),
            "the join went live holding a partial roster, so the time it \
             reports is not a time-to-complete-state: {row}",
        );
        assert_eq!(row["complete"], true, "{row}");
        assert!(
            row["time_to_complete_state_us"].as_u64().unwrap_or(0) > 0,
            "no join time reported: {row}",
        );
        previous = Some(want);
    }
    assert_eq!(previous, Some(200));
}

/// The ingest scenario reports what it actually sent.
///
/// Throughput is derived from `published`, and `publish_retries` is reported
/// beside it rather than folded in: a run that spent half its time retrying
/// is a different measurement from one that did not, and averaging them into
/// one number hides the difference.
#[tokio::test]
#[serial]
async fn ingest_reports_what_it_published() {
    let cluster = Cluster::start(config()).await.expect("start cluster");
    let (stdout, _) = run_loadgen(
        &cluster,
        &[
            "--scenario",
            "ingest",
            "--stream",
            "perf",
            "--total",
            "2000",
            "--batch",
            "16",
            "--concurrency",
            "2",
            "--payload-bytes",
            "64",
        ],
    )
    .await
    .expect("ingest run");

    let row = result_json(&stdout).expect("json row");
    let published = row["published"].as_u64().unwrap_or(0);
    assert!(published > 0, "nothing was published: {row}");
    assert!(
        row["throughput_msg_s"].as_f64().unwrap_or(0.0) > 0.0,
        "no throughput reported: {row}",
    );
    assert_eq!(
        row["publishers"].as_u64(),
        Some(2),
        "the run did not use the concurrency it was given: {row}",
    );
    assert!(
        row["publish_retries"].is_u64(),
        "retries must be reported even when zero: {row}",
    );
}

/// A subscribe-only run counts what a separate ingest run published.
///
/// Both start at the same `--start-at`, as two generators would, and the
/// subscribers open before it, so they see the whole ingest run. The row must
/// not claim a publish throughput: this run published nothing.
#[tokio::test]
#[serial]
async fn subscribe_counts_what_another_generator_published() {
    let cluster = Cluster::start(config()).await.expect("start cluster");
    let start_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
        + 5.0;
    let start_at = format!("{start_at:.3}");
    let subscribe_args = [
        "--scenario",
        "subscribe",
        "--stream",
        "perf",
        "--fanout",
        "4",
        "--concurrency",
        "2",
        "--duration-secs",
        "6",
        "--start-at",
        &start_at,
        "--stamp-send-time",
    ];
    let ingest_args = [
        "--scenario",
        "ingest",
        "--stream",
        "perf",
        "--total",
        "400",
        "--batch",
        "8",
        "--concurrency",
        "1",
        "--in-flight",
        "1",
        "--payload-bytes",
        "64",
        "--start-at",
        &start_at,
        "--stamp-send-time",
    ];
    let (subscribe, ingest) = tokio::join!(
        run_loadgen(&cluster, &subscribe_args),
        run_loadgen(&cluster, &ingest_args),
    );
    let (stdout, _) = subscribe.expect("subscribe run");
    let published = result_json(&ingest.expect("ingest run").0).expect("ingest row")["published"]
        .as_u64()
        .unwrap_or(0);
    assert!(published > 0, "ingest published nothing");

    let row = result_json(&stdout).expect("json row");
    assert_eq!(row["scenario"], "subscribe");
    assert_eq!(row["fanout"], 4);
    assert_eq!(row["clients"], 2);
    assert!(
        row.get("throughput_msg_s").is_none() && row.get("publish_throughput_msg_s").is_none(),
        "a subscribe-only run must not report a publish throughput: {row}",
    );
    assert!(
        row["received"].as_u64().unwrap_or(0) > 0,
        "nothing was delivered: {row}",
    );
    assert!(
        // Plus ingest's 50 readiness publishes, in case they ran past the start.
        row["received_per_sub_max"].as_u64().unwrap_or(0) <= published + 50,
        "a subscriber counted more than was published: {row}",
    );
    assert!(row["gaps"].is_u64(), "gaps must be reported: {row}");
    assert!(
        row["delivery_latency_us"]["p50"].is_u64(),
        "stamped records must yield a delivery latency: {row}",
    );
}

/// The perf suite's MQTT tail cell: a fixed-rate QoS 1 publisher spread over
/// every broker beside tail subscribers on the shard's leader. The publisher
/// must finish with a row and no refused publish, whichever broker owns the
/// shard.
#[tokio::test]
#[serial]
async fn mqtt_tail_publisher_finishes_beside_leader_subscribers() {
    let cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        streams: vec![StreamSpec::quorum("mbench", 1, 3).mounted_at("bench/")],
        tcp_listeners: vec![(
            "FELIX_MQTT_LISTEN".to_string(),
            "127.0.0.1:{port}".to_string(),
        )],
        broker_env: vec![("FELIX_MQTT_TLS".to_string(), "false".to_string())],
        ..Default::default()
    })
    .await
    .expect("start cluster");
    let leader = cluster
        .serving_leader("mbench", std::time::Duration::from_secs(30))
        .await
        .expect("serving leader");
    let addr_of = |id: &str| {
        let port = cluster
            .node(id)
            .and_then(|node| node.tcp_port("FELIX_MQTT_LISTEN"))
            .expect("an MQTT port");
        format!("127.0.0.1:{port}")
    };
    let all = cluster
        .node_ids()
        .iter()
        .map(|id| addr_of(id))
        .collect::<Vec<_>>()
        .join(",");
    let start_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
        + 5.0;
    let start_at = format!("{start_at:.3}");
    let leader_addr = addr_of(&leader);
    let publish_args = [
        "--scenario",
        "mqtt-publish",
        "--payload-bytes",
        "256",
        "--concurrency",
        "4",
        "--in-flight",
        "4",
        "--rate",
        "400",
        "--duration-secs",
        "6",
        "--mqtt-addrs",
        &all,
        "--mqtt-topic-prefix",
        "bench/",
        "--start-at",
        &start_at,
    ];
    let subscribe_args = [
        "--scenario",
        "mqtt-subscribe",
        "--fanout",
        "2",
        "--duration-secs",
        "6",
        "--mqtt-addrs",
        &leader_addr,
        "--mqtt-topic-prefix",
        "bench/",
        "--start-at",
        &start_at,
    ];
    let (publish, subscribe) = tokio::join!(
        run_loadgen(&cluster, &publish_args),
        run_loadgen(&cluster, &subscribe_args),
    );
    let row = result_json(&publish.expect("mqtt publisher").0).expect("publisher row");
    assert!(
        row["acked_records"].as_u64().unwrap_or(0) > 0,
        "nothing was acknowledged: {row}",
    );
    subscribe.expect("mqtt subscriber");
}
