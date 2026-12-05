//! Aggregate ingest throughput across many publishers.

use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result};
use felix_client::{Client, Connection, Publisher};
use felix_wire::AckMode;
use felix_wire::routing::{ShardRouting, shard_for_routing};
use tokio::task::JoinSet;

use super::connect::{client, cluster};
use super::framing::{SEND_TIME, stamp_send_time};
use super::{Common, is_retriable_transient, start_instant};
use crate::stats::{Samples, fmt_us, report};

/// The `ingest`-only flags.
#[derive(Default)]
pub struct IngestOptions {
    /// Distinct routing keys; 0 publishes unkeyed.
    pub keys: usize,
    /// The stream's shard count. Absent, the broker is asked.
    pub shards: Option<u32>,
    /// Acked batches each publisher keeps outstanding; 0 is fire-and-forget.
    pub in_flight: usize,
    /// Publish for this long instead of a fixed `--total`.
    pub duration: Option<Duration>,
    /// Start publishing at this wall-clock time, so generators on separate
    /// machines overlap for the whole run instead of starting seconds apart.
    pub start_at: Option<SystemTime>,
    /// Put the wall-clock send time, Unix micros, in each payload's first 8
    /// bytes, so a `subscribe` run in another process can report delivery
    /// latency.
    pub stamp_send_time: bool,
    /// Publish over plain connections spread across the brokers, whose
    /// batches a non-owner forwards. Off by default: the generator shares one
    /// cluster `Client` that sends each shard's records straight to its owner.
    pub direct: bool,
    /// Publish at this many records per second across all publishers, instead
    /// of as fast as acks allow. A publisher that falls behind catches up, so
    /// the achieved rate stays at the target unless the broker cannot keep up.
    pub rate: Option<u64>,
}

/// The gap between one publisher's batches for `rate` records a second
/// shared by `publishers`, `batch` records at a time.
pub(crate) fn pace_interval(rate: u64, publishers: usize, batch: usize) -> Duration {
    let per_second = rate.max(1) as f64 / publishers.max(1) as f64;
    Duration::from_secs_f64(batch.max(1) as f64 / per_second)
}

/// Where an ingest publisher writes.
#[derive(Clone)]
struct Target {
    tenant: String,
    namespace: String,
    stream: String,
}

/// What one publisher got through before it stopped.
#[derive(Default)]
struct Tally {
    /// Records in sends that were started and not cut off by the deadline.
    published: usize,
    /// Records whose send call returned. Fire-and-forget, that means written
    /// to the connection, not appended.
    completed: usize,
    /// Records the broker acknowledged. Zero when fire-and-forget.
    acked: usize,
    /// Records in sends abandoned at the deadline.
    cut_off: usize,
    retries: u64,
    /// What each retry was retrying, so a nonzero `retries` says why.
    retry_reasons: BTreeMap<String, u64>,
    /// Records in sends that failed outright (a dead broker, a refusal that
    /// is not retried). They may or may not have landed.
    failed_sends: usize,
    /// Records in `failed_sends`, by [`failure_kind`], so a nonzero count says
    /// what failed.
    failed_reasons: BTreeMap<String, usize>,
    /// When the first send failed, to tell a start-of-trial refusal from one
    /// mid-run.
    first_failed: Option<Instant>,
    /// Times a publisher replaced a broken connection, or the cluster client
    /// reported that it did.
    reconnects: u64,
    /// Records the broker acknowledged, by shard.
    per_shard: BTreeMap<u32, usize>,
    /// Acked sends (batches), to set the client's forwarded count against.
    acked_sends: usize,
    /// Records acked after the publisher stopped issuing, during the drain.
    /// Counted in `acked` but not in the steady-state window.
    drained_acks: usize,
    /// Publishers whose `finish()` failed or timed out; their last sends may
    /// not have been accepted.
    finish_failed: u64,
    /// When the publisher stopped issuing sends, before it drained.
    stopped: Option<Instant>,
    samples: Samples,
}

/// How long the drain after the deadline may take: outstanding acks, a send
/// still waiting in client admission, and each publisher's `finish()`. Matches
/// the client's default `finish_timeout`.
const DRAIN_BOUND: Duration = Duration::from_secs(60);

/// Aggregate ingest ceiling — the write throughput measured the way a
/// multi-partition system quotes it. `concurrency` publishers, each on its own
/// connection spread across the brokers, hammer `stream` (give it as many
/// shards as brokers, or more) with fire-and-forget **binary** batches and no
/// subscribers, so nothing on the delivery side can false-bottleneck the
/// number. Reports aggregate msg/s and MB/s, and the per-publisher figure so
/// scaling is visible. A single publisher on one shard is the least-parallel
/// configuration possible; this is the opposite, and it is what actually
/// stresses the brokers.
///
/// `keys` spreads batches over that many routing keys. At 0 the batches are
/// unkeyed, and a record with no key resolves to shard 0 -- so a 12-shard
/// stream is exercised as a single log, which is how every multi-shard
/// measurement before this one was really a single-shard one. When the shard
/// count is known the key names are chosen so they cover the shards evenly;
/// see [`spread_keys`].
///
/// With a duration, publishing stops at the deadline and the run then drains:
/// outstanding acks are awaited and every publisher calls `finish()` (flush,
/// FIN, read to EOF), so a record counted as published is one the broker
/// accepted. The drain is bounded by [`DRAIN_BOUND`], reported as `finish_ms`,
/// and excluded from the duration and throughput figures. Dropping the
/// connection at the deadline instead cancels publishes still queued at the
/// broker, which showed up as sent bytes above accepted bytes.
///
/// `in_flight` above 0 switches to acknowledged batches: each publisher keeps
/// up to that many `PerBatch` publishes unanswered on its connection, which is
/// what the broker's publish window allows, and the ack latency is reported.
/// On a durable stream with ack-on-commit this is the rate a client that waits
/// for durability gets, not the broker's enqueue rate.
pub(crate) async fn ingest(
    common: &Common,
    stream: &str,
    opts: &IngestOptions,
) -> Result<serde_json::Value> {
    let IngestOptions {
        in_flight,
        stamp_send_time: stamp,
        direct,
        rate,
        ..
    } = *opts;
    let use_cluster = !direct;
    let publishers = common.concurrency.max(1);
    let per = (common.total / publishers).max(1);
    let batch = common.batch.max(1);
    let payload_bytes = common.payload_bytes.max(if stamp { SEND_TIME } else { 1 });
    let pace = rate.map(|rate| pace_interval(rate, publishers, batch));

    // Readiness pre-flight on one connection, so a cold routing snapshot does
    // not land inside the measured window (same discipline as `pubsub`).
    let plan = {
        let pf = client(common, common.brokers[0]).await?;
        let publisher = pf.publisher().await?;
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut consecutive = 0;
        while consecutive < 50 {
            match publisher
                .publish(
                    &common.tenant,
                    &common.namespace,
                    stream,
                    vec![0u8; payload_bytes],
                    AckMode::PerMessage,
                )
                .await
            {
                Ok(_) => consecutive += 1,
                Err(_) if Instant::now() < deadline => {
                    consecutive = 0;
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(err) => return Err(err.context("cluster never became ready to ingest")),
            }
        }
        KeyPlan::learn(&pf, common, stream, opts).await
    };
    let plan = Arc::new(plan);

    // One cluster client for every publisher of this generator, so a shard's
    // owner is learned once and its connection is shared.
    let shared = if use_cluster {
        let client = Arc::new(cluster(common).await?);
        let dialled = Arc::new(std::sync::Mutex::new(Some(client.client().await.dialled())));
        Some((client, dialled))
    } else {
        None
    };

    // The client learns a shard's owner from an ack that names another broker,
    // so sends pipelined before that ack are forwarded. Learn every owner now,
    // so the measured window counts only steady-state forwards.
    let warmup_forwarded = match &shared {
        Some((cluster, _)) if in_flight > 0 => {
            Some(learn_owners(cluster, common, stream, &plan, payload_bytes).await?)
        }
        _ => None,
    };
    let forwarded_before = felix_client::publishes_forwarded();
    let started = start_instant(opts.start_at, "ingest");
    let deadline = opts.duration.map(|d| started + d);
    let mut tasks = Vec::new();
    for p in 0..publishers {
        let target = Target {
            tenant: common.tenant.clone(),
            namespace: common.namespace.clone(),
            stream: stream.to_string(),
        };
        let token = common.token.clone();
        let plan = Arc::clone(&plan);
        let brokers = common.brokers.clone();
        let shared = shared.clone();
        tasks.push(tokio::spawn(async move {
            // Each plain publisher owns a connection to a different broker in
            // round-robin, so the write load is spread across the fleet, not
            // funnelled through one ingress.
            let mut conn = match shared {
                Some((cluster, dialled)) => Conn {
                    sink: Sink::Cluster(cluster),
                    broker: 0,
                    generation: 0,
                    dialled,
                },
                None => {
                    let (index, publisher) =
                        connect_publisher(&brokers, p % brokers.len(), &target.tenant, &token)
                            .await?;
                    Conn {
                        sink: Sink::Single(publisher),
                        broker: index,
                        generation: 0,
                        dialled: Arc::default(),
                    }
                }
            };
            tokio::time::sleep_until(started.into()).await;
            let template = vec![0u8; payload_bytes];
            let mut tally = Tally::default();
            let mut batches = 0usize;
            // Records in acked sends not yet answered, which the deadline
            // cuts off if it arrives first.
            let mut outstanding = 0usize;
            let mut pending: JoinSet<Done> = JoinSet::new();
            let mut last_success = Instant::now();
            while match deadline {
                Some(deadline) => Instant::now() < deadline,
                None => tally.published < per,
            } {
                if let Some(pace) = pace {
                    // Scheduled from the start, so a slow ack is made up later.
                    let due = started + pace.mul_f64(batches as f64);
                    if until(deadline, tokio::time::sleep_until(due.into()))
                        .await
                        .is_none()
                    {
                        break;
                    }
                }
                let this = match deadline {
                    Some(_) => batch,
                    None => batch.min(per - tally.published),
                };
                // The key decides the shard, so cycling keys spreads the load
                // across logs instead of piling it on shard 0.
                let slot =
                    (!plan.names.is_empty()).then(|| (p * 1_000_003 + batches) % plan.names.len());
                let key = slot.map(|i| plan.names[i].clone());
                let shard = slot.map_or_else(|| plan.shard_of(None), |i| plan.shards[i]);
                batches += 1;
                if in_flight == 0 {
                    let send = send(
                        &conn.sink,
                        &target,
                        key,
                        &template,
                        this,
                        AckMode::None,
                        stamp,
                    );
                    // A send in progress at the deadline gets the drain bound
                    // to finish being written, so it is not half-counted.
                    match until(deadline.map(|d| d + DRAIN_BOUND), send).await {
                        Some(Ok(sent)) => {
                            tally.add_retries(sent);
                            tally.published += this;
                            tally.completed += this;
                            last_success = Instant::now();
                        }
                        Some(Err(err)) => {
                            tally.failed(this, &err);
                            let failed = failure(&err, conn.generation);
                            conn.recover(
                                &failed,
                                &brokers,
                                &target,
                                &token,
                                &mut tally,
                                last_success,
                            )
                            .await?;
                        }
                        None => {
                            tally.cut_off += this;
                            break;
                        }
                    }
                    continue;
                }
                if pending.len() >= in_flight {
                    match until(deadline, pending.join_next()).await {
                        Some(done) => {
                            let done = done.expect("pending").context("ingest send task")?;
                            outstanding -= done.records;
                            if let Err(failed) = settle(&mut tally, done, &mut last_success) {
                                conn.recover(
                                    &failed,
                                    &brokers,
                                    &target,
                                    &token,
                                    &mut tally,
                                    last_success,
                                )
                                .await?;
                            }
                        }
                        None => break,
                    }
                }
                tally.published += this;
                outstanding += this;
                let (sink, target, template) =
                    (conn.sink.clone(), target.clone(), template.clone());
                let generation = conn.generation;
                pending.spawn(async move {
                    let started = Instant::now();
                    let result = send(
                        &sink,
                        &target,
                        key,
                        &template,
                        this,
                        AckMode::PerBatch,
                        stamp,
                    )
                    .await;
                    Done {
                        result,
                        took: started.elapsed(),
                        records: this,
                        shard,
                        generation,
                    }
                });
            }
            tally.stopped = Some(Instant::now());
            let drain_until = Instant::now() + DRAIN_BOUND;
            loop {
                match until(Some(drain_until), pending.join_next()).await {
                    Some(Some(done)) => {
                        let done = done.context("ingest send task")?;
                        outstanding -= done.records;
                        let records = done.records;
                        if settle(&mut tally, done, &mut last_success).is_ok() {
                            tally.drained_acks += records;
                        }
                    }
                    Some(None) => break,
                    None => {
                        // The broker did not answer within the bound. These
                        // were written but are unconfirmed, so they leave
                        // `published` and show up as cut off.
                        pending.abort_all();
                        tally.published -= outstanding;
                        tally.cut_off += outstanding;
                        break;
                    }
                }
            }
            if let Sink::Single(publisher) = &conn.sink
                && let Err(err) = publisher.finish().await
            {
                eprintln!("ingest: finishing a publisher: {err:#}");
                tally.finish_failed += 1;
            }
            Ok::<Tally, anyhow::Error>(tally)
        }));
    }

    let mut total = Tally::default();
    for task in tasks {
        let t = task.await.context("publisher task")??;
        total.merge(t);
    }
    if let Some((shared, _)) = &shared {
        // Fire-and-forget sends return once queued; finishing waits for them
        // to be written and the broker to close the stream.
        if let Err(err) = shared.finish().await {
            eprintln!("ingest: finishing the cluster client: {err:#}");
            total.finish_failed += 1;
        }
    }
    let finished = Instant::now();
    // The steady-state window ends when the last publisher stopped issuing.
    let stopped = total.stopped.unwrap_or(finished);
    let Tally {
        published,
        completed,
        acked,
        cut_off,
        retries,
        retry_reasons,
        failed_sends,
        failed_reasons,
        first_failed,
        reconnects,
        per_shard,
        acked_sends,
        drained_acks,
        finish_failed,
        stopped: _,
        samples: mut acks,
    } = total;
    let secs = stopped.saturating_duration_since(started).as_secs_f64();
    let finish_ms = finished.saturating_duration_since(stopped).as_secs_f64() * 1000.0;
    let msg_s = published as f64 / secs;
    let mb_s = msg_s * payload_bytes as f64 / 1_000_000.0;
    // Fire-and-forget has no acked count: a completed send there is one the
    // client wrote, which says nothing about what the broker appended.
    let acked_records = (in_flight > 0).then_some(acked);
    let acked_msg_s = acked_records.map(|n| n.saturating_sub(drained_acks) as f64 / secs);
    report!(
        common,
        "ingest: publishers = {publishers}, in_flight = {in_flight}, cluster = {use_cluster}, published = {published} in {secs:.1} s, {msg_s:.0} msg/s, {mb_s:.1} MB/s, publish_retries = {retries}, cut_off = {cut_off}, failed_sends = {failed_sends}, reconnects = {reconnects}, finish = {finish_ms:.0} ms"
    );
    if !failed_reasons.is_empty() {
        report!(common, "  failed sends by kind: {failed_reasons:?}");
    }
    match acked_msg_s {
        Some(rate) => report!(common, "  acked = {acked} ({rate:.0} msg/s)"),
        None => report!(
            common,
            "  fire-and-forget: published counts sends written, not records appended"
        ),
    }
    let ack = (!acks.is_empty()).then(|| acks.percentiles());
    if let Some(ack) = ack {
        report!(
            common,
            "  batch ack: p50 = {}, p99 = {}, p999 = {}, max = {}",
            fmt_us(ack.p50_us),
            fmt_us(ack.p99_us),
            fmt_us(ack.p999_us),
            fmt_us(ack.max_us)
        );
    }
    // The client counts a send as forwarded when its ack names another broker
    // as the shard's owner (`felix_client::publishes_forwarded`). A send that
    // asks for no ack gets no such answer, so fire-and-forget cannot be
    // counted from here; use the brokers' own forward counters for that.
    let forwarded_sends = (in_flight > 0)
        .then(|| felix_client::publishes_forwarded().saturating_sub(forwarded_before));
    let forwarded_share = forwarded_sends
        .filter(|_| acked_sends > 0)
        .map(|n| n as f64 / acked_sends as f64);
    let per_shard_acked: BTreeMap<String, usize> = per_shard
        .iter()
        .map(|(shard, n)| (shard.to_string(), *n))
        .collect();
    Ok(serde_json::json!({
        "scenario": "ingest",
        "environment": common.environment,
        "stream": stream,
        "publishers": publishers,
        "batch": batch,
        "payload_bytes": payload_bytes,
        "published": published,
        "completed_records": completed,
        "acked_records": acked_records,
        "acked_throughput_msg_s": acked_msg_s,
        "acked_throughput_mb_s": acked_msg_s.map(|r| r * payload_bytes as f64 / 1_000_000.0),
        "cut_off_records": cut_off,
        "publish_retries": retries,
        "publish_retry_reasons": retry_reasons,
        "failed_sends": failed_sends,
        "failed_send_reasons": failed_reasons,
        "first_failed_send_ms": first_failed
            .map(|at| at.saturating_duration_since(started).as_secs_f64() * 1000.0),
        "reconnects": reconnects,
        "per_shard_acked": per_shard_acked,
        "acked_sends": acked_sends,
        "forwarded_sends": forwarded_sends,
        "warmup_forwarded_sends": warmup_forwarded,
        "forwarded_share": forwarded_share,
        "cluster": use_cluster,
        "throughput_msg_s": msg_s,
        "throughput_mb_s": mb_s,
        "per_publisher_msg_s": msg_s / publishers as f64,
        "in_flight": in_flight,
        "target_rate_msg_s": rate,
        "stamp_send_time": stamp,
        "duration_s": secs,
        "finish_ms": finish_ms,
        "finish_failed": finish_failed,
        "batch_ack_latency_us": ack.map(|p| serde_json::json!({
            "p50": p.p50_us, "p99": p.p99_us, "p999": p.p999_us, "max": p.max_us,
        })),
    }))
}

/// Most acked publishes spent learning one shard's owner before giving up.
const WARMUP_TRIES: usize = 20;

/// One key per distinct shard of the plan; unkeyed records all go to one shard.
fn warmup_keys(plan: &KeyPlan) -> Vec<Option<String>> {
    if plan.names.is_empty() {
        return vec![None];
    }
    let mut seen = std::collections::BTreeSet::new();
    plan.names
        .iter()
        .zip(&plan.shards)
        .filter(|(_, shard)| seen.insert(**shard))
        .map(|(name, _)| Some(name.clone()))
        .collect()
}

/// Sends acked publishes through the cluster client, one shard at a time,
/// until a shard's ack no longer names another broker as its owner. Returns the
/// forwards this took, which stay out of the measured window.
async fn learn_owners(
    cluster: &Arc<Client>,
    common: &Common,
    stream: &str,
    plan: &KeyPlan,
    payload_bytes: usize,
) -> Result<u64> {
    let target = Target {
        tenant: common.tenant.clone(),
        namespace: common.namespace.clone(),
        stream: stream.to_string(),
    };
    let sink = Sink::Cluster(Arc::clone(cluster));
    let template = vec![0u8; payload_bytes];
    let before = felix_client::publishes_forwarded();
    for key in warmup_keys(plan) {
        let mut settled = false;
        for _ in 0..WARMUP_TRIES {
            let seen = felix_client::publishes_forwarded();
            send(
                &sink,
                &target,
                key.clone(),
                &template,
                1,
                AckMode::PerBatch,
                false,
            )
            .await
            .context("ingest warm-up publish")?;
            if felix_client::publishes_forwarded() == seen {
                settled = true;
                break;
            }
        }
        if !settled {
            anyhow::bail!(
                "ingest warm-up: key {key:?} was still forwarded after {WARMUP_TRIES} acked publishes, so its shard's owner is not being learned"
            );
        }
    }
    Ok(felix_client::publishes_forwarded().saturating_sub(before))
}

/// Where a publisher's sends go.
#[derive(Clone)]
enum Sink {
    /// One connection to one broker; a batch for a shard it does not lead is
    /// forwarded.
    Single(Publisher),
    /// The generator's shared cluster client, which sends each shard's records
    /// to the shard's owner.
    Cluster(Arc<Client>),
}

/// What an acknowledged or queued send came back with.
struct Sent {
    retries: u64,
    /// Each retried refusal's [`retry_reason`], counted.
    reasons: BTreeMap<String, u64>,
}

/// One acked send's result, with what is needed to tally it.
struct Done {
    result: Result<Sent>,
    took: Duration,
    records: usize,
    shard: u32,
    generation: u64,
}

/// A send that failed, and what it says about the connection.
struct Failure {
    /// The connection broke or timed out. A coded refusal from a broker
    /// (stale width, stream not found, overloaded) is not that: the
    /// connection is fine, and replacing it would fix nothing.
    transport: bool,
    /// The connection generation the send ran on, so many in-flight sends
    /// failing together replace the connection once.
    generation: u64,
}

fn failure(err: &anyhow::Error, generation: u64) -> Failure {
    Failure {
        transport: err.downcast_ref::<felix_client::BrokerError>().is_none(),
        generation,
    }
}

/// Tally an acked send. `Err` says what failed; the records are already
/// counted as failed.
fn settle(tally: &mut Tally, done: Done, last_success: &mut Instant) -> Result<(), Failure> {
    match done.result {
        Ok(sent) => {
            tally.acked_one(sent, done.took, done.records, done.shard);
            *last_success = Instant::now();
            Ok(())
        }
        Err(err) => {
            tally.failed(done.records, &err);
            Err(failure(&err, done.generation))
        }
    }
}

/// How long a publisher keeps trying to get a connection back before it
/// gives up and fails the run. One broker dying must not end a run; every
/// broker being gone for this long is not a failover.
const RECONNECT_BUDGET: Duration = Duration::from_secs(30);

/// Try `brokers` in order, starting after `failed`, until one connects or
/// `budget` runs out. Returns the index that connected and what it gave.
async fn reconnect_with<T, F, Fut>(
    brokers: &[SocketAddr],
    failed: usize,
    budget: Duration,
    pause: Duration,
    mut connect: F,
) -> Result<(usize, T)>
where
    F: FnMut(SocketAddr) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let until = Instant::now() + budget;
    let mut next = failed;
    loop {
        next = (next + 1) % brokers.len();
        match connect(brokers[next]).await {
            Ok(connected) => return Ok((next, connected)),
            Err(err) if Instant::now() >= until => {
                return Err(
                    err.context(format!("no broker accepted a connection within {budget:?}"))
                );
            }
            Err(_) => tokio::time::sleep(pause).await,
        }
    }
}

/// Connect a plain publisher, starting at `first` and moving on to the next
/// broker if it does not answer.
async fn connect_publisher(
    brokers: &[SocketAddr],
    first: usize,
    tenant: &str,
    token: &str,
) -> Result<(usize, Publisher)> {
    let failed = (first + brokers.len() - 1) % brokers.len();
    reconnect_with(
        brokers,
        failed,
        RECONNECT_BUDGET,
        Duration::from_millis(200),
        |addr| async move {
            let config = crate::tls::client_config(tenant, token)?;
            let client = Connection::connect(addr, "localhost", config)
                .await
                .with_context(|| format!("connect to {addr}"))?;
            client.publisher().await
        },
    )
    .await
}

/// A publisher's sink and the state to replace it.
struct Conn {
    sink: Sink,
    /// Index in the broker list of the broker a plain publisher is on.
    broker: usize,
    /// Bumped each time the connection is replaced.
    generation: u64,
    /// The broker the shared cluster client last dialled, to notice it moved.
    dialled: Arc<std::sync::Mutex<Option<SocketAddr>>>,
}

impl Conn {
    /// Get a working sink back after `failed`, giving up only when nothing
    /// has succeeded for [`RECONNECT_BUDGET`] in total. A cluster client
    /// reconnects by itself, so that is only observed; a plain publisher
    /// moves to the next broker, once per broken connection.
    async fn recover(
        &mut self,
        failed: &Failure,
        brokers: &[SocketAddr],
        target: &Target,
        token: &str,
        tally: &mut Tally,
        last_success: Instant,
    ) -> Result<()> {
        let left = RECONNECT_BUDGET.saturating_sub(last_success.elapsed());
        if left.is_zero() {
            anyhow::bail!("no publish succeeded for {RECONNECT_BUDGET:?}");
        }
        // Not the connection's fault; a pause keeps a refusing broker from
        // being hammered.
        if !failed.transport {
            tokio::time::sleep(Duration::from_millis(20)).await;
            return Ok(());
        }
        match &self.sink {
            Sink::Cluster(cluster) => {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let now = cluster.client().await.dialled();
                let mut last = self.dialled.lock().unwrap();
                if last.replace(now).is_some_and(|before| before != now) {
                    tally.reconnects += 1;
                }
            }
            Sink::Single(_) if failed.generation != self.generation => {}
            Sink::Single(_) => {
                let (index, publisher) = reconnect_with(
                    brokers,
                    self.broker,
                    left,
                    Duration::from_millis(200),
                    |addr| async move {
                        let config = crate::tls::client_config(&target.tenant, token)?;
                        let client = Connection::connect(addr, "localhost", config).await?;
                        client.publisher().await
                    },
                )
                .await?;
                self.broker = index;
                self.sink = Sink::Single(publisher);
                self.generation += 1;
                tally.reconnects += 1;
            }
        }
        Ok(())
    }
}

/// Publish a batch of `count` copies of `template`, retrying the transient
/// refusals [`is_retriable_transient`] names. With `stamp`, each attempt
/// carries the time it was sent, not the time the first attempt was.
async fn send(
    sink: &Sink,
    target: &Target,
    key: Option<String>,
    template: &[u8],
    count: usize,
    ack: AckMode,
    stamp: bool,
) -> Result<Sent> {
    let mut retries = 0u64;
    let mut reasons = BTreeMap::new();
    let opening = Instant::now();
    loop {
        let payloads: Vec<Vec<u8>> = std::iter::repeat_with(|| {
            let mut body = template.to_vec();
            if stamp {
                stamp_send_time(&mut body);
            }
            body
        })
        .take(count)
        .collect();
        let key = key
            .as_ref()
            .map(|key| bytes::Bytes::from(key.clone().into_bytes()));
        let result = match (sink, key) {
            (Sink::Single(publisher), Some(key)) => {
                publisher
                    .publish_batch_keyed(
                        &target.tenant,
                        &target.namespace,
                        &target.stream,
                        key,
                        payloads,
                        ack,
                    )
                    .await
            }
            (Sink::Single(publisher), None) => {
                publisher
                    .publish_batch(
                        &target.tenant,
                        &target.namespace,
                        &target.stream,
                        payloads,
                        ack,
                    )
                    .await
            }
            // A single record keeps the per-record call, so batch 1 measures
            // what an application publishing one record at a time gets.
            (Sink::Cluster(cluster), Some(key)) if count == 1 => {
                let payload = payloads.into_iter().next().expect("one payload");
                cluster
                    .publish_keyed(
                        &target.tenant,
                        &target.namespace,
                        &target.stream,
                        payload,
                        key,
                        ack,
                    )
                    .await
            }
            (Sink::Cluster(cluster), Some(key)) => {
                cluster
                    .publish_batch_keyed(
                        &target.tenant,
                        &target.namespace,
                        &target.stream,
                        key,
                        payloads,
                        ack,
                    )
                    .await
            }
            (Sink::Cluster(cluster), None) => {
                cluster
                    .publish_batch(
                        &target.tenant,
                        &target.namespace,
                        &target.stream,
                        payloads,
                        ack,
                    )
                    .await
            }
        };
        match result {
            Ok(_) => return Ok(Sent { retries, reasons }),
            Err(err) if is_retriable_transient(&err) => {
                retries += 1;
                *reasons.entry(retry_reason(&err)).or_default() += 1;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            // A shard still opening refused before it applied anything, so
            // sending again cannot duplicate. Bounded: a shard that stays
            // closed is a failure to report, not to wait out.
            Err(err) if is_still_opening(&err) && opening.elapsed() < OPENING_RETRY_BUDGET => {
                retries += 1;
                *reasons.entry(retry_reason(&err)).or_default() += 1;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(err) => return Err(err.context("ingest publish")),
        }
    }
}

/// How long `send` keeps retrying a refusal that says the shard is still
/// opening.
const OPENING_RETRY_BUDGET: Duration = Duration::from_secs(10);

/// The broker's refusal of a publish to a shard it is still opening. A client
/// without error codes gets only the text, so it matches too. It is raised
/// before the publish is applied.
fn is_still_opening(err: &anyhow::Error) -> bool {
    match err.downcast_ref::<felix_client::BrokerError>() {
        Some(broker) => {
            broker.code == felix_wire::ErrorCode::ShardUnavailable
                && broker.reason() == Some(felix_wire::shard_unavailable_reason::NOT_READY)
        }
        None => format!("{err:#}").contains("still opening the shard"),
    }
}

/// What a failed send was, short enough to group: a broker's code and reason,
/// or the first words of an error the client raised itself.
fn failure_kind(err: &anyhow::Error) -> String {
    match err.downcast_ref::<felix_client::BrokerError>() {
        Some(broker) => match broker.reason() {
            Some(reason) => format!("{:?}/{reason}", broker.code),
            None => format!("{:?}", broker.code),
        },
        None if is_still_opening(err) => "untyped/not_ready".to_string(),
        None => {
            let text = format!("{err:#}");
            let head: String = text.chars().take(80).collect();
            format!("other: {head}")
        }
    }
}

/// A retried refusal, as its code and the broker's message, or the client's
/// error text when no broker answered.
fn retry_reason(err: &anyhow::Error) -> String {
    match err.downcast_ref::<felix_client::BrokerError>() {
        Some(broker) => format!("{:?}: {}", broker.code, broker.message),
        None => format!("{err:#}"),
    }
}

impl Tally {
    fn failed(&mut self, records: usize, err: &anyhow::Error) {
        self.failed_sends += records;
        *self.failed_reasons.entry(failure_kind(err)).or_default() += records;
        self.first_failed.get_or_insert_with(Instant::now);
    }

    fn add_retries(&mut self, sent: Sent) {
        self.retries += sent.retries;
        for (reason, n) in sent.reasons {
            *self.retry_reasons.entry(reason).or_default() += n;
        }
    }

    fn acked_one(&mut self, sent: Sent, took: Duration, records: usize, shard: u32) {
        self.add_retries(sent);
        self.completed += records;
        self.acked += records;
        *self.per_shard.entry(shard).or_default() += records;
        self.acked_sends += 1;
        self.samples.record(took);
    }

    fn merge(&mut self, other: Tally) {
        self.published += other.published;
        self.completed += other.completed;
        self.acked += other.acked;
        self.cut_off += other.cut_off;
        self.retries += other.retries;
        for (reason, n) in other.retry_reasons {
            *self.retry_reasons.entry(reason).or_default() += n;
        }
        self.failed_sends += other.failed_sends;
        for (kind, n) in other.failed_reasons {
            *self.failed_reasons.entry(kind).or_default() += n;
        }
        self.first_failed = match (self.first_failed, other.first_failed) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        self.reconnects += other.reconnects;
        for (shard, n) in other.per_shard {
            *self.per_shard.entry(shard).or_default() += n;
        }
        self.acked_sends += other.acked_sends;
        self.drained_acks += other.drained_acks;
        self.finish_failed += other.finish_failed;
        self.stopped = self.stopped.max(other.stopped);
        self.samples.merge(other.samples);
    }
}

/// Run `f` to completion, or until `deadline`. `None` means the deadline won.
async fn until<F: Future>(deadline: Option<Instant>, f: F) -> Option<F::Output> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline.into(), f).await.ok(),
        None => Some(f.await),
    }
}

/// The routing keys an ingest run cycles through, and the shard each lands on.
struct KeyPlan {
    names: Vec<String>,
    /// `shards[i]` is the shard `names[i]` routes to.
    shards: Vec<u32>,
    count: u32,
    routing: ShardRouting,
}

impl KeyPlan {
    fn shard_of(&self, key: Option<&str>) -> u32 {
        shard_for_routing(self.routing, self.count, key.map(str::as_bytes))
    }

    /// Spread across the stream's shards when the shard count is known, else
    /// `k0..k{n}` on what is assumed to be one shard.
    async fn learn(
        client: &Connection,
        common: &Common,
        stream: &str,
        opts: &IngestOptions,
    ) -> Self {
        let (names, count, routing) = key_names(client, common, stream, opts).await;
        let mut plan = Self {
            names,
            shards: Vec::new(),
            count: count.max(1),
            routing,
        };
        plan.shards = plan
            .names
            .iter()
            .map(|name| plan.shard_of(Some(name)))
            .collect();
        plan
    }
}

/// The routing key names an ingest run cycles through. Spread across the
/// stream's shards when the shard count is known, else `k0..k{n}`.
async fn key_names(
    client: &Connection,
    common: &Common,
    stream: &str,
    opts: &IngestOptions,
) -> (Vec<String>, u32, ShardRouting) {
    if opts.keys == 0 {
        return (
            Vec::new(),
            opts.shards.unwrap_or(1),
            ShardRouting::default(),
        );
    }
    let learned = if client.supports_stream_shards() {
        client
            .stream_routing(&common.tenant, &common.namespace, stream)
            .await
            .ok()
    } else {
        None
    };
    if let (Some(given), Some((asked, _))) = (opts.shards, learned)
        && given != asked
    {
        eprintln!(
            "ingest: --shards {given}, but the broker says {stream} has {asked}; using {given}"
        );
    }
    let routing = learned.map(|(_, r)| r).unwrap_or_default();
    match opts.shards.or(learned.map(|(s, _)| s)) {
        Some(shards) if shards > 1 => (spread_keys(opts.keys, shards, routing), shards, routing),
        _ => (
            (0..opts.keys).map(|i| format!("k{i}")).collect(),
            1,
            routing,
        ),
    }
}

/// `keys` key names that land on the shards as evenly as possible: every
/// shard gets one before any gets two, and fewer keys than shards land on
/// distinct shards. Found by trying `k0, k1, ...` against the stream's own
/// routing, since sequential names hash unevenly: 12 of them on 12 shards
/// reach only 8. Returned round-robin by shard, so consecutive keys hit
/// different shards.
pub(crate) fn spread_keys(keys: usize, shards: u32, routing: ShardRouting) -> Vec<String> {
    let n = shards as usize;
    let want = |shard: usize| keys / n + usize::from(shard < keys % n);
    let mut by_shard: Vec<Vec<String>> = vec![Vec::new(); n];
    let mut found = 0;
    let mut candidate = 0u64;
    while found < keys {
        let name = format!("k{candidate}");
        let shard = shard_for_routing(routing, shards, Some(name.as_bytes())) as usize;
        if by_shard[shard].len() < want(shard) {
            by_shard[shard].push(name);
            found += 1;
        }
        candidate += 1;
    }
    let rounds = keys.div_ceil(n);
    (0..rounds)
        .flat_map(|round| by_shard.iter().filter_map(move |names| names.get(round)))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests;
