//! A consumer group draining a stream.
//!
//! The perf gate copies this file into the v0.7.3 load generator
//! (`scripts/ci/gate-baseline-queue.sh`), so it calls only client methods that
//! release has.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use felix_client::Client;
use felix_wire::AckMode;
use tokio::task::JoinSet;

use super::connect::cluster;
use super::framing::{payload, read_header};
use super::{Common, is_retriable_transient};
use crate::stats::{Samples, fmt_us, report};

const GROUP: &str = "perf-cg";
/// Acks one consumer keeps outstanding while it finishes a batch.
const ACK_WINDOW: usize = 64;
/// A consumer stops after this many empty polls in a row.
const IDLE_POLLS: u32 = 5;
const POLL_WAIT: Duration = Duration::from_secs(1);

/// The queue scenario's settings.
#[derive(Clone, Debug)]
pub struct QueueOptions {
    /// Most records one poll asks for.
    pub poll_batch: u32,
    /// Consumers on each shard, each with its own connection.
    pub consumers: usize,
    /// The stream's shard count. Records are spread over the shards in turn.
    pub shards: u32,
}

impl Default for QueueOptions {
    fn default() -> Self {
        Self {
            poll_batch: 512,
            consumers: 1,
            shards: 1,
        }
    }
}

/// Queue semantics: a consumer group draining a stream. Publish `warmup+total`
/// records into `stream` (acked, so all of it is in the log before the drain),
/// then drain them through one group: every consumer polls up to `poll_batch`
/// records and acks each one, `ACK_WINDOW` acks at a time.
///
/// One poll and the acks of everything it returned make a cycle. Its time,
/// from sending the poll to the last ack's answer, is the poll-to-ack latency.
/// The first `warmup` acked records are discarded, so `acked_throughput_msg_s`
/// counts the records acked after them over the time that took. Enqueue to
/// delivery is also measured, from the record header's publish timestamp.
/// Redeliveries (`attempts > 1`) are counted, not hidden.
pub(crate) async fn queue(
    common: &Common,
    stream: &str,
    options: &QueueOptions,
) -> Result<serde_json::Value> {
    if options.poll_batch == 0 || options.consumers == 0 || options.shards == 0 {
        bail!("queue: --poll-batch, --consumers and --shards must be at least 1");
    }
    let epoch = Instant::now();
    let expected = (common.warmup + common.total) as u64;
    let client = Arc::new(cluster(common).await?);

    // The group does not exist yet. The first poll creates it at offset 0,
    // which needs only group.consume.
    enqueue(common, &client, stream, options, expected, epoch).await?;

    let drain = Arc::new(Drain {
        expected,
        warmup: common.warmup as u64,
        epoch,
        acked: AtomicU64::new(0),
        seen: Mutex::new(Seen::default()),
    });
    let mut consumers = JoinSet::new();
    let mut clients = Vec::new();
    for _ in 0..options.shards as usize * options.consumers {
        // Its own connection, as a separate consumer process would have.
        clients.push(Arc::new(cluster(common).await?));
    }
    let started = Instant::now();
    for (i, consumer) in clients.into_iter().enumerate() {
        let scope = Scope::new(common, stream, (i / options.consumers) as u32);
        let drain = drain.clone();
        let poll_batch = options.poll_batch;
        consumers.spawn(async move { consume(consumer, scope, poll_batch, drain).await });
    }
    let mut cycles = Vec::new();
    let mut delivery = Samples::with_capacity(common.total);
    let (mut redeliveries, mut ack_failures, mut foreign, mut duplicates) =
        (0u64, 0u64, 0u64, 0u64);
    while let Some(joined) = consumers.join_next().await {
        let report = joined.context("queue consumer panicked")??;
        cycles.extend(report.cycles);
        delivery.merge(report.delivery);
        redeliveries += report.redeliveries;
        ack_failures += report.ack_failures;
        foreign += report.foreign;
        duplicates += report.duplicates;
    }
    let delivered = drain.seen.lock().expect("seen").seqs.len() as u64;
    let acked = drain.acked.load(Ordering::Relaxed);
    let drained_at = cycles.iter().map(|c| c.end).max().unwrap_or(started);
    let drain_secs = drained_at.duration_since(started).as_secs_f64();
    let drain_throughput = if drain_secs > 0.0 {
        delivered as f64 / drain_secs
    } else {
        0.0
    };
    let mut measured = measure(started, &mut cycles, drain.warmup);

    let mut committed = Vec::new();
    let mut tails = Vec::new();
    let mut in_flight = 0u64;
    for shard in 0..options.shards {
        let info = client
            .group_describe(&common.tenant, &common.namespace, stream, shard, GROUP)
            .await
            .with_context(|| format!("describe {GROUP} on shard {shard}"))?;
        committed.push(info.committed);
        tails.push(info.tail);
        in_flight += info.in_flight;
    }

    let d = delivery.percentiles();
    let a = measured.poll_ack.percentiles();
    let (po, ao) = (
        measured.poll_only.percentiles(),
        measured.ack_only.percentiles(),
    );
    report!(
        common,
        "queue drain: delivered = {delivered}/{expected}, redeliveries = {redeliveries}, p50 = {}, p99 = {}, p999 = {}, throughput = {drain_throughput:.1} msg/s",
        fmt_us(d.p50_us),
        fmt_us(d.p99_us),
        fmt_us(d.p999_us),
    );
    report!(
        common,
        "queue acks: acked = {acked}/{expected}, ack failures = {ack_failures}, poll batch = {}, consumers = {} x {} shard(s), poll to ack p50 = {}, p99 = {}, acked = {:.1} msg/s",
        options.poll_batch,
        options.consumers,
        options.shards,
        fmt_us(a.p50_us),
        fmt_us(a.p99_us),
        measured.throughput,
    );
    report!(
        common,
        "queue phases: poll p50 = {}, p99 = {}; acks after it p50 = {}, p99 = {}",
        fmt_us(po.p50_us),
        fmt_us(po.p99_us),
        fmt_us(ao.p50_us),
        fmt_us(ao.p99_us),
    );
    Ok(serde_json::json!({
        "scenario": "queue",
        "environment": common.environment,
        "stream": stream,
        "group": GROUP,
        "payload_bytes": common.payload_bytes,
        "published": expected,
        "delivered": delivered,
        "redeliveries": redeliveries,
        "drain_throughput_msg_s": drain_throughput,
        "delivery_latency_us": { "p50": d.p50_us, "p99": d.p99_us, "p999": d.p999_us, "max": d.max_us },
        "poll_batch": options.poll_batch,
        "consumers": options.consumers,
        "shards": options.shards,
        "acked": acked,
        "ack_failures": ack_failures,
        "foreign_records": foreign,
        "duplicate_records": duplicates,
        "polls": measured.polls,
        "acked_throughput_msg_s": measured.throughput,
        "poll_ack_latency_us": { "p50": a.p50_us, "p99": a.p99_us, "p999": a.p999_us, "max": a.max_us },
        "poll_phase_us": { "p50": po.p50_us, "p99": po.p99_us },
        "ack_phase_us": { "p50": ao.p50_us, "p99": ao.p99_us },
        "group_committed": committed,
        "group_tail": tails,
        "group_in_flight": in_flight,
    }))
}

/// What the consumers share: the records already delivered, so a redelivery
/// is not counted twice, and how many were acked.
struct Drain {
    expected: u64,
    warmup: u64,
    epoch: Instant,
    acked: AtomicU64,
    seen: Mutex<Seen>,
}

/// What the consumers were handed so far.
#[derive(Default)]
struct Seen {
    /// (shard, offset) of everything handed out.
    offsets: HashSet<(u32, u64)>,
    /// Sequence numbers of the records this run published.
    seqs: HashSet<u64>,
}

/// Where a consumer reads, owned so its ack tasks can hold it.
#[derive(Clone)]
struct Scope {
    tenant: Arc<str>,
    namespace: Arc<str>,
    stream: Arc<str>,
    shard: u32,
}

impl Scope {
    fn new(common: &Common, stream: &str, shard: u32) -> Self {
        Self {
            tenant: common.tenant.as_str().into(),
            namespace: common.namespace.as_str().into(),
            stream: stream.into(),
            shard,
        }
    }
}

/// One poll and the acks of what it returned.
#[derive(Clone, Copy, Debug)]
struct Cycle {
    end: Instant,
    took: Duration,
    /// The poll's own answer time, the first part of `took`.
    polled: Duration,
    /// Records this cycle was the first to ack.
    acked: u64,
}

#[derive(Default)]
struct ConsumerReport {
    cycles: Vec<Cycle>,
    delivery: Samples,
    redeliveries: u64,
    ack_failures: u64,
    /// Offsets handed out that hold no record this run published.
    foreign: u64,
    /// Records handed out a second time at another offset.
    duplicates: u64,
}

async fn consume(
    client: Arc<Client>,
    scope: Scope,
    poll_batch: u32,
    drain: Arc<Drain>,
) -> Result<ConsumerReport> {
    let mut report = ConsumerReport::default();
    let mut idle = 0;
    while drain.acked.load(Ordering::Relaxed) < drain.expected {
        let began = Instant::now();
        let records = match client
            .group_poll_wait(
                &scope.tenant,
                &scope.namespace,
                &scope.stream,
                scope.shard,
                GROUP,
                poll_batch,
                POLL_WAIT,
            )
            .await
        {
            Ok(records) => records,
            // A leader without its first committed mark refuses a new group's
            // first poll; it is not a cycle.
            Err(err) if is_retriable_transient(&err) => {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
            Err(err) => {
                return Err(err.context(format!("group poll on shard {}", scope.shard)));
            }
        };
        if records.is_empty() {
            idle += 1;
            if idle >= IDLE_POLLS {
                break;
            }
            continue;
        }
        idle = 0;
        let mut fresh = HashSet::with_capacity(records.len());
        {
            let mut seen = drain.seen.lock().expect("seen");
            for rec in &records {
                if rec.attempts > 1 {
                    report.redeliveries += 1;
                }
                if !seen.offsets.insert((scope.shard, rec.offset)) {
                    continue;
                }
                // Only a record this run published, seen for the first time,
                // counts toward the drain. Anything else is reported.
                let header = read_header(&rec.payload).filter(|(seq, _)| *seq < drain.expected);
                let Some((seq, t0)) = header else {
                    report.foreign += 1;
                    if report.foreign == 1 {
                        eprintln!(
                            "queue: shard {} handed out offset {} ({} bytes, attempts {}) that this run did not publish: {:02x?}",
                            scope.shard,
                            rec.offset,
                            rec.payload.len(),
                            rec.attempts,
                            &rec.payload[..rec.payload.len().min(32)]
                        );
                    }
                    continue;
                };
                if !seen.seqs.insert(seq) {
                    report.duplicates += 1;
                    if report.duplicates == 1 {
                        eprintln!(
                            "queue: shard {} handed out record {seq} again at offset {}",
                            scope.shard, rec.offset
                        );
                    }
                    continue;
                }
                fresh.insert(rec.offset);
                if seq >= drain.warmup {
                    let now = drain.epoch.elapsed().as_nanos() as u64;
                    report
                        .delivery
                        .record(Duration::from_nanos(now.saturating_sub(t0)));
                }
            }
        }

        let polled = began.elapsed();
        let mut acks = JoinSet::new();
        let mut acked = 0u64;
        for rec in &records {
            if acks.len() >= ACK_WINDOW {
                settle(&mut acks, &mut fresh, &mut acked, &mut report).await?;
            }
            let (client, scope, offset) = (client.clone(), scope.clone(), rec.offset);
            acks.spawn(async move {
                let result = client
                    .group_ack(
                        &scope.tenant,
                        &scope.namespace,
                        &scope.stream,
                        scope.shard,
                        GROUP,
                        offset,
                    )
                    .await;
                (offset, result)
            });
        }
        while !acks.is_empty() {
            settle(&mut acks, &mut fresh, &mut acked, &mut report).await?;
        }
        let end = Instant::now();
        drain.acked.fetch_add(acked, Ordering::Relaxed);
        report.cycles.push(Cycle {
            end,
            took: end.duration_since(began),
            polled,
            acked,
        });
    }
    Ok(report)
}

/// Wait for one ack. A refused ack is counted and its record left to come
/// back: the drain ends only once every record was acked.
async fn settle(
    acks: &mut JoinSet<(u64, Result<()>)>,
    fresh: &mut HashSet<u64>,
    acked: &mut u64,
    report: &mut ConsumerReport,
) -> Result<()> {
    let Some(joined) = acks.join_next().await else {
        return Ok(());
    };
    let (offset, result) = joined.context("group ack task panicked")?;
    match result {
        Ok(()) => {
            if fresh.remove(&offset) {
                *acked += 1;
            }
        }
        Err(err) => {
            if report.ack_failures == 0 {
                eprintln!("queue: group ack of offset {offset} failed: {err:#}");
            }
            report.ack_failures += 1;
        }
    }
    Ok(())
}

/// The measured part of a drain.
struct Measured {
    /// Records acked after the warmup, per second.
    throughput: f64,
    /// Cycles that ended after the warmup.
    polls: u64,
    poll_ack: Samples,
    /// The poll alone, and the acks after it, of the same cycles.
    poll_only: Samples,
    ack_only: Samples,
}

/// Split the cycles at the one that took the acked count to `warmup`. The
/// cycles after it are the measurement: their acks over the time from its end
/// to the last one's.
fn measure(started: Instant, cycles: &mut [Cycle], warmup: u64) -> Measured {
    cycles.sort_by_key(|c| c.end);
    let mut warm_at = started;
    let mut rest: &[Cycle] = cycles;
    if warmup > 0 {
        rest = &[];
        let mut acked = 0;
        for (i, cycle) in cycles.iter().enumerate() {
            acked += cycle.acked;
            if acked >= warmup {
                warm_at = cycle.end;
                rest = &cycles[i + 1..];
                break;
            }
        }
    }
    let mut poll_ack = Samples::with_capacity(rest.len());
    let mut poll_only = Samples::with_capacity(rest.len());
    let mut ack_only = Samples::with_capacity(rest.len());
    let mut acked = 0;
    for cycle in rest {
        poll_ack.record(cycle.took);
        poll_only.record(cycle.polled);
        ack_only.record(cycle.took.saturating_sub(cycle.polled));
        acked += cycle.acked;
    }
    let secs = rest
        .last()
        .map_or(0.0, |last| last.end.duration_since(warm_at).as_secs_f64());
    Measured {
        throughput: if secs > 0.0 { acked as f64 / secs } else { 0.0 },
        polls: rest.len() as u64,
        poll_ack,
        poll_only,
        ack_only,
    }
}

/// The sequence numbers `shard` gets when `expected` records are dealt out
/// over `shards` in turn.
fn shard_seqs(shard: u32, shards: u32, expected: u64) -> impl Iterator<Item = u64> {
    (u64::from(shard)..expected).step_by(shards as usize)
}

/// Publish `expected` records over the shards, each shard's share in acked
/// batches of `--batch`, the shards at once.
async fn enqueue(
    common: &Common,
    client: &Arc<Client>,
    stream: &str,
    options: &QueueOptions,
    expected: u64,
    epoch: Instant,
) -> Result<()> {
    let batch = common.batch.max(1);
    let mut publishers = JoinSet::new();
    for shard in 0..options.shards {
        let client = client.clone();
        let scope = Scope::new(common, stream, shard);
        let (shards, bytes) = (options.shards, common.payload_bytes);
        publishers.spawn(async move {
            let seqs: Vec<u64> = shard_seqs(shard, shards, expected).collect();
            for chunk in seqs.chunks(batch) {
                let bodies: Vec<Vec<u8>> = chunk
                    .iter()
                    .map(|&seq| payload(seq, epoch, bytes))
                    .collect();
                loop {
                    match client
                        .publish_batch_on_shard(
                            &scope.tenant,
                            &scope.namespace,
                            &scope.stream,
                            shard,
                            bodies.clone(),
                            AckMode::PerBatch,
                        )
                        .await
                    {
                        Ok(_) => break,
                        Err(err) if is_retriable_transient(&err) => {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                        Err(err) => {
                            return Err(err.context(format!(
                                "queue publish on shard {shard} from seq {}",
                                chunk[0]
                            )));
                        }
                    }
                }
            }
            Ok(())
        });
    }
    while let Some(joined) = publishers.join_next().await {
        joined.context("queue publisher panicked")??;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
