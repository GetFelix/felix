# Fanout delivery p99: what the `rf3-fanout` cell measures

Investigation for #3688. On the 2026-12-05 GCP run
(`scripts/perf/raft-parity/results/2026-12-05-gcp-c2d16-v0.7.3/`), Raft's `rf3-fanout`
delivery p99 was 0.46 of v0.7.3's (817 ms against 372 ms, mean of four rounds), while its
delivered throughput was 1.91 times v0.7.3's.

**Status: no delivery-path regression found.** The cell's delivery p99 does not measure the
delivery path. The publisher is open-loop and overloads the cluster, so on both engines most
publishes are shed at ingress and the subscribers overflow their own client-side queues. The
p99 is then set by how long the subscriber takes to drain what was stored, through repeated
lag, resubscribe and replay cycles. Run at a rate the cluster sustains, or with the client-side
overflow taken away, Raft's delivery p99 is lower than v0.7.3's in every run measured. Nothing
was changed in the broker. The end of this note says what the paced cells already on this branch cover.

## What the cell runs

`run.sh` runs `felix-loadgen --scenario pubsub --batch 16 --fanout 4 --warmup 2000
--total 200000 --payload-bytes 1024` against a 6-shard RF 3 Quorum stream with `on_commit`
fsync. The scenario publishes unkeyed batches with `AckMode::None` as fast as the client lets
it, and every unkeyed record goes to shard 0. Four cluster subscriptions on shard 0 read until
they have 202,000 records or have heard nothing for 30 s. Delivery latency is sampled on the
first subscriber as receive time minus the time the payload was built.

Two things in that design decide the number.

- An unacknowledged publish that finds the shard's ingress queue full is dropped
  (`publish_ctx.overflow_policy()` in `handlers/publish/control/batch.rs`, the same on v0.7.3),
  counted as `felix_publish_requests_total{result="dropped"}`. The publisher never learns of it.
- The subscriber's client-side queues (`client_sub_queue_capacity`, default 256, `DropNew`)
  overflow when the loadgen's reading task falls behind. The client then raises
  `SubscriptionLagged` locally and `ClusterSubscription` resubscribes after the last offset it
  handed out, which replays from the log. Each record that comes back this way carries the
  whole time it spent waiting. The broker's own `felix_subscription_lagged_total` stayed at zero
  in every run below, so all the lag was on the client.

The GCP JSON has the same shape on both sides: `unaccounted` is 26% to 75% of the expected
deliveries. It does not record shed publishes or client resubscribes, so the GCP run cannot say
how much of each it had.

## Local reproduction

One container, 4 vCPU and 15 GiB, three brokers on 127.0.0.2 to 127.0.0.4 and the control plane
on 127.0.0.1, started with `node.sh`'s own settings. Main (55e07b4) built with
`--features felix-broker-service/raft` and `FELIX_SHARD_ENGINE=raft`, against v0.7.3 with its
own broker, control plane and loadgen, as in the GCP run. The cell is the same as on GCP.
For diagnosis only, the loadgen (both versions) was patched to write each sampled record's
sequence, receive time, latency, offset and the subscription's reconnect count, and to pace the
publisher at a fixed rate. Broker metrics were scraped after each run. Every number below is one
run. This box is CPU-bound with all five processes on it, so the spread between runs is wide,
and the absolute values say nothing about GCP.

### Unpaced, as the cell runs

| client queue | engine | shed batches | received per subscriber | delivery p99 |
|---|---|---|---|---|
| 256 (default) | Raft | 7,493 / 8,759 | 82,112 / 61,856 | 1,135 / 456 ms |
| 256 (default) | v0.7.3 | 7,425 / 6,907 | 70,748 / 79,152 | 590 / 636 ms |
| 65,536 | Raft | 7,110 / 9,011 | 88,240 / 57,824 | 201 / 346 ms |
| 65,536 | v0.7.3 | 7,214 / 6,963 | 57,204 / 59,668 | 592 / 547 ms |

Every run sheds 55% to 71% of the 12,625 batches at ingress. The offsets a subscriber receives
are contiguous across every gap in the publisher's sequence numbers, so the gaps are records
that never reached the log, not records the subscriber skipped. With the default client queue
each subscriber resubscribed two to five times on both engines, and the ratio between the two
p99 values swung from 0.52 to 1.39 between rounds. With a large client queue there were no
resubscribes and Raft was ahead in both rounds.

A per-record timeline of an unpaced Raft run with the default queue shows the mechanism. Live
delivery stops about 330 ms into the run, at offset 4,600. While the publisher is still running,
the replay after the first resubscribe arrives in 1,024-record pages every 250 to 400 ms. The
rest of the stored records arrive in a burst after the publisher stops, which is where the p99
comes from. The first measured record already waits 250 to 290 ms on both engines, because the
publisher fills the pipeline within its first few milliseconds.

### Paced below saturation

| rate (records/s) | client queue | Raft p99 | v0.7.3 p99 | resubscribes per subscriber, Raft / v0.7.3 |
|---|---|---|---|---|
| 10,000 | 256 | 5.5 / 5.7 ms | 278 / 8.9 ms | not counted |
| 20,000 | 256 | 6.2 ms | 135 ms | 0 / 6 to 14 |
| 20,000 | 65,536 | 7.5 ms | 172 ms | 0 / 0 |
| 50,000 | 256 | 86 / 522 ms | 48 / 469 ms | 35 to 65 / 58 to 94 |
| 50,000 | 65,536 | 46 / 35 ms | 666 / 62 ms | 0 / 0 |
| 100,000 | 256 | 2,242 ms | 861 ms | 4 / 7 (both shed) |

No paced run up to 50,000 records/s shed a publish. The 10,000 records/s runs used the
loadgen's own `--rate` without the tracing patch, so they have no resubscribe counts; every
subscriber received all 202,000 records. At 50,000 with the default client queue
both engines still resubscribe dozens of times per subscriber, and the p99 follows those cycles
on both engines. With the client queue out of the way, Raft's p99 was 35 to 46 ms against
v0.7.3's 62 to 666 ms, and at 20,000 it was 7.5 ms against 172 ms. At 100,000 records/s both
engines shed at ingress on this box and the result looks like the unpaced cell again.

Two smaller observations from the same runs. At 20,000 records/s v0.7.3's subscribers
resubscribe six to fourteen times while Raft's do not resubscribe at all. And with the large
client queue, v0.7.3 subscribers twice ended short of the expected count without any
resubscribe, which these runs did not look into further.

## Hypotheses checked

The commit hold releasing in bursts, delivery waiting on commit instead of write, and extra
task hops would all show up as a higher delivery latency for Raft at a rate both engines
sustain. They do not show up. Below saturation, Raft's p99 is lower than v0.7.3's in every run
without client-side overflow. In the 50,000 records/s runs, Raft's per-250 ms median latency
alternates between about 4 ms and about 60 ms, while v0.7.3's stays near 20 ms. Those runs had
dozens of client resubscribes per subscriber, and with the client queue large enough that none
happen, the phases are gone and Raft's p99 drops to 35 to 46 ms. The release path itself
(`release_passes`) was not instrumented, so any burstiness in it is bounded by these end-to-end
numbers, not measured.

`felix_storage::hops` traces the ack path of one publish at a time and has no delivery stage,
so it does not apply to this cell.

## The paced cells

The pubsub scenario takes `--rate` (#3688). The gate-perf workflow has named-only `fanout-1k`
and `fanout-1k-paced` cells, the paced one at 10,000 records a second. In the parity matrix,
`rf3-fanout` now holds its publisher at `FANOUT_RATE` (10,000 records a second) and gates
delivery p50 and p99, and `rf3-fanout-tput` keeps the unpaced run for delivered throughput, with
its delivery p99 reported but not gated. 10,000 is the gate-perf rate. On this 4 vCPU box it shed
nothing and delivered every record on both engines, and the c2d-standard-16 machines the matrix
runs on have four times the cores. `build.sh` gives a release baseline's loadgen `--rate` with
`scripts/ci/gate-baseline-fanout-rate.sh`.

Two questions are left to the owner:

- Report the shed publishes (from the brokers' `felix_publish_requests_total{result="dropped"}`)
  and each subscriber's resubscribes (`ClusterSubscription::reconnects`) in the cell's result,
  and refuse to judge a latency from a run that had either. A paced rate that is safe on one
  machine is not safe on every machine.
- Decide whether the loadgen's subscriber should use a larger `client_sub_queue_capacity`. The
  default is right for applications, but at 50,000 records a second it made the instrument lag
  itself on both engines.
