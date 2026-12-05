# felix-loadgen

The load generator for Felix's real-network performance suite. It dials the
broker addresses it is given and measures what a client of that cluster sees:
publish acknowledgement and delivery latency, fanout, aggregate ingest, cache
and counter round trips, cache watches, consumer groups and retained joins.

Scenarios: `pubsub`, `cache`, `counter`, `watch`, `queue`, `retained`,
`ingest`, `subscribe`, `resume`, `failover` and `mqtt-publish`. `failover` times a leader kill the
harness performs, and `mqtt-publish` drives QoS 1 publishes over plain TCP; both are used by
the Raft parity matrix (`docs/perf-raft-parity.md`). `subscribe` only subscribes, so it pairs with
`ingest` on another generator for read-heavy runs:

```text
# generator A: 200 subscribers over 8 connections, counting for 60 s
felix-loadgen ... --scenario subscribe --stream perf --fanout 200 \
    --concurrency 8 --duration-secs 60 --start-at 1760000000 --stamp-send-time

# generator B: the publishers, starting at the same moment
felix-loadgen ... --scenario ingest --stream perf --concurrency 4 \
    --duration-secs 60 --start-at 1760000000 --stamp-send-time
```

`subscribe --direct` connects each subscriber to one of the `--brokers` itself (round robin) and reads
shard 0 there, so pointing it at a node that does not lead the shard measures a follower read. A
`NotLeader` answer is followed one hop to the leader and counted as `redirected` in the JSON
(`served_directly` counts the rest). The stream must have one shard.

`resume` is the offset-resume loop for durable streams: `--concurrency` loops each subscribe at a
seed-derived offset in `[0, --resume-history - span]` (default `20 x --resume-span`; the run waits until the stream holds that many records), read
`--resume-span` records (default 100) and drop the subscription. The JSON has `resume_latency_us`
(subscribe to first record), `replay_latency_us` (subscribe to the last record), `resumes_per_s`,
`replayed_throughput_msg_s`, and `errors`, `short_reads` and `bad_first_offsets` counts that should be
zero (a short read records no latency). Start `ingest` beside it with the same `--start-at`;
`ingest --rate <n>` holds it to n records a second in total instead of as fast as acks allow.

A `subscribe` run reports what its subscribers were delivered
(`delivered_throughput_msg_s`, `received`), offset gaps, which are records the
broker dropped for a subscriber that fell behind, and, with
`--stamp-send-time` on both sides, delivery latency. That latency subtracts one
machine's clock from another's, so it is only as good as their sync. The run
publishes nothing and reports no publish `throughput`.

```text
felix-loadgen --brokers 10.0.0.4:5000,10.0.0.5:5000 \
    --tenant t1 --token-file /run/felix/token \
    --scenario pubsub --fanout 10 --payload-bytes 256 --total 20000
```

### Draining a consumer group

`queue` publishes `--warmup` plus `--total` records (acked, `--batch` a batch), then
drains them through the group `perf-cg`, which the first poll creates at offset 0. `--consumers` consumers
on each of `--shards` shards (default 1 and 1) each poll up to `--poll-batch` records
(default 512) through a cluster client and ack every record, 64 acks in flight. A poll
plus the acks of what it returned is one cycle. The JSON reports `acked_throughput_msg_s`
(records acked after the warmup, per second) and `poll_ack_latency_us` (one sample per
cycle, from sending the poll to the last ack's answer), beside the older
`drain_throughput_msg_s` and enqueue-to-delivery `delivery_latency_us`. `acked`,
`ack_failures`, `redeliveries`, and each shard's `group_committed` and `group_tail` from
`group_describe` show whether the drain finished. Only records this run published count
toward `acked`: an offset handed out that holds none is counted in `foreign_records`, a
record handed out again at another offset in `duplicate_records`, and the first of each is
printed to stderr. The `felix-cluster` harness writes `harness-probe` records at startup, which
show up as foreign records.

```text
felix-loadgen ... --scenario queue --stream perf --shards 2 --consumers 2 \
    --poll-batch 100 --batch 64 --total 40000
```

### Ingest against a cluster

Like every Felix client, `ingest` is a cluster client by default: the generator
shares one `Client`, which sends each shard's records straight to its leader
(`publish_keyed` at `--batch 1`, `publish_batch_keyed` above it), fire-and-forget
or acked. `--no-cluster` gives each publisher a plain connection to one broker
instead, so most batches reach a broker that does not lead the shard and are
forwarded. `--cluster` is still accepted and does nothing.

```text
felix-loadgen ... --scenario ingest --stream perf --keys 48 \
    --concurrency 8 --batch 100 --in-flight 4 --duration-secs 60
```

A publisher whose connection breaks reconnects (to the next broker, or via the
cluster client's own reconnect) and keeps publishing, so a broker dying mid-run
does not fail it. A coded refusal from a live broker is counted, not treated as
a broken connection. A refusal that says the shard is still opening is retried
for up to 10 s and counted in `publish_retry_reasons`, since the broker refused
it before applying anything. The JSON counts `reconnects` and `failed_sends` (records in
sends that errored, which may or may not have landed), `failed_send_reasons`
(those records by what failed, such as `ShardUnavailable/not_ready`) with
`first_failed_send_ms` (when the first one failed, from the start of the run),
and `per_shard_acked`
gives acked records by shard so a loss check can compare them with what was
delivered. A run only exits non-zero when nothing succeeds for 30 s in total.

`forwarded_sends` and `forwarded_share` are exact: the client counts an acked
send as forwarded when its ack names another broker as the shard's owner
(`felix_client::publishes_forwarded`), and the share is out of `acked_sends`.
They are `null` when fire-and-forget (`--in-flight 0`), where no ack comes back;
read the brokers' forward counters for that.
Before timing starts, an acked cluster run sends acked publishes per shard until the
client has learned each owner, so `forwarded_sends` counts steady-state forwards only.
The warm-up's own forwards are reported as `warmup_forwarded_sends`. `--keys` should be set (and spread
across the shards), since unkeyed records all go to shard 0.

Run `felix-loadgen --help` for every flag. Each run prints human-readable
result lines and one `LOADGEN_JSON {...}` line, which is what the perf scripts
parse.

The scenarios are also a library (`felix_loadgen::run`), which is how
`felixctl bench` runs them against a context.

The binary accepts any broker certificate, because brokers that generate their
own certificate publish nothing to verify against. Run it only against a
cluster and network you own. `felixctl bench` verifies certificates as its
context says.

Licensed AGPL-3.0-only; see `LICENSING.md` in the repository.
