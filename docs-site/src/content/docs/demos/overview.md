---
title: "Demos Overview"
---

Felix includes runnable demos for pub/sub, caching, durability, queues,
consistency levels, latency, and multi-tenant access control. Each one starts
what it needs, runs its scenario, and exits. You do not need a broker running
first.

## Quick notes

- Most demos start a broker inside their own process. The pub/sub, cache,
  latency, notifications, orders, slow-consumer and state-divergence demos serve
  it over QUIC on a random local port; the queue and durable-restart demos call
  the broker directly, with no network.
- The Leader vs Quorum demo runs a real three-node cluster of `felix-broker`
  processes through the cluster harness.
- The RBAC live and cross-tenant demos start a control plane, a broker and a
  fake IdP on local ports.
- The demos turn on auth helpers for convenience. They are not safe for production.
- Run every command from the repository root.
- With Task: `task demo:slow-consumer`, `task demo:state-divergence`, `task demo:queues`, `task cluster:consistency`, `task demo:pubsub`, `task demo:cache`, `task demo:latency`, `task demo:notifications`, `task demo:orders`, `task demo:rbac-live`, or `task demo:cross-tenant-isolation`. The durable-restart demo has no Task target; run it with `cargo run`.

## Demo catalog

### Local State Divergence (`demo-state-divergence`)

- The counterpart to the isolation demo: what an at-most-once *configuration*
  costs a consumer that holds a local copy of state. Both demos run an ephemeral
  stream that drops on overflow; a durable stream replays by offset and a queue
  redelivers, so this is a cost you opt into, not Felix's delivery model.
- A stalled consumer has changes dropped and its copy goes wrong for much of
  the keyspace. Its subscription ends with `SubscriptionDropped`, so it
  reloads from the source of record and ends up correct.
- It shows what dropping costs and how a consumer pays it, which is the case
  for a durable stream or a log-backed cache when a consumer keeps derived
  state and has nowhere to reload from.
- See [Local State Divergence](/demos/state-divergence/).

```bash
cargo run --release --manifest-path demos/state-divergence/Cargo.toml
```

### Durable Restart (`durable-restart-demo`)

- Publishes 500 records to a durable stream and 500 to an ephemeral one on the
  same broker, with fsync on commit.
- Drops the broker without a graceful shutdown, standing in for a crash, then
  boots a new broker over the same directory.
- Every acknowledged durable record is read back at its offset, the ephemeral
  stream comes back empty, and a new publish lands after the recovered records.
  The demo exits non-zero if any of that fails.

```bash
cargo run --release -p felix-broker-service --bin durable-restart-demo
```

### Queue Semantics (`queue-semantics-demo`)

- The other way to read the log: a consumer group hands each record to one
  consumer and takes it back if nobody says it was handled.
- Work distribution, redelivery after a worker dies mid-job, an attempt bound,
  and a dead letter, with the two jobs queued behind the poison one running
  anyway, which is the point of the bound.
- It counts the redeliveries, because at-least-once promises no loss but allows
  duplicates.
- It is deterministic: it drives the visibility timeout instead of sleeping, so
  `task demo:check` runs it as a behavioural test.
- See [Queue Semantics](/demos/queue-semantics/).

```bash
cargo run --release -p felix-broker-service --bin queue-semantics-demo
```

### Leader vs Quorum (`felix-cluster consistency`)

- The same fault, a leader cut off from its followers and then killed, put to
  two streams that differ only in `consistency`.
- Quorum stops answering once the leader is alone, so the new leader holds
  every acknowledged record. Leader keeps answering until its lease runs out,
  and those records are lost with the old leader.
- Both shards stay available. With `Leader`, you trade the records the leader
  acknowledged alone for lower latency.
- See [Leader vs Quorum](/demos/cluster-consistency/).

```bash
task cluster:consistency
```

### Slow-consumer Isolation (`demo-slow-consumer`)

- The flagship demo: one consumer stalls, the healthy ones carry on.
- It runs the identical workload under both subscriber queue policies and
  compares them, so you see the trade-off measured.
- Live terminal UI, with automatic plain-text fallback when stdout is not a TTY.
- See [Slow-consumer Isolation](/demos/slow-consumer-isolation/).

```bash
cargo run --release --manifest-path demos/slow-consumer/Cargo.toml
```

### Live RBAC Policy Change (`demo-rbac-live`)

- Changes RBAC through the control plane API and shows the broker's
  authorization change straight away, with no restart.
- Uses a fake ES256 OIDC IdP and the real Felix token exchange flow.
- Runs publish, subscribe and cache operations before and after the RBAC
  update.
- Uses an in-memory control-plane store.

```bash
cargo run --manifest-path demos/rbac-live/Cargo.toml
```

Expected output includes step-by-step PASS/FAIL markers such as:

```
STEP 10 publish denied: PASS
STEP 13 RBAC policies added: PASS
STEP 16 publish allowed: PASS
```

### Cross-Tenant Isolation (`demo-cross-tenant-isolation`)

- Checks that the broker enforces tenant boundaries end to end.
- Uses an in-memory control-plane store, a fake ES256 IdP, and real token exchange.
- Shows that a `t1` token cannot access `t2` resources.

```bash
cargo run --manifest-path demos/cross_tenant_isolation/Cargo.toml
```

Expected output includes step-by-step PASS/FAIL markers such as:

```
STEP 15 t1 publish allowed: PASS
STEP 18 t1 token on t2 publish denied: PASS
STEP 21 t2 token publish denied: PASS
```

### Pub/Sub Demo (`pubsub-demo-simple`)
**What it does**:
- Runs a basic QUIC publish/subscribe round trip
- Subscribes, publishes, and receives the events

**Run**:
```bash
task demo:pubsub
# or
cargo run --release -p felix-broker-service --features demo --bin pubsub-demo-simple
```

**What to expect**:
- Step-by-step logs ending with two events (`hello`, `world`) and "Demo complete"

---

### Cache Demo (`cache-demo`)
**What it does**:
- Benchmarks cache `put`, `get_hit`, and `get_miss` over QUIC
- Reports latency percentiles and throughput
- Performs a TTL sanity check

**Run**:
```bash
task demo:cache
# or
cargo run --release -p felix-broker-service --features demo --bin cache-demo
```

**Useful env vars**:
```bash
FELIX_CACHE_BENCH_WARMUP=200
FELIX_CACHE_BENCH_SAMPLES=2000
FELIX_CACHE_BENCH_PAYLOADS=0,64,256,1024,4096
FELIX_CACHE_BENCH_CONCURRENCY=1
FELIX_CACHE_BENCH_KEYS=1024
FELIX_CACHE_BENCH_OPS=put,get_hit,get_miss
```

**What to expect**:
- A config summary line
- Per-payload stats including p50/p99/p999 and throughput

---

### Latency Demo (`latency-demo`)
**What it does**:
- Measures pub/sub latency and throughput
- Lets you tune fanout, batch size, and payload

**Run**:
```bash
# Basic run
task demo:latency
# or
cargo run --release -p felix-broker-service --features demo --bin latency-demo

# Custom configuration
cargo run --release -p felix-broker-service --features demo --bin latency-demo -- \
    --binary \
    --fanout 10 \
    --batch 64 \
    --payload 4096 \
    --total 10000 \
    --warmup 500
```

**What to expect**:
- One or more result lines with p50/p99/p999 latencies
- Throughput metrics (overall and per-subscriber)

---

### Notifications Demo (`pubsub-demo-notifications`)
**What it does**:
- Simulates multi-tenant real-time alerts
- Shows tenant isolation and fanout
- Writes the last N alerts to cache
- Can drop and restart a subscriber

**Run**:
```bash
task demo:notifications
# or
cargo run --release -p felix-broker-service --bin pubsub-demo-notifications
```

**Optional flags**:
- `--alerts=10` (default: 10)
- `--last-n=5` (default: 5)
- `--drop-subscriber`

**What to expect**:
- Cross-tenant access blocked
- Subscriber fanout logs per tenant
- Cache snapshot output for `last_alerts`

---

### Orders/Payments Pipeline Demo (`pubsub-demo-orders`)
**What it does**:
- Runs a three-stage pipeline: `orders` -> `payments` -> `shipments`
- Uses idempotent workers and cache-backed state
- Can restart a worker mid-run

**Run**:
```bash
task demo:orders
# or
cargo run --release -p felix-broker-service --bin pubsub-demo-orders
```

**Optional flags**:
- `--orders=12` (default: 12)
- `--duplicate-every=5` (default: 5)
- `--kill-worker=payments`

**What to expect**:
- Step-by-step pipeline logs
- Cache snapshot output for each order
- Final summary matching expected processed count
