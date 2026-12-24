# Broker Config Examples

This document shows sample `BrokerConfig` YAML files for common performance goals.

The broker attempts to load a YAML file from:
- `FELIX_BROKER_CONFIG` if set
- otherwise `/usr/local/felix/config.yml`

All fields are optional. Omitted values fall back to defaults. Booleans are
`true`/`false` only, a leading-zero integer is refused, and `<<` is not a merge
key; the full rules are in
[Configuration](../docs-site/src/content/docs/reference/configuration.md#how-the-file-is-read). Every field also
has an environment variable override; see
[Environment Variables](../docs-site/src/content/docs/reference/environment-variables.md)
for the full `FELIX_*` mapping, including legacy aliases.

Defaults favor bounded latency and visible overload over unbounded buffering:
subscriber queues default to `drop_new` (shed and count, rather than block or
grow), and ingress sheds fire-and-forget publishes under sustained overload
unless `pub_ingress_wait` is enabled.

## General Purpose

Balanced settings for mixed workloads and moderate fanout. These are the
built-in defaults, shown explicitly.

```yaml
quic_bind: "0.0.0.0:5000"
metrics_bind: "0.0.0.0:8080"
controlplane_url: null
controlplane_sync_interval_ms: 2000
# ack_on_commit is unset: durable streams ack after commit, in-memory on enqueue
max_frame_bytes: 16777216
preauth_max_frame_bytes: 65536
preauth_max_streams_per_conn: 16
auth_timeout_ms: 10000
max_client_connections: 8192
publish_queue_wait_timeout_ms: 2000
ack_wait_timeout_ms: 2000
disable_timings: false
control_stream_drain_timeout_ms: 50
pub_conn_recv_window: 16777216
pub_stream_recv_window: 4194304
cache_send_window: 268435456
event_batch_max_events: 64
event_batch_max_bytes: 65536
event_batch_max_delay_us: 250
fanout_batch_size: 64
pub_workers_per_conn: 4
pub_queue_depth: 512
pub_inflight_bytes: 67108864
pub_conn_inflight_bytes: 16777216
pub_conn_total_inflight_bytes: 67108864
pub_ingress_wait: false
core_shards: 0
subscriber_queue_capacity: 512
subscriber_queue_capacity_max: 4096
max_subscriptions_per_conn: 4096
max_subscriptions_per_conn_total: 16384
subscriber_queue_max_bytes: 134217728
subscriber_queue_max_bytes_total: 0
subscriber_egress_max_bytes: 268435456
replay_ring_max_bytes: 67108864
replay_ring_max_bytes_total: 0
cache_watch_max_bytes: 67108864
cache_watch_max_bytes_total: 0
subscriber_queue_policy: drop_new
subscriber_writer_lanes: 4
subscriber_lane_queue_depth: 64
subscriber_lane_queue_policy: drop_new
max_subscriber_writer_lanes: 8
subscriber_lane_shard: auto
subscriber_single_writer_per_conn: false
subscriber_flush_max_items: 16
subscriber_flush_max_delay_us: 50
subscriber_max_bytes_per_write: 65536
sub_streams_per_conn: 4
sub_stream_mode: per_subscriber
```

## Latency Optimized

Targets low tail latency for small payloads and limited batching. Matches the
`latency-demo` harness's latency profile (batch = 1): blocking queues so no
event is silently dropped, immediate flush, single writer per connection for
stable per-message ordering.

```yaml
ack_on_commit: true # NOTE: serializes commit/ack; reduces pipeline parallelism
publish_queue_wait_timeout_ms: 1000
ack_wait_timeout_ms: 1000
control_stream_drain_timeout_ms: 25
event_batch_max_events: 8
event_batch_max_delay_us: 100
fanout_batch_size: 8
pub_workers_per_conn: 2
pub_queue_depth: 32
subscriber_queue_capacity: 64
subscriber_queue_policy: block
subscriber_writer_lanes: 2
subscriber_lane_queue_depth: 32
subscriber_lane_queue_policy: block
max_subscriber_writer_lanes: 8
subscriber_lane_shard: auto
subscriber_single_writer_per_conn: true
subscriber_flush_max_items: 1
subscriber_flush_max_delay_us: 0
subscriber_max_bytes_per_write: 65536
```

## Throughput Optimized

Targets max lossless publish/delivery throughput with higher batching.
Matches the `latency-demo` harness's throughput profile (batch > 1):
blocking queues plus `pub_ingress_wait` so the publisher is paced to the
pipeline's sustainable rate instead of shedding: every message is delivered,
`delivery drops 0`.

```yaml
# Opts out of commit acks: a publish is acknowledged on accept, before the
# write, so an acknowledged record can be lost if the broker crashes. Durable
# streams ack after commit when this key is left out.
ack_on_commit: false
publish_queue_wait_timeout_ms: 60000
ack_wait_timeout_ms: 3000
control_stream_drain_timeout_ms: 100
event_batch_max_events: 256
event_batch_max_bytes: 1048576
event_batch_max_delay_us: 2000
fanout_batch_size: 256
pub_workers_per_conn: 8
pub_queue_depth: 2048
pub_inflight_bytes: 268435456
pub_ingress_wait: true
subscriber_queue_capacity: 4096
subscriber_queue_policy: block
subscriber_writer_lanes: 4
subscriber_lane_queue_depth: 1024
subscriber_lane_queue_policy: block
max_subscriber_writer_lanes: 8
subscriber_lane_shard: auto
subscriber_single_writer_per_conn: false
subscriber_flush_max_items: 16
subscriber_flush_max_delay_us: 50
subscriber_max_bytes_per_write: 65536
```

!!! note
    `publish_queue_wait_timeout_ms` bounds *acked* publishes only. With
    `pub_ingress_wait: true`, un-acked publishes use unbounded, cancellable
    backpressure instead: there is no ack channel on which a timeout could be
    reported, so a bounded wait there could only end in a silent drop. Such a
    publish waits for capacity and is abandoned only if the connection is torn
    down.

!!! note
    Lossless pacing (`block` queues + `pub_ingress_wait: true`) is a
    deliberate opt-in for pipelines that cannot tolerate drops, or for
    benchmarking sustainable throughput. Production defaults favor shedding
    (`drop_new`) so overload stays visible and bounded instead of building
    unbounded backlog under a slow subscriber. See
    [Benchmarks](../docs-site/src/content/docs/features/benchmarks.md#saturation-behavior).

## Multi-Core Scaling

`core_shards` runs each stream's publish lane and subscription lane feeders
on a dedicated, core-pinned (Linux) single-threaded runtime, selected
deterministically by stream handle id. This keeps a stream's fanout enqueue
and dequeue on one core instead of bouncing across tokio's work-stealing
pool. Off by default (`0`); benefits scale with stream count and are
neutral-to-positive for single-stream workloads.

```yaml
core_shards: 4 # e.g. physical cores - 2, leaving headroom for QUIC I/O
```

See [Benchmarks](../docs-site/src/content/docs/features/benchmarks.md) for measured
results.

## Client-Side Parallelism (Important)

Broker throughput and fanout scalability depend on client publish parallelism. For
high throughput or fanout workloads:

- Use multiple QUIC connections
- Use multiple publish streams per connection
- Use round-robin (RR) or hash-based sharding across streams

A single connection with a single publish stream will bottleneck regardless of broker tuning.

## Publish Executors and Queue (Important)

`pub_workers_per_conn` is the number of executors in the broker's process-wide
publish scheduler (the name predates it). Each stream shard is an ordered lane
that runs one publish at a time, so executors beyond the number of active
publish shards do nothing but contend. Waits outside the broker -- a device
flush, a forward to another broker, a quorum -- do not hold an executor, so one
slow shard or peer holds up only its own lane.

The queue holds `pub_queue_depth × pub_workers_per_conn` jobs (512 × 4 = 2048 by
default) and is shared fairly between tenants by deficit round robin. Every tenant is guaranteed
`pub_queue_depth` slots; past that it may borrow idle room but never the last
`pub_queue_depth` slots. An acked publish that finds no room is answered
`overloaded` with `detail.reason = "publish_queue_full"` (retryable, nothing
queued); an unacked one is shed. Both are counted per tenant in
`felix_tenant_publish_queue_full_total`.

> When `core_shards > 0`, each core shard has a queue of that size and its
> own `pub_workers_per_conn` executors, and a stream's publishes run on the
> shard that owns it.

## TLS

TLS is configured through the environment only, not the YAML file: the paths
are deployment wiring (a mounted Secret), not tuning.

### Client TLS

The QUIC listeners, and the Kafka listener when `FELIX_KAFKA_TLS` is on, serve
one certificate:

| Variable | Effect |
| --- | --- |
| `FELIX_TLS_CERT`, `FELIX_TLS_KEY` | PEM chain (leaf first) and key to serve. Both or neither. Re-read every 30s; a renewal over the same paths reaches the next handshake, and open connections keep theirs. |
| `FELIX_TLS_CLIENT_CA` | Clients must present a certificate chaining to this bundle. Needs the two above. Read once. |
| `FELIX_TLS_REQUIRE_CERT=true` | Refuse to start without `FELIX_TLS_CERT`. Set it in production. |
| `FELIX_TLS_REQUIRE_ALPN=true` | Refuse QUIC clients that offer no ALPN. By default they are served; clients offering `felix/1` get it, and a client offering only other protocols is refused. The shipped clients offer `felix/1` only when configured to (see [ALPN](protocol.md#alpn)), so turn that on in every client first. |
| `FELIX_TLS_CLIENT_CERT_BIND_SUBJECT=true` | A client presenting a certificate must use a token whose `sub` the certificate was issued to: a URI SAN `felix:principal:<sub>` (exact match), or a DNS or IP SAN the `sub` matches. Control-plane tokens carry a 64-hex principal id, too long for a DNS label, so their certificates need the URI SAN. A token the control plane minted by delegation (`/token/delegate`) also passes when the certificate is issued to its actor (`act.sub`), by the same rules: that is how a gateway presents its users' tokens over its own connections (`Connection::with_identity`). Each token is still checked against its own grants. Needs `FELIX_TLS_CLIENT_CA`. Applies to the QUIC listeners and to the Kafka listener over TLS, where SASL/PLAIN checks the token against the handshake's client certificate. A request another broker forwards here carries the client's certificate chain, which this broker verifies against its own `FELIX_TLS_CLIENT_CA` before the same check; a forward without one is refused, so upgrade every broker before turning this on in a cluster that forwards. With binding on, a client that logs in without a certificate, such as an MQTT client over plain TCP (`FELIX_MQTT_TLS=false`), is served only on shards its own broker owns: a forward for it carries no chain and the owner refuses it. |
| `FELIX_TLS_CERT_EXPORT` | Write the generated development certificate out for clients to trust. Refused together with `FELIX_TLS_CERT`. |

Without `FELIX_TLS_CERT` the broker generates a self-signed certificate for
`localhost` at every start and logs a warning: clients can encrypt to it but
cannot tell which broker they reached. The certificate you configure must
carry every name clients dial, typically the load-balanced Service name and
each broker's `FELIX_CLIENT_ADVERTISE_ADDR` host (a wildcard over the headless
Service covers the per-broker names in Kubernetes). Clients verify it with the
issuing CA and that server name: `Client::connect(seeds, server_name, ..)`
in Rust, `ca_file=`/`server_name=` in Python and `caFile`/`serverName` in
TypeScript.

### Peer mTLS

A broker with `FELIX_NODE_ID` binds the internal listener, and refuses to
start unless `FELIX_INTERNAL_TLS_CERT`, `_KEY` and `_CA` are set or
`FELIX_INTERNAL_ALLOW_UNAUTHENTICATED=true`. The rule is keyed on cluster
membership, not replication factor: replication factors arrive from the
control plane after the listener is up, and even an RF=1 cluster forwards
writes over that port. See [internal-protocol.md](internal-protocol.md).

### Control-plane CA

With an `https://` `FELIX_CONTROLPLANE_URL`, the broker verifies the control
plane against the system trust store plus `FELIX_CONTROLPLANE_CA` when set. Setting
the CA with an `http://` URL fails startup.

When the control plane requires client certificates
(`FELIX_CONTROLPLANE_TLS_CLIENT_CA`), set `FELIX_CONTROLPLANE_CLIENT_CERT` and
`FELIX_CONTROLPLANE_CLIENT_KEY` to the PEM certificate and key the broker presents.
Both or neither, and only with an `https://` URL. They are read once at startup.

## Connection Limits and Tenant Quotas

These are environment-only (no YAML keys), and every one is per broker. The
full table, and what a client sees when a limit refuses it, is in the
[environment variable reference](../docs-site/src/content/docs/reference/environment-variables.md#connection-limits-and-tenant-quotas).

```bash
# One host may hold at most 512 client connections (the default).
FELIX_MAX_CONNECTIONS_PER_IP=512
# Every tenant: 50 MiB/s and 20k messages/s, with a one-second burst.
FELIX_TENANT_PUBLISH_BYTES_PER_SEC=52428800
FELIX_TENANT_PUBLISH_MSGS_PER_SEC=20000
FELIX_TENANT_PUBLISH_BURST_MS=1000
# Except these two: `acme` gets more bytes, `batch` is unlimited.
FELIX_TENANT_PUBLISH_QUOTAS=acme:209715200:20000,batch:0:0
```

- The per-address cap exists so one host cannot hold every connection a broker
  can serve. Set it high enough for the NAT gateways and connection pools in
  front of you. A cluster `Client` uses one connection per broker,
  or one per listener if it publishes to several shards. A plain
  `Connection` uses 4 at connect, one more per subscription up to 8, and 8 more
  once it touches the cache, so 512 admits about 100 default subscribers from
  one host. See "How many connections a `Connection` holds" in
  [client-config.md](client-config.md).
- A tenant's quota covers its QUIC and Kafka publishes together. It is checked
  before any shared byte budget is taken, so a tenant over its quota holds none
  of the ingress memory other tenants need.
- Per-tenant traffic is in `felix_tenant_published_*`, `felix_tenant_delivered_*`
  and `felix_tenant_publish_throttled_total`, labelled by tenant up to
  `FELIX_TENANT_METRICS_MAX` distinct tenants.

## Disk reserve

A broker checks the free space on the volume of `FELIX_DURABLE_STORAGE_DIR`
once a second. Below 5% of the volume or 5 GiB, whichever is smaller, it logs a
warning and sets `felix_storage_disk_low` to 1. By default that is all it does,
and a disk that then fills up stops the broker's shards.

`FELIX_DISK_RESERVE_BYTES` (environment only, unset by default) also makes it
refuse new data before that:

```bash
# Refuse new data once less than 5 GiB is free.
FELIX_DISK_RESERVE_BYTES=5368709120
```

| Free space | On the shards this broker leads |
| --- | --- |
| Below the reserve | Publishes, atomic commits, cache puts and counter adds are refused, and so are a group seek, redrive, configure and create. A create of a group that is there already, or a configure to the setting it has, writes nothing and passes. |
| Below half of the reserve | Group polls, discards and deletes are refused too, for every tenant: each writes to a log. |

Everything else goes on: reads, trims, stream deletes, cache deletes, and the
acks, nacks and claim extensions of records already handed out. In-memory
streams and caches are not checked. Nothing of a refused request is written.
QUIC clients get `overloaded` with reason `disk_low`, Kafka producers
`KAFKA_STORAGE_ERROR`, and MQTT 5 clients a `PUBACK` with reason 0x97.

Each refusal ends once a quarter more than its line is free: 1.25 times the
reserve for new data, 0.625 times for polls. So keep the reserve below 0.8 of
the free space that retention leaves, or the broker never takes writes again
after the first refusal. It must also cover what the broker writes in a second
or two, and what it still writes afterwards. A broker does not start when 1.25
times the reserve is more than it could ever have free: the size of the volume
less what the filesystem keeps for root, 5% by default on ext4. Nor does it
start when it cannot read the free space it was told to guard.

Two limits:

- A broker judges its own disk and nobody else's. A follower always appends
  what its leader sends, so a shard led from a broker with room can still fill
  this one.
- The writes that go on, a follower's appends above all, use the reserve. The
  smaller it is, the sooner they can use it up.

## Notes

- All byte values are raw bytes; use powers of two for MiB values (e.g., 1048576 = 1 MiB).
- Tune `pub_workers_per_conn` and `pub_queue_depth` together; deep queues trade latency for throughput.
  The queue has to cover the publishes in flight from all pipelining publishers: when it fills, a
  connection stops reading its stream and every stream on it stalls.
- Increasing `pub_workers_per_conn` only helps if publish load is spread across multiple stream
  shards. Oversubscribing executors relative to shards can degrade performance.
- `pub_inflight_bytes` bounds actual queued-or-processing publish *bytes*, independent of
  `pub_queue_depth`'s item count, so a handful of large batches can't blow past the ingress
  memory budget even with a small queue depth. A publish counts until it is
  answered, including while it waits for its shard's group to commit it.
- `pub_conn_inflight_bytes` is what one identity (tenant and token subject) may have in flight
  on one connection. A plain client authenticates every stream as one identity, so for it this
  is the connection's share of `pub_inflight_bytes`, and one connection publishing large
  batches can't starve every other connection's admission. A client acting for many users over
  one connection (`Connection::with_identity`) gets this much per user, so one user's unanswered
  publishes cannot take the whole connection. The users still share
  `pub_conn_total_inflight_bytes`: with the defaults, four users at this limit fill it and a
  fifth is refused or slowed. Must be smaller than `pub_inflight_bytes` to have any effect.
- `pub_conn_total_inflight_bytes` bounds one connection across all its identities. Unset, it is
  four times `pub_conn_inflight_bytes`, capped at `pub_inflight_bytes`. Startup refuses a value
  below `pub_conn_inflight_bytes` or above `pub_inflight_bytes`.
- `pub_conn_recv_window` and `pub_stream_recv_window` are the QUIC receive windows of the
  client listeners, which carry publishes and cache requests alike. Unset, the connection
  window follows `pub_conn_inflight_bytes`, raised to `max_frame_bytes` if that is larger, and
  the stream window is a quarter of the connection window (4 MiB by default), at most
  `pub_conn_inflight_bytes` and at least 1 MiB or the connection window if that is smaller. A
  publish that finds the queue full under `pub_ingress_wait` (or an acked one under
  `ack_on_commit`) waits in line without stopping its stream: the stream keeps reading, up to
  1024 waiting acked publishes or 16 unacked ones, or the byte budget. Past that the broker
  stops reading that stream, and the stream window is how much more that stream can park in the
  broker before QUIC flow control holds it back. The connection window bounds the total over
  all its streams, so a client can have at most one budget of admitted publishes plus one
  window of unread ones in the broker. A stopped stream holds only its own window, so the
  connection's other streams keep moving until four of its streams are stopped at once. A
  stream of fire-and-forget publishes to one full shard stops after 16 frames; a stream mixing
  acked and unacked publishes stalls its acked ones behind the 17th unacked one. Bigger windows
  cost broker memory and delay backpressure; smaller ones can cap throughput on a path with a
  large bandwidth-delay product: one stream moves at most its window per round trip, 4 MiB
  per millisecond of round trip by default. Startup refuses a connection window below
  `max_frame_bytes` or a stream window above the connection window. A stream window below
  `max_frame_bytes` is allowed, because the broker reads a frame as it arrives.
- The pre-auth limits bound what a client costs before it proves who it is. Until a stream's
  `Auth` succeeds its frames are capped at `preauth_max_frame_bytes` (only an `Auth` has to
  fit), and at most `preauth_max_streams_per_conn` unauthenticated streams per connection are
  read at once; more wait their turn. A connection that has authenticated no stream within
  `auth_timeout_ms` is closed with application code `1` (`0` disables the deadline).
  `max_client_connections` caps client QUIC connections across all client listeners; attempts
  past it are refused before the handshake. Frame buffers grow as payload bytes arrive, so a
  frame header alone never reserves `max_frame_bytes`.
- `max_subscriptions_per_conn` bounds how many concurrent subscriptions and cache watches one
  identity may hold on a QUIC connection, independent of `subscriber_queue_capacity`. For a
  plain client, which is one identity, that is the connection's cap. It protects broker memory
  from a connection that opens unbounded subscriptions rather than bounding any one
  subscription's buffer size. `max_subscriptions_per_conn_total` bounds the connection across
  all its identities: unset, four times `max_subscriptions_per_conn`, and startup refuses a
  value below it. A user at their cap is refused without taking room from the other users on
  the same connection.
- `subscriber_queue_capacity` and `subscriber_queue_policy` control broker-core per-subscriber
  buffering and drop behavior (the fanout enqueue path); `subscriber_lane_queue_depth` and
  `subscriber_lane_queue_policy` control the writer-lane stage one hop later (the actual QUIC
  write). Both default to `drop_new`. `drop_old` is accepted at both stages but behaves as
  `drop_new`: the arriving batch is dropped, not the oldest.
- `subscriber_queue_capacity_max` (env: `FELIX_SUBSCRIBER_QUEUE_CAPACITY_MAX`, default `4096`)
  bounds the `queue_capacity` a subscriber may ask for on `subscribe`. A larger request is
  granted the maximum, and the subscriber is told what it got. Each queued batch stays in
  memory until the subscriber reads it, so this is what bounds one reader's share. A subscriber
  chooses only the size, never the policy: under `block` one slow reader would stall every
  publisher on the shard.
- `subscriber_queue_max_bytes` (env: `FELIX_SUB_QUEUE_MAX_BYTES`, default 128 MiB) bounds the
  payload bytes waiting in one subscriber's broker-core queue, since one entry can be a whole
  frame. A batch stops counting here once the subscriber's feeder has moved it into the writer
  lanes, which have their own bound (below), so a batch being written never looks like the
  subscriber falling behind. The queue policy applies when either bound is full; under `block`
  the batch goes to every subscriber with room before the fanout waits on the full ones. A batch
  larger than the bound still goes into an empty queue. `0` turns it off.
- `subscriber_egress_max_bytes` (env: `FELIX_SUB_EGRESS_MAX_BYTES`, default 256 MiB) bounds the
  payload bytes one connection's subscriptions have in the writer lanes and the connection
  writer, from the feeder taking a batch until its frame is written. Each subscription gets an
  equal share (the bound divided by the subscriptions on the connection), and a feeder waits only
  for its own subscription's frames. A subscription whose QUIC stream stalls stops at its share,
  its broker queue then fills and the queue policy applies, and the other subscriptions on the
  connection carry on. That holds under `subscriber_lane_queue_policy: drop_new` (the default).
  Under `block`, one subscription with `subscriber_lane_queue_depth` frames waiting stops the
  connection writer for every subscription on the connection until it drains. A batch larger
  than the share still goes once the subscription has nothing else in the lanes. This is not a
  hard ceiling: a subscription with nothing in the lanes always admits one batch, so each can
  hold the larger of its share and one batch. The share shrinks as subscriptions are added, so a
  connection with very many subscriptions leaves each about one frame in flight at a time. `0`
  leaves the lanes bounded by entry counts only.
- `subscriber_queue_max_bytes_total` (env: `FELIX_SUB_QUEUE_MAX_BYTES_TOTAL`, default `0`, off)
  bounds the bytes all subscriber queues hold together, including batches in the writer lanes
  until they are written. It caps memory but gives up isolation: once slow subscribers fill it,
  fast ones drop too. Without it, a stalled subscriber holds up to `subscriber_queue_max_bytes`
  in its queue plus its share of `subscriber_egress_max_bytes` in the lanes (or one oversize
  batch in each), so worst-case memory is the number of subscribers times
  `subscriber_queue_max_bytes`, plus `subscriber_egress_max_bytes` per connection. With
  `subscriber_queue_max_bytes` at `0`, only queue capacity times batch size limits a subscriber's
  queue. Set the total in production, at a quarter to a third of the memory limit; a total `T` lets about `T / (subscriber_queue_max_bytes + subscriber_egress_max_bytes)` subscribers stall before a fast one is affected. It is off by default because no single number suits every machine; measured, it costs little (see the configuration reference). Totals above 4 GiB are honoured: the budget then counts in
  units of 2 bytes (4-8 GiB), 4 bytes (8-16 GiB), 8 bytes (16-32 GiB) and so on, each batch
  rounded up to a whole unit.
- Under `block`, a subscriber that stops reading holds the shard's publishers with no timeout
  until it reads or disconnects. Order and gap-freedom are kept.
- `replay_ring_max_bytes` (env: `FELIX_REPLAY_RING_MAX_BYTES`, default 64 MiB) bounds the payload
  bytes each stream shard's replay ring keeps, on top of its 1024 records. The oldest records go
  first; the newest is kept even when it alone is larger. `replay_ring_max_bytes_total` (env:
  `FELIX_REPLAY_RING_MAX_BYTES_TOTAL`, default `0`, off) bounds all rings together: a ring that
  finds the total full gives up its own oldest records for room. A ring with nothing left to give
  up keeps its newest batch anyway, so a busy stream cannot leave every other ring empty; the
  total is then exceeded by at most one batch per ring. A batch larger than the whole total is
  not kept, leaving that ring empty. A shorter ring costs replay depth
  only. A resume from below it reads from disk on a durable stream, and is refused as too old on
  an in-memory stream. Neither ring bound touches fanout.
- `cache_watch_max_bytes` (env: `FELIX_CACHE_WATCH_MAX_BYTES`, default 64 MiB) bounds the key and
  value bytes one cache watch has queued, on top of its 1024 changes. A watch that would go over
  ends as lagged, the same as one that runs out of entries, and the client re-watches from the
  offset it missed. `cache_watch_max_bytes_total` (env: `FELIX_CACHE_WATCH_MAX_BYTES_TOTAL`,
  default `0`, off) bounds all watch queues together, at the same cost in isolation as the
  subscriber total.
- `subscriber_writer_lanes` and `subscriber_lane_shard` control outbound event write parallelism.
- `subscriber_lane_shard: auto` is the default and is usually the best starting point.
- Lanes often help high fanout + large payload workloads, but gains can plateau; do not assume
  that more than 8 lanes will improve performance.
- Event delivery uses binary `EventBatch` (or shared `EventBatch`; see
  [Wire Protocol](../docs-site/src/content/docs/architecture/wire-protocol.md)) frames. Every
  client publish, acknowledged or not, is a binary batch frame.
- Queue depths directly impact memory usage. Large queue depths combined with large batch sizes and
  high fanout can significantly increase resident memory usage.
