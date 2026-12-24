# Client Config

This document describes the `felix-client` configuration options and how they are loaded.

Transport-level tuning (QUIC I/O runtimes, ACK frequency, MTU discovery, UDP
buffers) is process-wide and env-driven rather than part of `ClientConfig`;
see the "QUIC Transport Tuning" section of
[Environment Variables](../docs-site/src/content/docs/reference/environment-variables.md).
The performance-critical defaults are already on; no tuning is required.

**Running against a cluster** (seed brokers, discovery, failover, retries and
redirects) is [Running a client against a cluster](multi-node-client.md). None
of it is configured here: it is chosen by using `Client` rather than
`Connection`, and by the `ReconnectPolicy` handed to it.

## Which client to use

Applications should use `Client`, on a single broker as well as a
cluster. It sends each record straight to the broker that leads its shard
and handles failover and reconnects. A single broker needs no cluster mode for
it, and the client asks nothing of the control plane: discovery finds nothing
to add and that broker owns every shard. `Connection` is the single-connection building block underneath it,
for tools and special cases.

In a cluster, a publish sent through `Connection` to a broker that does not lead
the shard is forwarded, and the hop is expensive. In the v0.6.0 three-node,
three-replica run, compared with sending straight to the owner:

| Workload (256 B records, batches of 64) | Owner-direct (`Client`) | Forwarded (`Connection`) |
| --- | --- | --- |
| In-memory | 2,034 MB/s | 864 MB/s (2.4× lower, broker CPU up 34%) |
| Durable, `Quorum` acks | 475 MB/s | 107 MB/s (4.4× lower) |

Figures are payload accepted by the brokers. See
[v0.6.0 performance](https://docs.getfelix.dev/features/v060-performance/).

The options below apply to both clients except where a section says otherwise.

## Loading Order

`ClientConfig::from_env_or_yaml(quinn, config_path)` uses:
- Optimized defaults first
- Environment variables next
- YAML overrides last (if provided by `config_path` or `FELIX_CLIENT_CONFIG`)

If a YAML path is provided and cannot be read or parsed, it returns an error. The file is read
with the same rules as the broker's (only `true`/`false` are booleans, `<<` is
not a merge key); see
[Configuration](../docs-site/src/content/docs/reference/configuration.md#how-the-file-is-read).
Unknown keys are ignored here, unlike in the broker.

## Config File Path

Set `FELIX_CLIENT_CONFIG` or pass a path into `ClientConfig::from_env_or_yaml(...)`.

Example:
```rust
let quinn = QuinnClientConfig::with_root_certificates(roots)?;
let cfg = ClientConfig::from_env_or_yaml(quinn, Some("client.yml"))?;
```

## Options

### How many connections a `Connection` holds

`Connection::connect` keeps one pool per kind of traffic. The pool sizes below
are ceilings. A pool opens a connection only when a stream needs one, one
stream per connection until the pool is full; after that, new streams share the
least-loaded connection.

| Pool | Opened | Default |
|---|---|---|
| Publish | At connect: `publish_conn_pool` connections carry the publish streams | 4 |
| Event | One per subscription (or other request stream), up to `event_conn_pool` | 0 to 8 |
| Cache | All of `cache_conn_pool` on the first cache request | 0 or 8 |

So with the defaults, a client that only publishes holds 4 connections to its
broker (5 once it publishes by key, since it asks the stream's width over the
event pool), a client with one subscription holds 5, and a client using all
three holds up to 20. `Connection::connection_count` reports the current number.

This matters for the broker's per-address cap (`FELIX_MAX_CONNECTIONS_PER_IP`,
default 512), which counts every connection from one host. At 5 connections per
subscriber, about 100 default subscribers fit behind one address; at 20, about 25.
Clients sharing a host or a NAT address can lower `publish_conn_pool` (a
subscriber publishing little loses nothing with `1`) or use one `Connection`
with several subscriptions instead of many connections. A `Client` holds one
connection per broker, plus one per further listener once it publishes, and more
only under heavy stream load (see "Cluster Client Connections").

### Publish Parallelism

- `publish_conn_pool` (env: `FELIX_PUB_CONN_POOL`)
  - Number of QUIC connections for publish lanes, all opened at connect.
- `publish_streams_per_conn` (env: `FELIX_PUB_STREAMS_PER_CONN`)
  - Number of bidirectional publish streams per connection.
- `publish_chunk_bytes` (env: `FELIX_PUBLISH_CHUNK_BYTES`)
  - Chunk size for large publish writes.
- `publish_queue_depth` (env: `FELIX_PUBLISH_QUEUE_DEPTH`)
  - Bounded request queue per publish worker. Default: `64`.
- `publish_inflight_bytes` (env: `FELIX_PUBLISH_INFLIGHT_BYTES`)
  - Shared byte budget across all publish workers. Default: `4194304` (4 MiB).
  - Publishers wait for budget before enqueueing. A single publish larger than the
    budget waits until nothing else is in flight and then takes all of it, so it
    goes out alone; the frame cap (`max_frame_bytes`) is what bounds its size.
  - An acked publish holds its budget until the broker's ack arrives (acked
    publishes are pipelined on the stream), so the budget also caps acked
    data in flight as well as data queued for writing.
  - Sizing it: once the broker is busy, more data in flight adds no
    throughput, only waiting. By Little's law the wait is bytes in flight ÷
    throughput, so halving the budget past that point halves ack latency at the
    same throughput. Raise it only while throughput still rises with it. The
    [v0.6.0 performance write-up](../docs-site/src/content/docs/features/v060-performance.md)
    works the numbers.
- `publish_sharding` (env: `FELIX_PUB_SHARDING`)
  - Sharding mode across publish streams.
  - Values: `rr` or `hash_stream`.
- `connect_timeout` (env: `FELIX_CONNECT_TIMEOUT_MS`, YAML `connect_timeout_ms`)
  - Longest one connect to a broker may take before it errors. Default: 10 s. The first token fetch from a
    `token_provider` is not counted; it is cut off at 30 s. A refetch after a broker refuses the token
    happens in the handshake and does count.
    A cluster client dials addresses in turn, so a reconnect can take up to
    that many times this, and is capped at three times it in all. The same limit
    bounds each request/response step of topology, shard-count and subscribe
    exchanges.
- `finish_timeout` (env: `FELIX_FINISH_TIMEOUT_MS`, YAML `finish_timeout_ms`)
  - Longest `finish` waits for queued publishes to settle and the broker to
    close each stream. On expiry the streams are aborted and it errors.
    Publishes still waiting for an ack then fail and are unconfirmed: they may
    or may not have been committed, so resend them (at least once). Buffered
    `AckMode::None` data is lost. `Client::finish` finishes brokers
    together, the connections it has replaced included, so the total is about
    one timeout. It also fails, on this and every later call, if a
    replaced connection could not be flushed and had ever sent an
    `AckMode::None` publish, however long before. The outcome of those
    records is then unknown: they may have been delivered. Default: 60 s.
- `publish_shard_streams` (env: `FELIX_PUB_SHARD_STREAMS`)
  - Most publish streams a client opens per broker for one shard each,
    beside the pool. Default: `4`. `0` turns them off. The first
    four shards seen per broker (across all streams) get a stream each; later
    shards use the pool, where a stalled shard takes slots from the pooled
    stream's publish window. When the broker also grants
    `FEATURE_PUBLISH_ANSWER_ON_COMPLETION`, it answers plain acked publishes
    as they complete and the writer keeps sending while one is outstanding,
    so the stalled shard's answers do not hold back the others'.
    To isolate every shard, raise it to the total number of shards published
    to on a broker.
  - Each publish goes on its shard's own stream, so a shard stalled on the
    broker uses up only its own publish window, and one stream's shards spread over the
    client's connections and listeners. Opened on the shard's first publish,
    on the least-loaded connection, and kept. Shards past the cap use the
    pool: one pooled stream for all of them when the broker has one listener,
    or one per listener when it has several, with the shards taking turns over
    those. Only with `hash_stream`. A plain `Connection` learns a stream's width
    from the broker on its first keyed publish to it; a `Client`
    already knows it. The
    width is declared ahead of keyed batches and checked by the broker, and
    asked again every 5 s, so a stream created again at another width is
    picked up.

### Cache Parallelism

- `cache_conn_pool` (env: `FELIX_CACHE_CONN_POOL`)
  - Most QUIC connections for cache operations. All of them, with their
    streams, open on the client's first cache request.
- `cache_streams_per_conn` (env: `FELIX_CACHE_STREAMS_PER_CONN`)
  - Streams per cache connection.

### Event (Subscribe) Parallelism

- `event_conn_pool` (env: `FELIX_EVENT_CONN_POOL`)
  - Most QUIC connections for subscriptions and their event streams. Each new
    subscription opens one until the pool is full, then shares the least-loaded.
- `client_sub_queue_capacity` (env: `FELIX_CLIENT_SUB_QUEUE_CAPACITY`)
  - Per-subscription delivery queue depth. Default: `256`.
- `client_sub_queue_policy` (env: `FELIX_CLIENT_SUB_QUEUE_POLICY`)
  - Behavior when the delivery queue is full: `block`, `drop_new`, or `drop_old`. `drop_old`
    behaves as `drop_new`: the arriving event is dropped, not the oldest.
  - Default: `drop_new`, which bounds latency and exposes overload through dropped-event telemetry.
  - Applies to live records only. History replayed by `subscribe_from` (records below the
    subscription's `live_offset`) always waits for room, so a replay is never dropped.

### QUIC Flow Control Windows

- `event_conn_recv_window` (env: `FELIX_EVENT_CONN_RECV_WINDOW`)
- `event_stream_recv_window` (env: `FELIX_EVENT_STREAM_RECV_WINDOW`)
- `event_send_window` (env: `FELIX_EVENT_SEND_WINDOW`)
- `cache_conn_recv_window` (env: `FELIX_CACHE_CONN_RECV_WINDOW`)
- `cache_stream_recv_window` (env: `FELIX_CACHE_STREAM_RECV_WINDOW`)
- `cache_send_window` (env: `FELIX_CACHE_SEND_WINDOW`)

All window values are raw bytes.

### Safety / Limits

- `event_router_max_pending` (env: `FELIX_EVENT_ROUTER_MAX_PENDING`)
  - Max pending subscription registrations/streams held by the event router.
- `max_frame_bytes` (env: `FELIX_MAX_FRAME_BYTES`)
  - Hard cap on any single frame length.

### Cluster Client Connections

A `Client` holds one connection per broker and multiplexes every kind of
stream on it, so the `*_conn_pool` sizes above do not decide how many
connections it opens. They still decide how many publish and cache *streams*
it runs: `publish_conn_pool * publish_streams_per_conn` publish writers and
`cache_conn_pool * cache_streams_per_conn` cache workers, all placed on the
shared connection.

A broker with several listeners (`FELIX_QUIC_LISTENERS`) is the exception. The
client opens each publish stream when a publish first needs it, on the listener
carrying the fewest of its publish streams, and connects to that listener if it
has not yet. What a client holds per broker:

| Client | Broker with 1 listener | Broker with 4 listeners |
| --- | --- | --- |
| Subscribes, or uses the cache or groups | 1 | 1 |
| Publishes to one shard | 1 | 1 or 2 |
| Publishes to many shards or streams | 1 | up to 4 |

Many publishers behind one address (a NAT gateway, or many processes on a host)
count together against the broker's `FELIX_MAX_CONNECTIONS_PER_IP`, 512 by
default. At four connections each, 128 such clients reach it. Raise the cap, or
set `cluster_conn_pool` to `1`.

See `docs/multi-node-client.md` ("Connections").

- `cluster_conn_pool` (env: `FELIX_CLUSTER_CONN_POOL`)
  - The most connections a cluster client opens to one broker. It starts with
    one. It adds one for each further listener its publishes use, and otherwise
    only when the existing ones are saturated. `1` keeps every client on one
    connection and one listener. Default: `8`.
- `cluster_streams_per_conn` (env: `FELIX_CLUSTER_STREAMS_PER_CONN`)
  - Streams one of those connections carries before another is opened beside
    it. The broker's QUIC stream credit is the other trigger, whichever comes
    first. Default: `1024`.

### Bench / Telemetry

- `bench_embed_ts` (env: `FELIX_BENCH_EMBED_TS`)
  - Enables embedding publish timestamps into payloads for end-to-end latency histograms.

## YAML Example (Optimized Defaults)

```yaml
publish_conn_pool: 4
publish_streams_per_conn: 2
publish_chunk_bytes: 16384
publish_queue_depth: 64
publish_inflight_bytes: 4194304
publish_sharding: "hash_stream"
cache_conn_pool: 8
cache_streams_per_conn: 4
event_conn_pool: 8
cluster_conn_pool: 8
cluster_streams_per_conn: 1024
client_sub_queue_capacity: 256
client_sub_queue_policy: "drop_new"
event_conn_recv_window: 268435456
event_stream_recv_window: 67108864
event_send_window: 268435456
cache_conn_recv_window: 268435456
cache_stream_recv_window: 67108864
cache_send_window: 268435456
event_router_max_pending: 16384
max_frame_bytes: 16777216
bench_embed_ts: false
```

## Notes

- Client throughput is gated by publish parallelism. A single connection with one stream will bottleneck regardless of broker tuning.
- The shared in-flight byte budget prevents additional publish streams from multiplying hidden backlog.
- `publish_sharding=hash_stream` preserves per-stream ordering while spreading across workers; `rr` is best for uniform, high-concurrency loads.
- When the broker binds several listeners (`FELIX_QUIC_LISTENERS`), one client's publishes to a wide stream spread over all of them. Each listener gets about the same number of the client's shards: 12 each for a client publishing to 48 shards of a stream on a broker with four. A shard always uses one connection within a client. Which listener a client picks first is random, and so is a `Connection`'s `hash_stream` seed, so separate clients publishing the same stream land on different listeners.
- A listener port the client cannot reach is skipped. Publishes that would use it wait for at most the first 250 ms of the dial, then go over a connection that is already up. After a minute the client may try the port again, but only when it opens another publish stream. Shards that already have a stream do not move.
- If connecting to a listener takes more than 250 ms, the first burst of shards stays on the first connection. Connections to further listeners are not closed when idle.
