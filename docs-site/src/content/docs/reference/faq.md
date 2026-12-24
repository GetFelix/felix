---
title: "Frequently Asked Questions"
---

If these answers ever disagree with the
[status table](/getting-started/what-felix-is-for/), trust the table.

## What is Felix?

A distributed data backend that serves streams (pub/sub), work queues
(consumer groups), and a key-value cache, all as readings of one replicated
append-only log, reached over QUIC. The design optimizes for predictable
tail latency, high fanout, and strict slow-consumer isolation. The
[overview](/getting-started/overview/) is the ten-minute version.

## Is Felix production-ready?

Not yet: it's pre-1.0, so APIs can still change between releases, and it hasn't
had an external security review. Quite a lot works: multi-broker clusters, durable replicated
streams, quorum acknowledgement, failover, consumer groups, the log-backed
cache, and OIDC auth with RBAC. It is tested hard, including fault-injection
suites. Releases are tagged (the newest is v0.8.0) and publish container images, but
there is no second implementation of anything, and the faults it is proven
against are the ones a single machine can produce.
It's ready for evaluation, prototyping and benchmarking.

## How is Felix different from Kafka?

The two have different priorities. Kafka is a durable log first: everything is
persisted, consumers pull, latency is a throughput trade-off, and the
ecosystem is enormous. Felix puts latency and fanout first: streams can be
ephemeral (no disk on the hot path), each subscriber is isolated, and the
same log also serves cache and queue semantics so you run one system instead
of three.

Use Kafka when you need long retention, stream processing, or its connector
ecosystem. Felix keeps durable logs and replays by offset, but what a client
can read is bounded by one machine's disk: nothing copies segments off a broker
before retention deletes them. It is built for live distribution, not for being
your system of record.

Felix also speaks part of Kafka's wire protocol, so you don't have to pick one at the client. See the next question.

## Can I use my Kafka clients with Felix?

Producers, yes. Consumers, if they assign their own partitions. With
`FELIX_KAFKA_LISTEN` set, every broker serves the Kafka protocol and each
durable stream is a topic named `<namespace>.<stream>`, with one partition per
shard and Felix's own offsets. A Kafka producer can write to it with any
compression codec and any `acks`, and an idempotent producer's re-sends are
recognised even after a leader failover. A consumer that calls `assign()` and
keeps its own offsets can read it. This is tested with kcat (librdkafka).

What does not work is anything built on consumer groups or transactions:
`subscribe()` with a `group.id`, committed offsets, `transactional.id`, and so
Kafka Connect, Kafka Streams, ksqlDB, Debezium and MirrorMaker. Felix refuses those with an error that says why instead of leaving them
hanging. The Kafka listener stores record keys and headers only with
`FELIX_KAFKA_RECORD_HEADERS=true`, and drops them otherwise. The whole picture,
with use cases and troubleshooting,
is on [Kafka compatibility](/features/kafka/).

## How is Felix different from Redis?

Redis is a data-structure server with basic pub/sub bolted on. Felix is a
log with a cache reading. If you need sorted sets, Lua, or transactions,
that's Redis. If you need high-fanout delivery with per-subscriber isolation,
a cache whose changes you can watch (with offsets, so reconnects are
gapless), and durable counters, and you'd rather not operate a broker and a
cache separately, that's what Felix is for.

## Why QUIC instead of TCP?

Mostly for one reason: streams multiplex over a connection without
head-of-line blocking, so a retransmission for one subscription never stalls
another. Beyond that: TLS 1.3 is part of the protocol (no unencrypted mode
to misconfigure), handshakes are one round trip, and flow control exists per
stream as well as per connection, which is where Felix's backpressure story
starts. The trade-off is small: some networks block UDP, and
TCP has better debugging tooling. Details in
[QUIC Transport](/features/quic-transport/).

## How does Felix handle backpressure?

At every level, and always with a bound. QUIC has flow-control windows per connection
and per stream. The publish queue is bounded, and overflowing it returns an error you can see, and nothing buffers without limit. Each subscription has a bounded queue whose
overflow policy (drop-new by default) is the isolation mechanism: a slow
subscriber loses its own events instead of slowing anyone else. See
[Publish/Subscribe](/features/pubsub/) for the full story and the
policy trade-off.

## What is ephemeral vs durable storage?

Per stream. An ephemeral stream lives in memory: lowest latency, lost on
restart, right for data whose old values are worthless. A durable stream
(`durable: true`, and the broker must run with `FELIX_DURABLE_STORAGE_DIR`)
writes every record to a segmented, CRC-checked, crash-safe log, and
subscribers can replay from any retained offset. By default a publish to a
durable stream is acknowledged after the write, under the fsync policy (with
the default `periodic` fsync the bytes are in the log file, so they survive a
broker crash). `FELIX_ACK_ON_COMMIT` does not change that for a durable stream, and a
`Quorum` stream waits for a majority (see
[`ack_on_commit`](/reference/configuration/#ack_on_commit)). A stream
marked durable on a broker without a storage dir is rejected, not silently
downgraded.

Retention is available and off by default. Set a stream's `retention`, or
`FELIX_DURABLE_RETENTION_BYTES` / `FELIX_DURABLE_RETENTION_SECONDS` for every
stream that sets none, or a log grows until the disk ends. See
[Durable Storage](/architecture/durable-storage/).

## How does clustering work?

Streams and caches are split into shards. The control plane picks the brokers
that hold each shard by rendezvous hashing, and brokers follow its assignment
feed. Each durable shard is its own Raft group of those copies. The group's
leader accepts the shard's writes, and a broker that receives a write for a
shard it doesn't lead forwards it or redirects the client. A `Quorum` stream's
publish is acknowledged once a majority holds it. When a leader is lost, the
group elects another among its copies, without the control plane. An in-memory
stream has one owner and is not replicated.

A broker that joins takes shards from any broker leading more than its
share, and a drained broker hands off everything it leads before it is
removed. Both go through a staged handoff so a shard is never served by a
broker that has not seen its log (see
[Adding, draining and removing brokers](/deployment/scaling/)).

A follower can serve subscriptions and history reads, from what it has
committed, and keyed cache watches. Cache gets and consumer groups are served by
the shard's leader.

## What about exactly-once?

Not implemented, and not planned as a delivery guarantee. Felix offers
at-most-once (plain subscriptions) and at-least-once (durable streams and
consumer groups). Deduplication has to live in the application anyway,
because only it knows what makes two records "the same". Put it there, keyed on
something the record carries.

## What latency should I expect?

Measured numbers live in one place, [Benchmarks](/features/benchmarks/),
with methodology. The shape of it: single-message publish-and-ack round
trips are low hundreds of microseconds on loopback, cache operations
similar, and batched throughput runs trade per-message latency for rate.
Always benchmark release builds (`--release`). Debug builds are 10 to 100 times
slower and tell you nothing.

## What's the most important tuning knob?

For latency under load, `FELIX_EVENT_BATCH_MAX_DELAY_US`: the longest an
event waits for its batch to fill once events arrive faster than the broker
drains them. An idle subscriber's events are sent without waiting. For
throughput, `FELIX_EVENT_BATCH_MAX_EVENTS` and its byte sibling. For memory,
the flow-control windows (`FELIX_*_RECV_WINDOW`), since window × connections
bounds in-flight data. The
[environment variable reference](/reference/environment-variables/)
has the full list with defaults. Change a knob only after you have measured.

## Can I run Felix in Docker or Kubernetes?

Yes to both. See [Docker Compose](/deployment/docker-compose/) and
[Kubernetes](/deployment/kubernetes/). Each release publishes images to
`ghcr.io/getfelix/felix-broker:<version>` and
`ghcr.io/getfelix/felix-controlplane:<version>`. The Helm chart is not published,
so install it from `deploy/helm/felix` in the repository. The
broker ships what an orchestrator expects: `/live` and `/ready` that answer
different questions, and a bounded drain on SIGTERM
([graceful shutdown](/deployment/graceful-shutdown/)).

## How do I monitor Felix?

Prometheus metrics on the metrics endpoint (`/metrics`), structured logs via
`RUST_LOG`, and optional OTLP tracing. The [observability page](/features/observability/) shows which metrics answer which operational
questions.

## How is Felix secured?

Every QUIC connection uses TLS 1.3; the control-plane API is plain HTTP until
you give it a certificate. The control plane does OIDC token exchange and
issues tenant-scoped EdDSA tokens. The broker enforces RBAC, with delegation
rules that prevent privilege escalation. Broker-to-broker traffic uses mTLS, bound to the
node id, when certificates are configured. From 0.9, not released yet, brokers
can encrypt durable shards at rest: it is off by default, and needs a
[root key](/reference/environment-variables/#felix_encryption_root_key_file) on
the brokers and the control plane and an encryption key for each tenant.
Not built: end-to-end payload encryption, audit logging of data access (the
[audit log](/security/audit-log/) records control-plane changes). The
[security page](/security/) states each plainly.

## Can I grant stream access by IdP group instead of per-user?

Yes. Configure `groups_claim` for the tenant issuer, then bind RBAC roles to
`group:<issuer>#<name>` subjects. During token exchange, Felix maps incoming
group claims to those subjects, scoped by the token's issuer, and evaluates
role permissions:

- grouping: `g, group:https://login.example.com#g1, role:reader, tenant-a`
- policy: `p, role:reader, tenant-a, stream:tenant-a/payments/*, stream.subscribe`

## Will there be clients for other languages?

Rust, Python, TypeScript, C and C# ship today. Python and TypeScript are
bindings over the Rust client, and the C# SDK (`sdks/dotnet`) binds the C ABI
instead of reimplementing anything. Each passes every required scenario in
the client conformance catalogue, and CI is gated on it. Go is not
started; it would bind the C ABI too. `felix-capi`, the [C ABI](/clients/c/), covers connect,
publishes, subscriptions, consumer groups on a shard, caches, counters and
watches, atomic commits, conditional publishes and idempotent producers, all
asynchronous through callbacks. It also has the sharded group, the group stream admin calls, and the record publisher and timestamp fields.
The wire protocol is language-neutral and documented precisely so other languages can use it (see [Wire Protocol](/architecture/wire-protocol/)), and a
conformance runner exists to check an implementation against it.

## Why won't the broker start? / Why is latency high? / Connection issues?

The [troubleshooting guide](/reference/troubleshooting/) covers these
with commands. The three most common answers: you're running a debug build
(use `--release`), a firewall is dropping UDP on the broker port, or
`FELIX_EVENT_BATCH_MAX_DELAY_US` is set high and your load keeps the
subscriber busy enough that batches wait for it.

## How do I contribute?

Fork, branch, make the change with tests, run `task lint` and `task test`,
open a PR. The [contributing guide](/development/contributing/) has
the details, and [How Felix Works](/development/how-felix-works/) is
the fastest way to build a mental model of the codebase.
