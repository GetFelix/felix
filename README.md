<p align="center">
  <img src="https://raw.githubusercontent.com/GetFelix/felix/main/docs/assets/felix-yarn.svg" alt="Felix logo" width="360" />
</p>

Felix is a replicated log over QUIC that serves streams, caches and queues from one system.

**Try it in about a minute.** You need Docker or Podman. This starts a control plane and a broker
with development credentials, publishes three records and reads them back:

```bash
curl -fsSLO https://raw.githubusercontent.com/GetFelix/felix/main/compose.yaml
docker compose up -d                                   # Podman: PODMAN_COMPOSE_PROVIDER=docker-compose podman compose up -d
docker compose run --rm felixctl pub orders 'hello' --count 3
docker compose run --rm felixctl sub orders --from earliest --count 3
docker compose down -v                                 # when you are done
```

The `sub` prints `hello` three times and exits. The stack runs the latest stable release images
that `compose.yaml` pins, and its credentials are for local use only. See
[Docker Compose](https://docs.getfelix.dev/deployment/docker-compose/#try-it-in-one-command).

**Next:** the [Quickstart](https://docs.getfelix.dev/getting-started/quickstart/) has the Rust client and a
three-node cluster, and the rest is at [docs.getfelix.dev](https://docs.getfelix.dev).

**Watch it survive a killed leader.** [See failover on your laptop](https://docs.getfelix.dev/next/getting-started/failover-on-your-laptop/)
starts three brokers, kills the leader mid-write, and checks from outside that no acknowledged write was lost
(`demos/failover/run.sh up`).

- **Fanout.** Each publish is encoded once, however many subscribers read it, and every subscriber has its
  own bounded queue. By default a slow consumer drops records instead of holding up a publisher or anyone else.
- **Streams, caches and queues.** A stream is the log read forward, a cache is its latest value per key, and a
  queue is a durable cursor over it, with one client, one wire protocol and one access model.
- **Replication.** Quorum acknowledgement and fenced failover, with the protocol model-checked
  in TLA+ and fault-injection tests that kill brokers and simulate power loss mid-write.

<p align="center">
  <a href="https://github.com/GetFelix/felix/actions/workflows/ci.yml">
    <img src="https://raw.githubusercontent.com/GetFelix/felix/badges-ci/ci.svg" alt="CI status" />
  </a>
  <a href="https://github.com/GetFelix/felix/actions/workflows/coverage.yml">
    <img src="https://raw.githubusercontent.com/GetFelix/felix/badges/coverage.svg" alt="Coverage" />
  </a>
  <a href="https://github.com/GetFelix/felix/releases">
    <img src="https://img.shields.io/github/v/release/GetFelix/felix?sort=semver&label=release" alt="Latest release" />
  </a>
  <a href="https://crates.io/crates/felix-client">
    <img src="https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fcrates.io%2Fapi%2Fv1%2Fcrates%2Ffelix-client&query=%24.crate.max_stable_version&prefix=v&label=crates.io&color=blue" alt="felix-client on crates.io" />
  </a>
  <a href="https://pypi.org/project/felix-client/">
    <img src="https://img.shields.io/pypi/v/felix-client?label=PyPI" alt="felix-client on PyPI" />
  </a>
  <a href="https://www.npmjs.com/package/felix-client">
    <img src="https://img.shields.io/npm/v/felix-client?label=npm" alt="felix-client on npm" />
  </a>
  <a href="https://www.nuget.org/packages/Felix.Client">
    <img src="https://img.shields.io/nuget/v/Felix.Client?label=NuGet" alt="Felix.Client on NuGet" />
  </a>
  <a href="https://github.com/GetFelix/felix/blob/main/LICENSING.md">
    <img src="https://img.shields.io/badge/license-AGPL--3.0%20%2B%20Apache--2.0-blue.svg" alt="License: AGPL-3.0 + Apache-2.0 (split, see LICENSING.md)" />
  </a>
  <a href="https://www.rust-lang.org/">
    <img src="https://img.shields.io/badge/rust%20min-1.97-blue" alt="Minimum supported Rust 1.97" />
  </a>
  <a href="rust-toolchain.toml">
    <img src="https://img.shields.io/badge/rust%20built%20with-1.100.0-blue" alt="Built and tested with Rust 1.100.0" />
  </a>
  <a href="https://docs.getfelix.dev">
    <img src="https://img.shields.io/badge/Documentation-8A2BE2" alt="Documentation" />
  </a>
</p>

---

Felix is pre-1.0, and APIs can still change between releases. The
[status table](https://docs.getfelix.dev/getting-started/what-felix-is-for/) marks what is
built and what is planned, per capability. Trust it when another page disagrees.

## How it works

A cluster runs two processes. Brokers hold the data and serve clients over QUIC. The control
plane holds the metadata in its own Raft group, with no external database, and places each
shard on brokers.

Every shard is one append-only log, and a stream, a cache and a queue are three ways of reading
it: forward by offset, through a key index, or through a cursor a consumer group shares. All
three share one durability, recovery, placement and replication path, and one framed protocol
(felix-wire) carries them.

![One append-only log per shard, read three ways: as a stream by offset, as a cache through a key index, and as a queue through a cursor shared by a consumer group.](docs/assets/one-log.svg)

From 0.8 each durable shard is a Raft group. A publish can wait for a quorum of the replica set
before it is acknowledged, and a shard whose leader dies elects a new one, also while the
control plane is down. The 0.7 releases replicate with leader leases and log shipping instead,
and 0.8 cannot read their data: see
[Upgrading to 0.8](https://docs.getfelix.dev/release-notes/upgrading-to-0-8/).

[`docs/overview.md`](docs/overview.md) is the whole system in ten minutes, and
[ARCHITECTURE.md](ARCHITECTURE.md) maps the code.
[An interactive 3D map](https://www.celesketch.com/p/dzthbpxkq4ggimzkad83e89a7e1b4c23) follows a
publish from the client through the broker, Raft replication and storage to fanout.

## Performance

The hot path is built for fanout and tail latency: a publish batch is encoded once whatever the
subscriber count, admission control is byte-budgeted at the client and the broker, and an
opt-in thread-per-core mode (`core_shards`) pins stream ownership to cores. On 0.6, measured on
Azure with TLS 1.3 on and no loss, Felix reached sub-millisecond p999 latency at low fanout,
millions of deliveries per second for small payloads, and several hundred MB/s for KB-sized
payloads at fanout 10 ([v0.6.0 Performance](https://docs.getfelix.dev/features/v060-performance/)).
The 0.8 numbers come from the release gate
([#2646](https://github.com/GetFelix/felix/issues/2646)), which has not passed yet.

[Performance tuning](https://docs.getfelix.dev/features/performance/) explains the knobs, and
[Benchmarks](https://docs.getfelix.dev/features/benchmarks/) the loopback harness. Building with
`--features telemetry` adds per-stage timings; default builds compile it out.

## What works today

- Multi-broker clusters with zone-aware placement, forwarding of publishes that reach the wrong
  broker, online rebalancing and broker drains, and automatic restore of a shard's replication
  factor when a broker is gone
- Durable log-structured storage with segments, indexes rebuilt from the data, torn-tail repair,
  and a refusal to start on interior corruption
- `Leader` or `Quorum` acknowledgement, failover to a replica that holds the log, idempotent
  producers that hold across a failover, and linearizable `Quorum` cache reads
- A log-backed cache with TTL, compare-and-set, counters and keyed watches
- Consumer groups: poll, acknowledge, redeliver, dead-letter and redrive
- Tenant-scoped tokens with RBAC and OIDC token exchange, mutually authenticated broker-to-broker
  QUIC (`FELIX_INTERNAL_TLS_CERT` / `_KEY` / `_CA`), and operator-supplied client certificates
  that are re-read on rotation
- A Kafka listener (`FELIX_KAFKA_LISTEN`) for producers and consumers that assign their own
  partitions. Consumer groups and transactions are refused, so Connect, Streams and ksqlDB do
  not work. See [Kafka compatibility](https://docs.getfelix.dev/features/kafka/)
- An MQTT 3.1.1 and 5.0 listener (`FELIX_MQTT_LISTEN`) for QoS 0 and 1 in clean sessions. See
  [MQTT](https://docs.getfelix.dev/features/mqtt/)
- Rust, Python, TypeScript, C and C# clients, and a Go client from 0.9. The others wrap the Rust client and are checked
  against the same conformance catalogue
- A Helm chart and `felixctl` for operating a cluster

## Not built yet

- Tiered storage: copying sealed segments to a directory or an object store, and reading them
  back. A broker refuses to start with `FELIX_DURABLE_OFFLOAD_DIR` set
- Cross-region bridges beyond keeping a stream's replicas in its region
- Audit logging of data access (control-plane changes are audited)
- MQTT QoS 2, retained messages and persistent sessions
- Go and mobile clients

Built for 0.9 and not in a release yet: encryption at rest for durable shards. It is off by
default, and needs a root key on the brokers and the control plane and an encryption key for
each tenant. The control plane's own store is not encrypted.

Not planned: end-to-end payload encryption (TLS covers each hop, and a client can encrypt its
own payloads) and compliance certification.

## Status

0.8.0 makes Raft the only replication engine, and removes the 0.7 one. What changed is in the
[changelog](CHANGELOG.md). 0.9 is the work toward 1.0:
stable wire, storage, client and config formats, a tested upgrade path, and a long-running
deployment as evidence.

Felix puts fanout, backpressure and isolation ahead of feature count, and a performance claim is
not made until it is measured.

## Docs

[docs.getfelix.dev](https://docs.getfelix.dev) covers the architecture, wire protocol,
configuration, environment variables and benchmarks, and walks contributors through the publish,
fanout and backpressure code. In the repository:

- [`docs/overview.md`](docs/overview.md): the system in ten minutes; start here
- [`ARCHITECTURE.md`](ARCHITECTURE.md) and [`CONTRIBUTING.md`](CONTRIBUTING.md): the code map and
  how to contribute
- [`docs/protocol.md`](docs/protocol.md) and [`docs/semantics.md`](docs/semantics.md): the wire
  protocol and delivery guarantees
- [`docs/projections.md`](docs/projections.md): what each reading of the log stores, and the
  test behind each claim
- [`docs/auth.md`](docs/auth.md), [`docs/broker-config.md`](docs/broker-config.md) and
  [`docs/client-config.md`](docs/client-config.md): auth and configuration
- [`docs/kafka-compatibility.md`](docs/kafka-compatibility.md) and
  [`docs/mqtt-compatibility.md`](docs/mqtt-compatibility.md): the Kafka and MQTT listeners

## Build from source

You need Rust 1.100.0 and [Task](https://taskfile.dev). Docker or Podman is optional; the
compose stack and the TLA+ checker use one (see
[Docker or Podman](https://docs.getfelix.dev/getting-started/containers/)).

```bash
cargo build --workspace
cargo run -p felix-broker-service     # a single broker, for development
cargo run -p felix-conformance        # the wire-protocol conformance runner
```

With no arguments the conformance runner drives a real broker over QUIC and checks publish,
subscribe and cache behaviour against the protocol. `verify <results.json>` checks another
client's results against the same catalogue.

## License

Felix uses a split license. The wire protocol (`felix-wire`), transport (`felix-transport`),
client SDK (`felix-client` and its Python, TypeScript, C ABI, C# and Go bindings) and the shared
types (`felix-common`) are Apache-2.0. The broker, the control-plane server and the test tooling
(including the conformance kit, which links the broker) are AGPL-3.0: running a modified Felix
as a network service means publishing your changes. See [LICENSING.md](LICENSING.md).

Copyright (c) 2026 Felix Authors
