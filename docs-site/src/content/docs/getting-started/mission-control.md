---
title: "Mission Control UI"
description: "Run felixctl ui to open the local Mission Control web console: live broker metrics and charts, an interactive benchmark runner, stream tailing, cache watches, shard placement, and RBAC inspection."
---

`felixctl ui` serves **Felix Mission Control**, a self-contained web console
embedded directly in the `felixctl` binary. It runs locally against your active
context, requires no external Prometheus, Grafana, or Node.js process, and keeps
every token and TLS key inside `felixctl`.

![Felix Mission Control cluster overview with live 1 Hz broker telemetry sparklines](/mission-control/overview-dark.png)

## What is included

- **Cluster overview and live telemetry**: broker readiness, shard health, fleet
  feature status, and a live 1 Hz telemetry strip showing publish rate, delivery
  rate, total bandwidth, and slow-consumer drops or errors.
- **Built-in live metrics and charts**: real-time SVG time-series charts scraped
  directly from each broker's `/metrics` endpoint at 1 Hz (message throughput,
  bandwidth in MB/s, durable log appends and fsync latency, slow-consumer drops,
  per-broker breakdown, per-tenant traffic, and optional control-plane metrics).
- **Interactive benchmark runner**: run `felix-loadgen`'s real `ingest`,
  `latency`, `fanout`, and `cache` workloads directly from the browser with
  one-click presets, live cluster throughput charts, p50 / p99 / p99.9 / max
  latency percentile bars, cancellation, run comparison history, and Copy CLI.
- **Data plane workbench**: live SSE stream tailing, bounded history reads and
  timestamp lookups, ad-hoc publishing, versioned cache reads/writes with CAS,
  live gap-free cache watches, atomic counters, and consumer group controls
  (create, seek, redrive, and discard dead letters).
- **Operator controls**: broker leader-share meters and inline-confirmed drain,
  placement pause/resume, a dry-run shard move workbench, and Governance Access
  (RBAC policies and role groupings) plus Audit log inspection.

## Start in 60 seconds

Mission Control uses the same `felixctl` context as every CLI subcommand. Pick
either path below.

### Option A: Against the Docker Compose dev stack

Start the development stack from [Quickstart](/getting-started/quickstart/) and
register a local context:

```bash
curl -fsSLO https://raw.githubusercontent.com/GetFelix/felix/v0.8.1/compose.yaml
docker compose up -d
docker compose logs felix-dev-ready
```

Copy the development credentials out of the broker and create the context:

```bash
docker compose exec -T felix-broker cat /var/lib/felix/client.jwt > felix-dev.jwt
docker compose exec -T felix-broker cat /var/lib/felix/controlplane.jwt > felix-dev-cp.jwt
docker compose exec -T felix-broker cat /var/lib/felix/broker-cert.pem > felix-dev.pem

felixctl context add felix-dev \
  --brokers 127.0.0.1:5000 \
  --tenant dev \
  --token-file felix-dev.jwt \
  --ca-file felix-dev.pem \
  --controlplane-url http://127.0.0.1:8443 \
  --controlplane-token-file felix-dev-cp.jwt \
  --use
```

Launch Mission Control and open it in your browser. The compose stack exposes
broker metrics on `127.0.0.1:8080` (the default `--metrics-port`) and control
plane metrics on `127.0.0.1:8081`:

```bash
felixctl ui --controlplane-metrics http://127.0.0.1:8081 --open
```

### Option B: Against a local three-node `felix-cluster`

From a checkout of the repository, start a three-broker cluster with Raft
replication:

```bash
cargo run --release -p felix-cluster -- up --nodes 3
```

In a second terminal, create a context from the session file and pass each
broker's metrics port (since `felix-cluster` binds random local ports for each
broker):

```bash
S=${TMPDIR:-/tmp}/felix-cluster.json
cat $(jq -r '.nodes[].cert_file' "$S") > brokers.pem
jq -r .client_token "$S" > token.jwt

felixctl context add local \
  --brokers "$(jq -r '[.nodes[].client_addr] | join(",")' "$S")" \
  --tenant "$(jq -r .tenant_id "$S")" \
  --namespace "$(jq -r .namespace "$S")" \
  --token-file token.jwt \
  --ca-file brokers.pem \
  --controlplane-url "$(jq -r .control_plane "$S")" \
  --controlplane-token "$(jq -r .admin_token "$S")" \
  --use

METRICS_ARGS=$(jq -r '.nodes[] | "--broker-metrics \(.node_id)=http://\(.metrics_addr)"' "$S")
felixctl ui $METRICS_ARGS --open
```

`felixctl ui` prints `http://127.0.0.1:8090` and starts serving immediately.

## Built-in live metrics and charts

Open **Metrics** in the left navigation to inspect real-time broker telemetry
without running Prometheus or Grafana.

![Live 1 Hz broker metrics charts showing message throughput, bandwidth, durable storage, and per-broker breakdown](/mission-control/metrics-live.png)

Every second, `felixctl ui` scrapes `/metrics` from each registered broker and
maintains a 3-minute in-memory ring buffer:

- **Discovery**: by default `felixctl ui` queries the control plane's
  `/v1/nodes` list and scrapes `http://<broker-host>:<--metrics-port>/metrics`
  (port `8080` by default). Use `--broker-metrics NODE=URL` (repeatable) when
  brokers bind non-default ports or sit behind local port-forwards.
- **Interactive charts**: switch between `60s` and `3m` windows, pause or resume
  the live stream, and hover any chart to inspect exact values at any second.
- **Per-broker and per-tenant tables**: click any broker row to jump straight to
  its node detail view and shard assignments.
- **Control plane metrics**: pass `--controlplane-metrics URL` to add placement
  lease state, unplaceable or under-replicated shard counts, metadata Raft term
  and log index, and auth refusals.

## Interactive benchmark runner

Open **Benchmark** in the left navigation to run real workloads against your
cluster and watch the live throughput chart surge as records flow.

![Interactive benchmark runner executing felix-loadgen workloads with live cluster throughput and latency percentile bars](/mission-control/benchmark-runner.png)

1. Pick a scenario tab (**Ingest**, **Latency**, **Fanout**, or **Cache**) or
   click one of the **Quick presets** (`Quick latency`, `3s ingest burst`,
   `10x fanout`, `Cache put/get`).
2. Select a target stream or cache from the current namespace and adjust
   payload size, batch size, concurrency, or subscriber fanout.
3. Click **Run benchmark**. Mission Control executes the same `felix-loadgen`
   engine as [`felixctl bench`](/getting-started/felixctl/#benchmarks) while
   streaming elapsed progress and updating the live cluster throughput chart.
4. Inspect the headline throughput (`msg/s` or `op/s` and `MB/s`), the
   `p50` / `p99` / `p99.9` / `max` latency distribution bars, and the expandable
   raw `felix-loadgen` JSON.
5. Every run stays in the **Run comparison history** table for the session so
   you can compare payload sizes, batching, and fanout side by side, or click
   **Copy CLI** to reproduce the exact `felixctl bench` command in CI.

Only one benchmark runs at a time, and an active run can be cancelled at any
moment with **Cancel run**. Remember that runs against a loopback cluster on a
laptop reflect local scheduling rather than multi-AZ network latency; see
[Performance](/features/performance/) for production measurements.

## Inspecting streams, caches, and shard placement

- **Streams**: open any stream to start a live SSE tail, read bounded offset
  ranges, jump to a timestamp, or publish test records with routing keys and
  headers.
- **Caches**: read and write versioned keys with compare-and-swap (`If-Absent`
  or `Expected Version`), increment atomic counters, and stream gap-free
  retained or prefix watches over SSE.
- **Shards and Nodes**: inspect per-shard Raft state and active subscriptions,
  preview shard moves with **Dry run** before committing, pause or resume
  placement, and drain brokers with inline confirmation.

![Streams live SSE tail and record inspector](/mission-control/streams-live-tail.png)

## Flags and security model

`felixctl ui` is built for local operator use with strict browser defences:

| Flag | Default | Purpose |
| --- | --- | --- |
| `--bind ADDR` | `127.0.0.1:8090` | Listen address. Non-loopback addresses are refused unless `--allow-remote` is set. |
| `--open` | off | Open the console URL in your default browser once listening. |
| `--allow-remote` | off | Allow binding to a non-loopback address. Anyone reaching the port acts with the context's credentials. |
| `--metrics-port PORT` | `8080` | Default broker Prometheus metrics port. |
| `--broker-metrics NODE=URL` | none | Override the metrics base URL for a specific broker. Repeatable. |
| `--controlplane-metrics URL` | none | Optional control plane metrics base URL. |

Every response carries a strict Content-Security-Policy (`default-src 'self'`,
zero inline scripts or styles, zero third-party requests), DNS-rebinding `Host`
verification, and `X-Felix-UI: 1` plus same-origin CSRF checks on every
mutating endpoint (publishing, cache writes, drains, moves, and starting or
cancelling benchmarks). Tokens and private keys never appear in `/api/session`
or any browser payload. Metrics targets are resolved strictly from CLI flags
and registered cluster nodes.

See the [`felixctl ui` command reference](/reference/felixctl/#felixctl-ui) for
every global flag and context option.
