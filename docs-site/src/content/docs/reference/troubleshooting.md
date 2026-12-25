---
title: "Troubleshooting Guide"
---

Each section covers a failure people hit, what it means and how to confirm it. Log lines
and errors are quoted as the broker prints them. For a running cluster with a
shard that will not serve, a follower that falls behind, or a client that is
refused, [Diagnosing a cluster](/deployment/diagnosing/) goes symptom by
symptom with `felixctl inspect`.

## The broker will not start

Run `felix-broker --print-config` with the same environment and config file.
It loads the configuration exactly as startup does and exits without binding
anything, so most of the refusals below show up there first. See
[Seeing what is in effect](/reference/environment-variables/#seeing-what-is-in-effect).

### No control-plane URL

```
Error: FELIX_CONTROLPLANE_URL must be set for auth
```

Every broker needs a control plane, a single broker included. Set
`FELIX_CONTROLPLANE_URL` (or `controlplane_url` in the config file). A broker
with `FELIX_NODE_ID` and no URL fails earlier with:

```
FELIX_NODE_ID is set but FELIX_CONTROLPLANE_URL is not; there is nowhere to register
```

### No node credential

```
FELIX_NODE_ID is set but no node credential was provided; set FELIX_NODE_TOKEN or FELIX_NODE_TOKEN_FILE
```

A cluster member presents a credential on every call to the control plane.
See `FELIX_NODE_TOKEN` and `FELIX_NODE_REFRESH_TOKEN_FILE` in the
[environment reference](/reference/environment-variables/#node-identity-and-membership).
A broker without `FELIX_NODE_ID` starts without one, but warns:

```
WARN FELIX_CONTROLPLANE_URL is set but no FELIX_NODE_TOKEN: the control plane will refuse the metadata sync, so no tenant, namespace, stream or cache will be learned from it
```

Clients of that broker then find no streams.

### No peer mTLS

```
this broker joins a cluster (FELIX_NODE_ID is set) without peer mTLS: anything that can reach FELIX_INTERNAL_BIND could act as a broker and rewrite replicas. Set FELIX_INTERNAL_TLS_CERT, FELIX_INTERNAL_TLS_KEY and FELIX_INTERNAL_TLS_CA, or set FELIX_INTERNAL_ALLOW_UNAUTHENTICATED=true if the internal port is reachable from brokers only
```

Give each broker a certificate whose DNS name is its `FELIX_NODE_ID`, signed by
a CA every broker trusts. Set `FELIX_INTERNAL_ALLOW_UNAUTHENTICATED=true` only
when a network policy keeps the internal port (default `0.0.0.0:5001`)
reachable from brokers alone.

### Port already in use

The broker binds three ports: client QUIC (`FELIX_QUIC_BIND`, UDP 5000), peer
QUIC (`FELIX_INTERNAL_BIND`, UDP 5001) and HTTP metrics and health
(`FELIX_BROKER_METRICS_BIND`, TCP 8080). The client and internal listeners must
not share a port, and that is refused at startup. Any other conflict is an
`Address already in use` error from the OS.

### A durable log refuses to open

A torn record at the end of the newest segment is repaired at startup. Damage
anywhere else is fatal, and the error names the shard, segment and position:
the broker refuses to start rather than silently lose acknowledged records. A
segment of a version this build does not read, older or newer, is refused the
same way, which is why a storage format upgrade does not roll back. See
[Durable Storage](/architecture/durable-storage/) and
[Upgrades](/deployment/upgrades/#storage-format-the-one-that-does-not-roll-back).

### The disk is full

A write or a log creation that finds no space fails with `storage full`, and
clients see `overloaded` with nothing written. `felix_storage_full_total`
counts them. Each new log reserves a whole segment up front
(`FELIX_DURABLE_SEGMENT_BYTES`, 256 MiB by default), and a stream shard with
consumer groups has three logs, so a disk can fill on the first group poll of
a new shard. Free space or lower the segment size. Nothing needs repairing.

A full disk also stops the broker's copies of the shards it can no longer write.
`felix_storage_disk_low` warns before that, and
[`FELIX_DISK_RESERVE_BYTES`](/reference/environment-variables/#felix_disk_reserve_bytes)
makes the broker refuse new data while some space is left. Clients then get
`overloaded` with reason `disk_low` until space is freed. See
[A broker's disk is filling](/deployment/diagnosing/#a-brokers-disk-is-filling).

## Clients cannot connect

A started listener logs its address:

```
INFO quic listener started addr=0.0.0.0:5000
```

If it says `127.0.0.1`, remote clients cannot reach it; set `FELIX_QUIC_BIND`.
QUIC runs over UDP, so check that firewalls, security groups and load
balancers pass UDP on the client port. TCP tools such as `nc -z` tell you
nothing about it.

A handshake that times out on some networks and not others is often path MTU.
On Linux, keep `FELIX_MTU_UPPER_BOUND` at or below 6,550. Above it, the kernel
rejects UDP GSO batches and delivery stalls for good (see
[`FELIX_MTU_UPPER_BOUND`](/reference/environment-variables/#felix_mtu_upper_bound)).

## Cluster problems

### The control plane refuses the heartbeat

```
WARN heartbeat failed; retrying with backoff error=heartbeat rejected (403 Forbidden): ... missing node.manage on node:broker-1 or cluster:*
```

The broker's credential lacks `node.manage` on its own node. Give it one that
grants `node.manage` on `node:<its FELIX_NODE_ID>` or `cluster:*`. A 401 means
the token is missing, malformed or expired. With a refresh token file the
broker renews its token before expiry, so check that the file is writable.

If registration itself is refused, the broker logs
`the control plane refused this identity; the broker is not a cluster member`
and exits. While heartbeats fail, `felix_broker_heartbeat_age_seconds` keeps
rising, and the broker stops serving its shards once its lease runs out.

### The data directory belongs to another control plane

```
ERROR the data directory was written under control-plane metadata group <old> but the control plane is group <new>; the control plane was recreated, so this data cannot be served under it. ...
ERROR the data directory holds data but records no control-plane metadata group ...
```

A broker with durable storage records the control plane's metadata group in
`controlplane_group` in its data directory the first time it starts, and
refuses to run against any other. The first message means the control plane was
recreated since, so the streams on disk belong to a catalog that no longer
exists. The second means the directory was written by a release that did not
record the group (0.7 or earlier) and the control plane was created fresh, so
nothing says which catalog it belongs to. A control plane upgraded in place
records that it held a catalog already, and its brokers adopt its group
instead. A running broker that is handed a snapshot or change-feed page from
another group refuses it, counts it in
`felix_broker_controlplane_group_mismatch_total` and stops.

The second message also appears after a restore that left `controlplane_group`
out. It names the path where the file belongs. If the directory holds shard
data, copy the file there from the broker's backup or its old data directory
and start the broker again. Do not wipe the directory.

If the control plane lost its volumes, restore its latest export with `import`
first: that brings back the old group id. An export taken before group ids
existed only lets the control plane adopt brokers that have no group record
yet. A broker that already names a group needs an export carrying that group's
id, so take an export after the upgrade records the identity.

Only if nobody needs this broker's data, stop the broker, wipe its whole data
directory and start it again. That deletes every stream, cache and counter copy
it holds, and a shard with no other copy is lost for good. The broker joins as a
new, empty broker and takes its shards from the others. See [upgrades](/deployment/upgrades/#a-recreated-control-plane).

### The broker waits for the control plane's identity

```
ERROR the control plane refused this node's identity lookup: the node token needs the node.view:cluster:* permission; retrying
WARN the control plane has no identity route: it is older than this broker and must be upgraded first; retrying
```

A broker with durable storage does not open it until the control plane says
which metadata group it is. The first message means the node token lacks
`node.view:cluster:*`: grant it. The second means the control plane runs an
older release: upgrade every control-plane member before the brokers. The
broker keeps retrying either way and starts once the control plane answers.

### FELIX_SHARD_ENGINE=hybrid is refused

```
FELIX_SHARD_ENGINE=hybrid is refused
```

Raft is the only shard engine. A broker or control plane started with
`FELIX_SHARD_ENGINE=hybrid` stops at start. Remove the variable, or set it to
`raft`; any other set value is refused too. A cluster
whose control plane recorded `hybrid` when it formed cannot be migrated: form a
new cluster on empty data directories. See
[Retired settings](/release-notes/upgrading-to-0-8/#retired-settings).

### This broker cannot run Raft

```
ERROR this broker has a cluster identity (FELIX_NODE_ID), so its durable stream shards run on Raft, but it needs the broker-internal listener (FELIX_INTERNAL_BIND)
```

A broker with a node id registers with the control plane, which places
shards on it beside brokers that run Raft, so it runs Raft or does not start.
Give it the setting the message names: the internal listener
(`FELIX_INTERNAL_BIND`), or a build with the `raft` cargo feature, which
release builds have. Durable storage is not required: a broker without
`FELIX_DURABLE_STORAGE_DIR` joins and is given only in-memory stream shards.

### A broker without durable storage stops at registration

```
ERROR the control plane refused this identity; the broker is not a cluster member error=node broker-4 has no durable storage (FELIX_DURABLE_STORAGE_DIR) and the control plane at ... predates brokers without it
```

The control plane is from a release that would place durable shards on a
broker with no disk. Upgrade every control-plane member, or give the broker
durable storage. A control plane that knows such brokers but has a member
below metadata level 54 refuses the registration with 409 until that member
is upgraded.

### A peer is refused

```
WARN refusing an internal peer: its certificate does not match the identity it claims claimed=broker-2 detail=the peer's certificate is not issued to broker-2
```

The connecting broker's certificate does not carry its `FELIX_NODE_ID` as a DNS
name. Other details are `the peer presented no certificate` (that broker runs
without peer mTLS) and `the peer's certificate does not parse`.

### Replication has stopped for a replica

Raft reports a stopped copy on the broker that holds it:
`felix_broker_raft_shards_stopped_on_storage_error` counts copies a storage
error such as a failed fsync stopped, and the `FelixRaftShardStopped` alert
fires when it stays above zero. The broker reopens the copy under a new copy id
once the disk takes writes, and the count clears when the copy hears a leader.
To see which shard and why, run `felixctl inspect shard` against that broker:
the role is `none`, and the detail names the term and the error.

On the leader, `felixctl inspect shard` lists every other member as `shipping`
or `stalled`. A member behind the leader's trimmed log is sent a snapshot, so it
is not a halt and needs no rebuild.

A value that stays above zero is a copy that cannot catch up. With one replica,
or when every copy stopped, the shard needs a re-form. Check the disk either
way. `GET /replication/halted` is not fed on Raft and stays empty.

### `shard_unavailable`

The error's `detail.reason` says why:

| `reason` | Meaning |
| --- | --- |
| `moving` | The shard's owner has released it for a move and its successor is not serving yet. Nothing was accepted. Retry after `detail.retry_after_ms`. |
| `not_assigned` | Placement has not assigned the shard. `felixctl placement plan` says why it is waiting. |
| `owner_unavailable` | The leader is known but not live or not reachable. |
| `not_ready` | The leader has not finished opening the shard. |
| `stale` | This broker's routing view is behind the request's. It resolves as the assignment feed arrives. |
| `fenced` | The broker no longer leads the shard. |
| `region_not_routable` | The leader is in a region this broker has no bridge to (`FELIX_REGION_BRIDGES`). |

A durable shard whose only copy of the log is on a broker that is down stays
unassigned until that broker returns. `felixctl placement abandon` gives
up its log and places it afresh, which loses data. See
[Moving shards by hand](/deployment/moving-shards/#abandoning-a-shards-log).

## Publishes are refused or slow

### `publish queue full`

```
publish queue full; retry in 10 ms
```

The error is `overloaded` with `detail.reason = "publish_queue_full"`. Nothing
was queued, so it is safe to retry. `felix_tenant_publish_queue_full_total`
shows which tenants are being refused. Raise `FELIX_BROKER_PUB_QUEUE_DEPTH`
(default `512`) or `FELIX_PUBLISH_QUEUE_WAIT_MS` (default `2000`), or add
brokers.

### High latency

- Run release builds. Debug builds are 10 to 100 times slower.
- `FELIX_EVENT_BATCH_MAX_DELAY_US` is the longest an event waits for its batch
  to fill, so it is the latency floor batching adds.
- `FELIX_DISABLE_TIMINGS=1` turns off per-stage timing collection.
- A batched benchmark run (`batch > 1`) measures throughput, not request
  latency.

### Subscribers miss events

The default overflow policy is `drop_new`: a slow subscriber loses its own
events instead of slowing anyone else. Durable streams deliver log offsets, so
a jump in offsets is a drop. See [Publish/Subscribe](/features/pubsub/), and
[Diagnosing a cluster](/deployment/diagnosing/#a-subscriber-misses-records) to trace where records were lost.

## Memory

In-flight data is bounded by the flow-control windows times the number of connections. To use less memory, lower them:

```bash
export FELIX_CACHE_CONN_RECV_WINDOW="134217728"        # 128 MiB
export FELIX_CACHE_STREAM_RECV_WINDOW="33554432"       # 32 MiB
export FELIX_EVENT_CONN_RECV_WINDOW="134217728"
export FELIX_BROKER_PUB_QUEUE_DEPTH="256"              # default 512
export FELIX_SUBSCRIBER_QUEUE_CAPACITY="128"           # default 512
export FELIX_BROKER_PUBLISH_INFLIGHT_BYTES="33554432"  # default 64 MiB
```

The broker's client listeners buffer at most `FELIX_BROKER_PUB_CONN_RECV_WINDOW`
of unread data per connection, 16 MiB by default.

## Containers

### Image and version

Images are `ghcr.io/getfelix/felix-broker:<version>` and
`ghcr.io/getfelix/felix-controlplane:<version>`. The binary has no `--version`
flag; the image tag is the version.

### Health check failing

The image's health check polls `http://127.0.0.1:8080/ready`. It fails while
the broker drains, which is intended, and it fails if
`FELIX_BROKER_METRICS_BIND` moves the metrics port. For orchestrator probes,
use `/ready` for readiness and `/live` for liveness.

### A shard directory was deleted, emptied or restored on its own

Don't. Stop the broker and replace or wipe its whole data directory
instead, so the broker gets a new storage id and rejoins through the readmission
rules. The broker keeps its storage id, copy trust and kept ballots at the data
directory root, so after a single shard directory changes it still reports that
copy as kept and trusted, and a promotion can count the empty copy and lose an
acknowledged write. Version 0.8 removes the hazard
([#2376](https://github.com/GetFelix/felix/issues/2376)).

### Permission denied on the data directory

The image runs as uid and gid 65532, and `/var/lib/felix` is its volume. Point
`FELIX_DURABLE_STORAGE_DIR` at a directory inside it, such as
`/var/lib/felix/data`, and make the mounted volume writable by that uid:

```bash
chown -R 65532:65532 /path/to/volume
```

In Kubernetes, `securityContext.fsGroup: 65532` does the same.

### CrashLoopBackOff

The reason is in the previous container's log, and it is usually one of the
startup refusals above.

```bash
kubectl logs felix-broker-0 -n felix --previous
```

## Debugging

### Logging

```bash
export RUST_LOG="felix_broker_service=debug,felix_replication=debug"
```

The crates are `felix_broker_service`, `felix_broker`, `felix_replication`,
`felix_storage`, `felix_wire` and `felix_transport`.

### Backtraces and symbols

```bash
export RUST_BACKTRACE=1
CARGO_PROFILE_RELEASE_DEBUG=true cargo build --release -p felix-broker-service --bin felix-broker
./target/release/felix-broker
```

### Tracing and hot-path timings

OTLP trace export turns on when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. The
hot-path timing histograms need the `telemetry` feature, which is off by
default: `cargo build --release -p felix-broker-service --features telemetry`.

### Latency on your machine

The latency demo runs its own in-process broker:

```bash
cargo run --release -p felix-broker-service --features demo --bin latency-demo -- \
  --binary --fanout 1 --batch 1 --payload 1024 --total 5000
```

## Reporting an issue

Open an issue at [github.com/GetFelix/felix/issues](https://github.com/GetFelix/felix/issues)
with the image tag or commit, the output of `felix-broker --print-config` (the
credential is redacted), the full error and the steps to reproduce it.
