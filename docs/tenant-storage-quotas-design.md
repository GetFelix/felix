# Tenant storage quotas: design

Status: proposed for 0.9.0
([#2804](https://github.com/GetFelix/felix/issues/2804)); nothing here is
built. A tenant with publish rights can fill a broker's disk today, as the
[threat model](../docs-site/src/content/docs/security/threat-model.md) says.

An operator gives a tenant a number of bytes. When what the tenant keeps
reaches it, the brokers refuse its new data with a typed error and go on
serving its reads, consumer groups, trims and deletes. A second, separate guard
refuses new data on any broker whose own disk is nearly full.

Citations give the end of a path. `limits/`, `serving/`, `handlers/`,
`publish/ingress.rs`, `publish/worker.rs`, `forward/`, `quic/`, `mqtt/` and
`shards/` are in the broker service, `raft/` in `felix-replication`,
`raft_log/`, `disk_log/` and `segment/` in `felix-storage`, `broker/` and
`publish/proposed.rs` in `felix-broker`, and `store/` and `api/` in the control
plane.

## What limits exist today

- A tenant's publish *rate* can be capped per broker, from that broker's
  environment (`limits/tenant_rate.rs:61` `try_admit`). QUIC publishes over
  it are refused (`handlers/publish/ingress.rs:388`); Kafka and MQTT are
  slowed (`serving/kafka.rs:353`, `mqtt/writes.rs:142`). The broker that
  takes the publish charges it, and the owner of a forwarded one does not. An
  atomic commit is charged by nobody: only the conditional publish calls
  `admit_unqueued` (`serving/commit_ops.rs:185`).
- A Raft cache shard refuses a put past a fixed bound, judged by every member
  as it applies the entry (`raft/cache/state.rs:360` `full`).
- Retention removes old data if the stream has a bound. It is off unless
  configured.
- Nothing looks at free disk space. A write that fails with `ENOSPC` is
  retried for 60 seconds (`raft_log/writer.rs:815` `REFUSED_WRITE_RETRY`) and
  then the member stops.
- Nothing caps a stream's shard count or a tenant's stream count
  ([#2948](https://github.com/GetFelix/felix/issues/2948)).

## What is counted

**Decided:** a tenant's usage is, over its durable stream and cache shards,

```text
usage = sum over shards of  max(leader log bytes + leader snapshot bytes, 1 MiB) x replicas
```

`replicas` is the number of copies the shard's assignment names. A 10 GiB log
at replication factor 3 is 30 GiB of quota.

The leader's log is the size to use because every member's log holds the same
entries. Adding up what each node really stores was rejected: a follower that
is down or behind would hide up to a third of the usage at replication factor
3, and its catch-up would then carry a tenant to 1.5 times its limit with
nobody publishing. Counting one copy was rejected because the limit would not
say how much disk it protects.

The log's size is what retention already weighs: sealed segments plus the
active one (`disk_log/segments.rs:276` `retention_plan`,
`raft_log/frame_log.rs:1602` `sealed_sizes`). So everything in the log counts
without a rule of its own:

| Counted | Why |
| --- | --- |
| Payloads, keys, headers, commit records | They are the log. |
| Framing: 44 bytes a frame and 20 a record (`segment/frame.rs:93` `FRAME_HEADER_LEN`, `:96`) | A flood of one-byte records is mostly framing. |
| Consumer-group entries, trim records | They are entries of the stream shard's log. |
| Raft blanks and membership changes | In the same log. Small. |
| Hidden records below a trim, until the purge | They still hold disk. |
| Cache writes a later write replaced, until the snapshot cut | The same. |
| The shard's `raft-snapshot` | For a cache it is the whole state. |
| 1 MiB for a smaller shard | A segment reserves up to 1 MiB when it is created (`segment/reservation.rs:20` `INITIAL_RESERVATION_BYTES`). |

The 1 MiB floor makes empty shards cost something. **Decided:** the control
plane also refuses to create a stream or cache whose floor would pass the
limit. That bounds the disk held by many idle shards. It does not replace
#2948, which also protects memory, file handles and the control plane, and
which applies to tenants with no quota.

### What is left out

| Left out | Reason | What an attacker gets |
| --- | --- | --- |
| Segment space reserved past the written bytes | The reservation doubles as the segment fills, so it follows real writes. | Up to about twice the active segment's bytes, at most one 256 MiB segment per copy. With `S` shards and `R` copies that is up to `S x R x 256 MiB` in the worst case, normally far less. The disk guard sees it, since it reads free blocks. |
| Sparse indexes and small state files | Derived, and about 1/256 of a segment at the default spacing. | Under 1%. |
| Kept copies (`.kept/`), `.discarded/`, a learner's staging files | The system makes them during a rotation or re-form, and the tenant cannot delete them. Counted, they would lock a tenant out with no way back. | Nothing by publishing. They are reported per tenant beside the usage, because an operator has to clear some of them (#2442). |
| `.deleted/` | A background thread is already removing it. | A create, fill, delete loop holds disk for as long as the removal lags. A stream still counts while its delete is in progress. The publish rate and the disk guard bound the rest. |
| Followers that hold more than the leader | Rare: a purge that has not run yet. | Nothing an attacker controls. |
| In-memory streams | They use no disk. | Memory pressure, which this design does not address. |
| Offloaded segments | Raft logs are not offloaded today, and offloaded bytes are on another store. The built tier needs its own limit ([tiered storage](tiered-storage-design.md)). | Once tiering ships, unbounded object storage. That limit has to ship with it. |
| Control-plane records and the audit log | Not on broker disks. | Growth through admin calls; #2948 covers the largest part. |

## Where usage is measured

A tenant's shards are on many brokers, so somebody has to add them up.

**Decided:** each broker reports the sizes of the shards it leads, and the
control plane's Raft leader adds them up in memory.

```mermaid
sequenceDiagram
    participant A as Broker A (leads shard 0)
    participant C as Control-plane leader
    participant B as Broker B (leads shard 1)
    A->>C: shard 0, term 7, 4 GiB
    C-->>A: tenant t: limit 60 GiB, used 24 GiB
    B->>C: shard 1, term 3, 5 GiB
    C-->>B: tenant t: limit 60 GiB, used 27 GiB
    Note over A,B: each adds what it admitted since its own report
```

The table is keyed by shard and incarnation and holds the leader's term and the
bytes. A report at a lower term than the one held is ignored. Because the key
is the shard, a leader change replaces a number and never counts a shard twice.
A shard with no leader keeps its last number, which is right, since it cannot
grow either. A deleted stream's row goes once the delete finishes.

This is soft state, as liveness is (`store/raft/soft_state.rs:44`
`CHECKPOINT_EVERY` explains why heartbeats stay out of the log). Writing sizes
to the metadata log would cost a majority fsync for a number that is stale
seconds later.

### The report

A broker sends one every 5 seconds, and at once when it starts leading a shard
of a tenant that has a limit. It carries only shards whose size changed since
the last accepted report. A broker sends every shard it leads after it
registers and when the answer names a new control-plane term.

```http
POST /v1/nodes/{node_id}/storage-usage
```

```json
{
  "incarnation": 12,
  "storage_id": "6f…",
  "control_plane_term": 41,
  "full": false,
  "disk_low": false,
  "shards": [
    {"tenant_id": "acme", "namespace": "prod", "stream": "orders",
     "kind": "stream", "shard": 0, "incarnation": 3, "term": 7,
     "bytes": 4294967296}
  ]
}
```

It needs `node.manage` on the node and is fenced by incarnation and storage id,
like the key census (`api/nodes/key_census.rs`). One request carries at most
1024 shards, the bound the floor reports use. The answer has, for each tenant
with a limit and a shard assigned to this broker, the limit, the total, the
same per namespace, and `settled`.

`settled` is false until every assigned shard of the tenant has a report in
this control-plane term. Until then the broker keeps the higher of the total it
had and the new one. So a control-plane leader change cannot make a full tenant
look empty. The cost is on the other side: if one of the tenant's shards never
gets a leader back, space the tenant frees elsewhere is not credited until the
shard is recovered or its stream deleted.

### The broker's estimate

A broker keeps, per tenant, a counter of the bytes it has admitted on shards it
leads, times their replicas. Its estimate is

```text
estimate = total in the last answer + (counter now - counter when that report was taken)
```

A write is admitted when `estimate + cost <= limit`. The add comes first and
the comparison after, so two concurrent writes cannot both take the last bytes.
`cost` is the payload, key, header and framing bytes, times the replicas. A
write that is charged and then fails is not refunded; the next answer corrects
it.

A tenant whose shards are all led by one broker therefore has no staleness
error at all. Staleness is only about what *other* brokers admitted.

### Staleness and overshoot

Let `R` be the 5 s report interval and `d` the time two requests take. Another
broker's growth can be missing from an answer for up to `R + d`, and the answer
can be `R` old when it is used:

```text
S = 2R + d
```

Consider the last write any broker `b` accepts. Everything `b` admitted is in
its estimate, so usage exceeds the limit by at most what the others added
unseen:

```text
overshoot <= (sum over brokers j other than b of w_j) x F x S  +  I  +  X
```

| Term | Meaning |
| --- | --- |
| `w_j` | The tenant's log bytes per second on shards broker `j` leads |
| `F` | Replication factor |
| `I` | Bytes charged before a report was taken and not yet in the log it measured, times `F` |
| `X` | Entries that are never refused: acks, trims, Raft's own |

With a publish rate limit `P` per broker, the sum of `w_j` is at most `N x P`
over `N` brokers. It is `N`, not `N - 1`, because the rate is charged where a
publish arrives and it may all be forwarded to the other brokers. The one
second burst the bucket allows adds one second to `S`.

**Worked example.** Six brokers, replication factor 3, 50 MiB/s per broker, `R`
= 5 s, `d` = 1 s. `S` is 11 s, and 12 s with the burst.

```text
rate term   6 x 50 MiB/s x 3 x 12 s  = 10,800 MiB
I           6 x 64 MiB x 3           =  1,152 MiB
total                                  about 11.7 GiB across the cluster
```

That takes every broker of the cluster publishing for one tenant at its full
rate. It is 1.1% of a 1 TiB limit and more than a 10 GiB limit. A tenant that
publishes 20 MiB/s in total overshoots by at most 660 MiB plus what is in
flight. `I` uses the default 64 MiB publish budget of a broker, which commits
do not take from, so the slice that enforces commits also charges them to the
rate limit and that budget.

A small limit needs a rate limit beside it. The API page and `felixctl` will
say so, and `felixctl` prints the estimated overshoot when a limit is set.

**Control plane unreachable.** Brokers keep the last answer and go on adding
their own growth. Refusing writes because the control plane is down was
rejected: publishing does not depend on it today. The rate term would grow with
the outage, but there is a second bound that does not depend on time. Each
broker can admit at most the headroom `H` it was last told of, so an outage
adds at most `(N - 1) x H`. The last answer is also written to a small file in
the data directory, with the shard sizes the broker had reported, so a broker
restarted during the outage still enforces and finds its own growth again from
its logs. A missing file means the broker enforces nothing until its first
answer.

## Where it is enforced

**Decided:** only the shard's leader refuses, before the write enters the log.
A follower never looks at a quota. It appends whatever its leader sends, over
the limit or not, so members cannot diverge and an accepted entry is accepted
everywhere. A check in the state machine, as `cache_full` does it, was
rejected: that works because its bound is a constant and its input is the log
itself, while usage totals differ between brokers and moments.

The checks:

| Path | Check | Why it is before any offset |
| --- | --- | --- |
| Raft writes to durable streams: publish, conditional, idempotent, atomic commit | `Broker::propose` (`publish/proposed.rs:212`) before `hand_over` (`:248`) | Nothing is proposed. |
| Durable shards with no Raft member | `Broker::claim` (`broker/publish.rs:189`), before the append | Offsets are taken by the append. |
| Cache puts and counter adds | The leader, before `write_cache` (`raft/engine/cache.rs:214`) | Nothing is proposed. |
| Publishes nobody waits on | Also at ingress, beside `fence_now` (`handlers/publish/ingress.rs:200`) | A refusal later would reach no one. This one is advisory: it uses the ingress broker's estimate and saves queue space. |

`propose` also carries trims. A trim passes unchecked.

An idempotent batch the log already holds is answered `Held` before `propose`
is reached (`publish/proposed.rs:361`). So a producer that lost its answer
still gets it from a full tenant.

The worker merges queued publishes to one stream into one proposal
(`publish/worker.rs:539` `take_queued_on_raft`). The merged batch is admitted
or refused whole. Near the limit a small publish can be refused with a large
one it was merged with; it is safe to send again.

**Forwarded publishes.** The owner decides, and answers with a new internal
code, 16, `StorageQuota`. Today the owner turns a refusal it has no code for
into `Unavailable` (`forward/owner.rs:361`), which the ingress broker sends
again until its deadline. An older broker fails to decode an unknown code
(`internal/error_code.rs:73` `from_u16`), so the code waits for the fleet
feature below. Code 16 is not retryable between brokers.

**Kafka and MQTT** go through the same two broker functions, so they are
enforced by the first two rows and only map the error.

**A leader change.** Suppose A leads a shard, its tenant is at the limit, and B
takes over.

- Entries A accepted are in the log and B commits them, whatever B's estimate.
- B already has an answer for the tenant, because answers go to every broker
  that is assigned one of its shards. It starts its own growth from zero, and
  its report at the new term replaces A's.
- B may accept for a moment what A refused, or refuse what A would have
  accepted. Both are within the bound above. B reports as soon as it leads,
  which keeps the growth A never reported from staying unseen for an extra
  interval.
- A producer that was refused by A re-sends the same sequence to B. A refused
  batch took no sequence, so B either appends it or refuses it again.

An unsequenced write that was sent before and never answered may have landed
already. The refusal speaks only for the attempt it answers, as every refusal
does, so a client that got no answer to an earlier attempt still treats that
one as unknown.

With no limit set the check is one load of a cell kept on the stream handle,
which has no limit in it.

## At the limit

### What still works

Reads, subscriptions, replays, group polls, `describe`, trims, stream and cache
deletes, cache gets and cache deletes.

Consumer groups write to the stream's own log (`raft/engine.rs:400`
`propose_groups`), so they add usage. Refusing them would mean a full tenant
could not finish the work it has. Accepting all of them would leave a way
around the quota: a seek to the start and a new round of acks writes entries
without publishing anything.

**Decided:** acks, and the cursor advances they cause, are always accepted.
Every other group write (create, configure, seek, redrive, discard,
dead-letter, redelivery attempts, replicated claims) is accepted up to a *drain
reserve* above the limit and then refused with the quota error. The reserve is
5% of the limit, at least 64 MiB. Without new seeks, redrives or groups, the
acks left are bounded by the records times the groups that existed.

That can still be a lot. With very small records and many groups, acks can
write more than the records did. The remaining bounds are how fast the tenant
can ack and the disk guard. A rate limit on group writes would close it and is
filed as a follow-up, not part of this design.

### The error

**Decided:** QUIC clients get `limit_exceeded` with the retry class
`retry_after`, `detail.reason` = `storage_quota` or `namespace_storage_quota`,
and `retry_after_ms` = 30000. No new client code is needed: a client follows
the class, and one that predates the reason still sees `limit_exceeded`.

`retry_after` is right because nothing was applied and the same request can
succeed later without the client changing it, once retention runs. That is the
difference from `cache_full`, which is `fatal` (`quic/client_error.rs:97`).
`overloaded` was rejected because it reads as a passing burst, and dashboards
already treat it as one.

The Rust client returns a hint longer than `max_backoff` (2 s by default,
`cluster/retry.rs:67`) to the caller at once instead of sleeping on it. So an
application hears about a full tenant immediately and the client does not keep
asking the broker. Other client libraries should do the same and expose the
reason. The application can drop, buffer, or tell someone.

The idempotent producer needs no protocol change. A single refused batch frees
its sequence for another batch. When several were in flight, the producer holds
them and the next call must send the same batches again, as after any
unanswered publish.

| Protocol | Answer |
| --- | --- |
| Kafka | `POLICY_VIOLATION`. `StorageFull` maps to `KAFKA_STORAGE_ERROR` today (`felix-kafka/src/errors.rs:33`), which clients retry until their delivery timeout. |
| MQTT 5, QoS 1 | PUBACK with 0x97, Quota exceeded (`felix-mqtt-wire/src/reason.rs:69` `QuotaExceeded`). |
| MQTT 3.1.1, QoS 1 | The connection closes, as for every other refusal that version cannot name. |
| MQTT, QoS 0 | Dropped and counted. |

MQTT needs a new `Refusal` (`felix-mqtt/src/write.rs:52`), and it has to be
final: the MQTT writer re-sends a batch when the leader is unknown or does not
answer.

### Getting space back

Usage falls when the leader's log gets shorter:

- **Retention or a trim.** The leader hides the records, and members purge
  whole sealed segments below the floor on the retention tick, 60 s by
  default (`shards/raft/retention.rs:106`). The active segment is never
  removed. A stream with less than one 256 MiB segment frees nothing by a
  trim. An acked record frees nothing by itself either: Felix keeps records
  until retention or a trim takes them.
- **Deleting a stream or cache.** It frees everything it held.
- **Cache deletes and expiries.** They free space when the shard's next
  snapshot cuts its log.

After the purge the tenant can write again within one report, about 5 s.

Two cases need more than that:

- A stream that holds atomic commits refuses trims, retention's included. It
  only grows. A full tenant can free it only by deleting it or getting a
  higher limit. The docs for commits have to say so.
- A cache shard takes a snapshot every 16,384 entries
  (`raft/runtime.rs:162`) and keeps 1,024 entries behind it. A tenant that
  deletes a few large values would wait a long time for the space.
  **Decided:** each member also takes one when the log written since the last
  snapshot is larger than 64 MiB and than the state itself. That is a local
  choice and changes nothing the members agree on.

**Decided:** there is no separate resume threshold. Usage only falls in whole
segments or snapshot cuts, so it drops well below the limit when it drops, and
cannot flap record by record. Close to the limit a small write can pass while a
large one is refused, which is correct.

Deleting a tenant's oldest records to make room was rejected. Data would
disappear because of a limit the publisher may not know about. A tenant that
wants that sets size retention.

## Limits and who sets them

**Decided:** limits live in the control plane's metadata, at metadata version
68 (the current one is 67, `store/raft/command.rs:58` `METADATA_VERSION`).

| Limit | Set by | Permission |
| --- | --- | --- |
| Default for tenants without their own | Operator | `tenant.manage:cluster:*` |
| Tenant | Operator | `tenant.manage:cluster:*` |
| Namespace | Tenant administrator | `tenant.manage:tenant:{tenant_id}` |

With none of these set, nothing is limited and nothing changes from today. A
tenant administrator can read the tenant's limit but not change it, since the
limit protects the cluster from the tenant. Namespace limits may add up to more
than the tenant's. A write has to fit both. A namespace cannot raise what its
tenant has.

```http
PUT    /v1/storage-limit                                   {"bytes": 107374182400}
PUT    /v1/tenants/{tenant_id}/storage-limit               {"bytes": 1099511627776}
PUT    /v1/tenants/{tenant_id}/storage-limit               {"unlimited": true}
DELETE /v1/tenants/{tenant_id}/storage-limit
PUT    /v1/tenants/{tenant_id}/namespaces/{ns}/storage-limit
GET    /v1/tenants/{tenant_id}/storage
```

`DELETE` goes back to the default, and `unlimited` overrides it. The `GET`
answers the limit, the usage, `settled`, the usage per namespace, and the bytes
in kept copies. A limit below the current usage is accepted: it stops new
writes and removes nothing. A limit takes effect on each broker with its next
answer, within about 5 s.

`felixctl` gets `tenant storage show`, `tenant storage set <bytes>`, `tenant
storage clear`, and the same under `namespace`.

**Without a control plane.** A broker with no node id reads
`FELIX_TENANT_STORAGE_BYTES` and a per-tenant list in the form
`FELIX_TENANT_PUBLISH_QUOTAS` has. It leads everything it holds, so its count
is exact. In a cluster these variables are refused at start: a per-broker
number would look like a tenant limit and not be one.

### Old and new peers

Two gates, both of the kind that exists:

- The control plane refuses to set a limit with 409 until every metadata
  member is at version 68, as for other new commands.
- It also refuses until the fleet feature `storage_quotas` is finalized. That
  means every serving broker reports it and a broker without it can no
  longer register, so no broker ignores a limit and none receives internal
  code 16 without knowing it. A new cluster finalizes it at its first
  registration, and the operator does on an upgraded one.

Brokers that report usage before the finalize are harmless, and the usage `GET`
works then too, marked incomplete. Client frames do not change.

### Metrics, logs and audit

| Metric | Labels |
| --- | --- |
| `felix_tenant_storage_used_bytes`, `felix_tenant_storage_limit_bytes` (control plane) | `tenant_id` |
| `felix_tenant_storage_refused_total` (broker) | `tenant_id`, `scope` = `tenant`, `namespace` |
| `felix_storage_usage_answer_age_seconds` (broker) | none |
| `felix_storage_disk_free_bytes`, `felix_storage_disk_low` (broker) | `root` |

Tenant labels share the cap the traffic metrics have
(`FELIX_TENANT_METRICS_MAX`, 100 by default). The broker logs a tenant's first
refusal and then at most once a minute. Limit changes are control-plane writes,
so the audit log records them already. It does not record broker actions, and a
refusal per publish does not belong in it. The metric counts them. An alert at
80% of the limit is in the monitoring page.

## A guard for a nearly full disk

No such guard exists, and a quota is not a substitute: quotas can add up to
more than the disk, tenants can have none, and a quota is a cluster total that
can land on one broker.

**Decided:** each broker checks the free space of every durable root once a
second. Below a reserve, the shards it leads there refuse new data, with the
same checks and exemptions as the quota. The reserve is the smaller of 5% of
the volume and 5 GiB, `FELIX_DISK_RESERVE_BYTES` overrides it, and 0 turns it
off. The guard lifts once free space is 1.25 times the reserve, because here
other tenants' writes can make it flap. It is on by default, which changes
behaviour for a broker that runs that close to full: publishes are refused a
little earlier, and the member no longer stops.

The error is the existing `StorageFull`, answered as `overloaded`
(`quic/client_error.rs:331`). The operator has to fix it, and a tenant below
its limit did nothing wrong, so it does not say `storage_quota`.

The limits of this guard:

- A follower still never refuses. A broker whose disk is low keeps appending
  for shards led elsewhere. So a broker reports `disk_low`, the answers name
  the low nodes, and a leader refuses new data when the members that are not
  low are fewer than a majority. With one low follower of three the leader
  goes on, and that follower can still fill up and stop, as today.
- That exchange has the same staleness as usage, so the reserve has to cover
  about 11 s of the node's total write rate. 5 GiB covers about 460 MiB/s.
- Placement does not avoid low disks. That is a separate issue.

## Alternatives

- **Grants.** The control plane hands each broker a slice of the remaining
  bytes, and the sum never passes the limit. It gives a strict bound. It also
  makes publishing depend on the control plane, and strands bytes on brokers
  that do not use them just when a tenant is nearly full. The rate-based
  bound is enough for a guard measured against terabytes. If a strict bound is
  needed, grants can replace the estimate without changing the API or the
  error.
- **A fixed limit per broker**, like the rate limits. It is simple, but the
  tenant's total changes whenever a shard moves.
- **Brokers telling each other their usage.** No control plane involved, but
  every broker talks to every other, and each has to work out which reports
  are current.
- **Usage in the metadata log.** Survives a leader change, at one majority
  fsync per report.

## Slices

Each is one pull request with its tests and docs. The first is useful alone.
For each refusal test, the check is removed once to see the test fail.

1. **Disk guard, local part.** Free-space check, reserve setting, checks in
   `propose`, `claim` and the cache leader, metrics. Tests: a low disk refuses
   a publish and takes no offset; an ack, a trim and a delete pass; a
   follower with a low disk appends; the guard lifts at 1.25 times.
2. **Measuring.** Shard sizes from the leader with the 1 MiB floor, per-tenant
   sums and metrics on each broker. Tests: the sum matches the files after
   writes, a roll, a purge and a cache snapshot; group entries are in it.
3. **Reports and totals.** The endpoint, the leader's table, `settled`, usage
   `GET`, `disk_low` and the majority rule. Tests: a leader change does not count
   a shard twice; a late report at an old term is ignored; a control-plane
   leader change never lowers a broker's total before it is settled; a delete
   removes the row.
4. **Limits.** Metadata version 68, the API, `felixctl`, the fleet feature,
   the create check. Tests: 409 below version 68 and before the finalize; a
   tenant administrator cannot set the tenant's limit; an export and import
   keep limits.
5. **Enforcement for QUIC and forwards.** The estimate, the answer file, the
   client error, internal code 16, commits charged to the rate limit, the
   drain reserve. Tests: a refused publish takes no offset and leaves a
   sequence usable; a held batch is still answered; a forwarded refusal is
   not re-sent; a full tenant can read, ack, trim and write again; a leader
   killed while its tenant is at the limit loses no acknowledged record and
   its members' logs match; the overshoot in a simulated cluster stays under
   the formula; a pipelined producer ends with every batch once. A paired
   benchmark shows no cost with no limit set.
6. **Kafka and MQTT.** The mappings, checked with the real client libraries
   the test suites use.
7. **Caches and counters.** The check and the size-based snapshot. Tests:
   deletes at the limit free space within a snapshot; a counter add is
   refused and a get is not.
8. **Namespace limits and standalone brokers**, and the status of this page,
   the security page and the threat model.

Slices 2 to 5 are what closes the threat for streams. Slice 7 has to ship in
the same release, or a cache is the way around the quota. No slice changes the
replication protocol the TLA+ models describe: a refusal is a write that was
never proposed.

## Open questions

- Whether real Kafka producers surface `POLICY_VIOLATION` cleanly for a
  transient condition. Slice 6 decides with the clients in hand.
- Whether 5% is a good drain reserve. It comes from no measurement.
- Whether the control-plane leader is comfortable with the reports of a
  cluster with tens of thousands of busy shards. At 1024 shards a request,
  10,000 changing shards are ten requests every 5 s.
