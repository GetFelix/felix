# Tenant storage quotas: design

Status: proposed for 0.9.0
([#2804](https://github.com/GetFelix/felix/issues/2804)); nothing here is
built. A tenant with publish rights can fill a broker's disk today, as the
[threat model](../docs-site/src/content/docs/security/threat-model.md) says.

An operator gives a tenant a number of bytes. When what the tenant keeps
reaches it, the brokers refuse its new data with a typed error and go on
serving its reads, consumer groups, trims and deletes. A second, separate guard
refuses new data on any broker whose own disk is nearly full.

The design in short:

- Every broker reports the size of the shards it leads. The control plane adds
  them up per tenant and sends the totals back.
- A shard's leader refuses new data when the last total, plus what this broker
  has let in since, reaches the limit. Nobody else refuses.
- The limit is not exact. The page gives the worst overshoot and where it comes
  from.
- Today a full tenant could not free its last segments. The page changes how
  the log lets go of them.
- Four choices are left to the maintainers, under [To decide](#to-decide). The
  first is whether a much simpler limit, checked only when a stream is created,
  is enough.

Citations give the end of a path, as on main on 2026-12-22. `limits/`,
`serving/`, `handlers/`, `publish/ingress.rs`, `publish/worker.rs`, `forward/`,
`quic/`, `mqtt/` and `shards/` are in the broker service, `raft/` in
`felix-replication`, `raft_log/`, `disk_log/` and `segment/` in
`felix-storage`, `broker/`, `stream/` and `publish/proposed.rs` in
`felix-broker`, and `store/` and `api/` in the control plane.

Four terms used below:

- A shard's *incarnation* numbers the times its stream name was created. A
  broker's incarnation numbers its registrations.
- A stream's *floor* is the offset below which a trim has hidden its records.
- A tenant's total is *settled* when every one of its shards has reported to
  the control plane's current Raft leader.
- A *frame* is what the log writes for one Raft entry. It holds one or more
  records.

## What limits exist today

- A tenant's publish *rate* can be capped per broker, from that broker's
  environment (`limits/tenant_rate.rs:61` `try_admit`). QUIC publishes over it
  are refused (`handlers/publish/ingress.rs:388`); Kafka and MQTT are slowed
  (`serving/kafka.rs:352` `charge`, `mqtt/writes.rs:151` `charge`). It counts
  payload bytes only. The broker that takes the publish charges it, and the
  owner of a forwarded one does not. An atomic commit is charged by nobody:
  only the conditional publish calls `admit_unqueued`
  (`serving/commit_ops.rs:187` `admit_unqueued`).
- A Raft cache shard refuses a put past a fixed bound, judged by every member
  as it applies the entry (`raft/cache/state.rs:360` `full`).
- Retention removes old data if the stream has a bound. It is off unless
  configured.
- Nothing looks at free disk space. A write that fails with `ENOSPC` is retried
  for 60 seconds (`raft_log/writer.rs:815` `REFUSED_WRITE_RETRY`) and then the
  member stops.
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
`raft_log/frame_log.rs:1645` `sealed_sizes`). So everything in the log counts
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

The 1 MiB minimum makes empty shards cost something. **Decided:** the control
plane also refuses to create a stream or cache whose minimum would pass the
limit. Only the Raft leader has the totals, so a member that takes a create
asks it, as it does for a heartbeat. The leader adds the new shards to its
table at their minimum when the create is applied, so the creates that can pass
together are only those in flight at one moment. While the total is not settled
it checks against the sizes it carries forward (below), and it does not refuse
a create for lack of a total. That bounds the disk held by many idle shards. It
does not replace #2948, which also protects memory, file handles and the
control plane, and which applies to tenants with no quota.

### What is left out

| Left out | Reason | What an attacker gets |
| --- | --- | --- |
| Segment space reserved past the written bytes | The reservation doubles as the segment fills, so it follows real writes. | Up to about twice the active segment's bytes, at most one 256 MiB segment per copy. With `S` shards and `R` copies that is up to `S x R x 256 MiB` in the worst case, normally far less. The disk guard sees it, since it reads free blocks. |
| Sparse indexes and small state files | Derived, and about 1/256 of a segment at the default spacing. | Under 1%. |
| Kept copies (`.kept/`), `.discarded/`, a learner's staging files | The system makes them during a rotation or re-form, and the tenant cannot delete them. Counted, they would lock a tenant out with no way back. | Nothing by publishing. They are reported per tenant beside the usage, because an operator has to clear some of them (#2442). |
| `.deleted/` | A background thread is already removing it. | A create, fill, delete loop holds disk for as long as the removal lags. A stream still counts while its delete is in progress. The publish rate and the disk guard bound the rest. |
| Followers that hold more than the leader | Rare: a purge that has not run yet. | Nothing an attacker controls. |
| In-memory streams | They use no disk. | Memory pressure, which this design does not address. |
| Offloaded segments | Raft logs cannot be offloaded: a broker refuses to start with `FELIX_DURABLE_OFFLOAD_DIR` set. Offloaded bytes would be on another store, which needs its own limit ([tiered storage](tiered-storage-design.md)). | Once tiering ships, unbounded object storage. That limit has to ship with it. |
| MQTT retained messages and sessions | Neither is built: retained messages are refused and sessions end with their connection ([MQTT compatibility](mqtt-compatibility.md)). The design keeps both in caches, so they will count as cache shards. | Nothing today. When sessions are built, a full tenant's session writes need a decision of their own. |
| Tenant key rewraps | A rewrap replaces a small keyring file and copies no segment. | Nothing. |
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

The table is keyed by shard and incarnation and holds the leader's term, the
sequence of the report and the bytes. A report at a lower term is ignored, and
so is one at the same term from an earlier broker incarnation or with a lower
sequence, so a delayed request cannot put an old size back. Because the key is
the shard, a leader change replaces a number and never counts a shard twice. A
shard with no leader keeps its last number, since it cannot grow either. A
deleted stream's row goes once the delete finishes.

A row is taken only from a broker the shard is assigned to. Without that check
any broker's credential could set another tenant's usage. A broker that holds a
copy can still report a wrong size. Brokers are trusted with the data itself, so
this page does not guard against that.

The table has one row for each durable shard, a few hundred bytes at most, so
100,000 shards take tens of megabytes on the leader. Nothing caps the number of
shards until #2948 does.

The table is soft state, as liveness is
(`store/raft/soft_state.rs:44` `CHECKPOINT_EVERY`). Writing every report to the
metadata log would cost a majority fsync for a number that is stale seconds
later.

**Decided:** the leader does write a checkpoint of the table to the log once a
minute, holding the rows that moved by 1 MiB or more. It goes in entries of at
most 1024 rows each, proposed one after another. Control-plane peers refuse a
body over 16 MiB (`felix-controlplane-service/src/raft/http.rs:59`), so one
entry for the whole table could stop the metadata log on a large cluster. Each
row stands alone, so a new leader can use a checkpoint that was cut short. A
new control-plane leader starts from it, so a shard that has not reported yet
still counts at its last known size. Starting from an empty table was rejected:
a shard whose brokers are down would count as nothing, and the tenant could
write its size times the replicas over the limit for as long as they stay down.
A backup does not carry the checkpoint.

A carried size can be a minute old, plus what is under 1 MiB per shard. For a
shard that has a leader, the next report corrects it. A shard without one did
not grow after its leader's last report except by what that leader wrote in its
final interval, and its next leader reports as soon as it leads.

### The report

A broker sends one every 5 seconds, and at once when it starts leading a shard
of a tenant that has a limit. It has one request outstanding at a time. It
carries only shards whose size changed since the last accepted report. A broker
sends every shard it leads after it registers and when the answer names a new
control-plane term.

```http
POST /v1/nodes/{node_id}/storage-usage
```

```json
{
  "incarnation": 12,
  "storage_id": "6f…",
  "sequence": 5120,
  "control_plane_term": 41,
  "full": false,
  "disk_low": false,
  "answer_version": "41:880",
  "answers_after": null,
  "shards": [
    {"tenant_id": "acme", "namespace": "prod", "stream": "orders",
     "kind": "stream", "shard": 0, "incarnation": 3, "term": 7,
     "bytes": 4294967296}
  ]
}
```

It needs `node.manage` on the node and is fenced by incarnation and storage id,
like the key census (`api/nodes/key_census.rs`). One request carries at most
1024 shards, the bound the floor reports use. A broker with more to say sends
several requests, one after another. If a round of them takes longer than 5 s,
the next starts when it ends, and the round's time takes the place of `R` in
the bounds below.

The answer covers the tenants that have a limit and a shard assigned to this
broker, with the limit, the total, the same per namespace, and `settled`. For
each shard of theirs assigned to this broker it also gives the bytes and the
term that the total holds. It holds at most 1024 rows of all kinds, and the
leader builds every page of one answer from one copy of its table. When there
are more it carries a cursor, which the broker sends back as `answers_after` at
once.

Every complete answer has a version, and the broker echoes the version of the
last one it applied as `answer_version`. If that is the last version the leader
sent this broker, the answer holds only the rows that changed since. Otherwise
it holds every row: after a lost answer, a broker restart or a control-plane
leader change. A full answer replaces what the broker had, so a limit that was
removed goes too.

After a control-plane leader change the broker keeps the higher of the total it
had and the new one until the total is settled or two intervals have passed.
Each total stays with the shard figures it came with, and the broker compares
the two estimates. By then every shard that has a leader has reported, and the
rest count at their carried size. So space freed elsewhere is credited even
when one shard never gets a leader back.

### The broker's estimate

The total a broker is sent holds one figure for each shard. For the shards it
holds a copy of, the broker knows something newer, so it corrects the total:

```text
local    = size of its copy's log now + pending
estimate = total in the last answer
         + sum over shards it leads of   (local - figure) x replicas
         + sum over shards it follows of max(0, local - figure) x replicas
```

`size` is counted as under [What is counted](#what-is-counted), with the 1 MiB
minimum. `pending` is what the broker has admitted on the shard and not yet
appended. A write leaves `pending` when it is in the log or has failed, so a
failed write costs nothing afterwards. On a shard the broker leads, the
correction can be negative, when a purge has made the log shorter than the
total says. On a shard it follows, the copy may only raise the total, since a
follower can be behind. The broker keeps the sum as a running figure, so a
write does not walk the shards.

A write is admitted when `estimate + cost <= limit`. The comparison and the add
to `pending` are one step, under one lock for the tenant and its namespaces.
A write that does not fit is never added, so a producer that keeps retrying
uses up no headroom, and nobody else sees its cost even for a moment.
`cost` is the encoded size of the entry in the log, times the replicas: 44
bytes for the frame, 20 for each record, the payloads, keys and headers, the
publisher id where the stream records it, 16 bytes for an idempotent producer's
tag, 16 for the seal of an encrypted segment, and for an atomic commit its
state updates. The updates are not in the event that `propose` receives, so
they are added from the `ops` beside it (`broker/commit.rs:135` `HeldCommit`).
Consumer-group writes are not checked here. They show in the size of the log.

**A change of leader.** The same formula covers it. The new leader's log takes
the place of the old leader's figure. So a follower that catches up on bytes
already reported counts them once. A broker that stops leading a shard still
holds the copy, so what it let in stays counted, also with the control plane
down. A purge needs no rule of its own: what is no longer in the log is no
longer used.

It has two costs. A follower purges on its own tick, so after a trim its broker
can count the freed bytes for up to one retention tick longer. And a shard the
answer has no figure for counts as zero in it. That is right for a new shard. A
copy placed on this broker after the answer is counted twice until the next
one.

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
overshoot <= (sum over brokers j other than b of w_j) x F x S  +  I  +  X  +  C
```

| Term | Meaning |
| --- | --- |
| `w_j` | The tenant's log bytes per second on shards broker `j` leads |
| `F` | Replication factor |
| `I` | Bytes other brokers had admitted and not yet appended when they reported, times `F` |
| `X` | Entries that are not refused at the limit: consumer-group writes up to their allowance ("What still works"), trims, Raft's own |
| `C` | Space freed while the control plane is down and then credited more than once (below) |

The rate limit does not bound `w_j` today. It charges payload bytes, so a flood
of one-byte publishes writes at least 65 bytes for each byte charged.
**Decided:** the rate limit charges the encoded size instead, as if each
publish were its own frame, and it covers atomic commits, which also take from
the publish byte budget
([#4000](https://github.com/GetFelix/felix/issues/4000)). That tightens
existing limits a little for small records, which the upgrade notes have to
say.

With that, for QUIC the sum of `w_j` is at most `N x P` over `N` brokers with a
limit of `P` each. It is `N`, not `N - 1`, because the rate is charged where a
publish arrives and it may all be forwarded to the other brokers. The one
second burst the bucket allows adds one second to `S`.

Kafka and MQTT are slowed and never refused by the rate limit, and the delay is
capped at 5 seconds (`limits/tenant_rate.rs:22` `MAX_DEBT`). So each Kafka
connection can still send a request of up to 8 MiB
(`felix-kafka/src/service/connection.rs:19` `MAX_REQUEST_BYTES`) about every 5
seconds, whatever `P` is. With `C` connections that is `C x 1.6 MiB/s`: 100
connections write 160 MiB/s. For a tenant with Kafka access, `w_j` is the
larger of the two.

A second bound holds whatever the rates are. Each broker counts its own growth
against the limit, so during the window it can admit at most the headroom `H_j`
it was told of at the window's start:

```text
overshoot <= sum over brokers j other than b of min(w_j x F x S, H_j)  +  I  +  X  +  C
```

So the total is never more than `N - 1` times the largest headroom, plus `I`,
`X` and `C`.

**Freed space, credited twice.** With no new totals, one purge can be spent
more than once. A leader counts what a purge freed, as its copy's size less the
figure in the total, and lets writes to another shard use that room. It then
loses leadership. The next leader of the purged shard counts the same freed
space. If it holds no copy of the shard that was written, it does not see those
writes, and it lets in as much again. Over repeated moves in one outage, `C` is
about `(N - 1) x D`, where `D` is the bytes freed during the outage, times the
replicas. `C` is zero while no purge happens, and new totals end it.

**Worked example.** Six brokers, replication factor 3, QUIC publishers, 50
MiB/s of encoded bytes per broker, `R` = 5 s, `d` = 1 s. `S` is 11 s, and 12 s
with the burst.

```text
rate term   6 x 50 MiB/s x 3 x 12 s  = 10,800 MiB
I           6 x 64 MiB x 3           =  1,152 MiB
total                                  about 11.7 GiB across the cluster
```

That takes every broker of the cluster publishing for one tenant at its full
rate. It is 1.1% of a 1 TiB limit and more than a 10 GiB limit. A tenant that
publishes 20 MiB/s in total overshoots by at most 660 MiB plus what is in
flight. `I` uses the default 64 MiB publish budget of a broker.

A small limit needs a rate limit beside it. The API page and `felixctl` will
say so, and `felixctl` prints the estimated overshoot when a limit is set.

**A control-plane leader change.** A broker that was already running keeps its
own higher total for two intervals, so the change adds nothing by itself for
shards that still have a leader. The checkpoint's age matters when a broker
dies together with the control-plane leader. Its shards then count at a size up
to a minute old until their next leaders report. In the example, a broker that
led 50 MiB/s of the tenant's writes leaves at most 50 MiB/s x 3 x 60 s = 9,000
MiB uncounted, plus up to 1 MiB per shard and copy. That ends with each shard's
first report under its new leader.

**Control plane unreachable.** Brokers keep the last answer and go on adding
their own growth. Refusing writes because the control plane is down was
rejected: publishing does not depend on it today. While nobody can reach it,
the rate term grows with the outage and the headroom bound is what holds: at
most `(N - 1) x H`, plus `C`. When only one broker is cut off, it stops at the
headroom it was last told of, and the others do not see what it adds. That one
broker adds at most its own `H`, for however long it is cut off, and the others
stay within the rate term.

The last answer is also written to a small file in the data directory, shard
figures included. A broker restarted during the outage then still enforces,
since the sizes it swaps in come from its logs. The file is
written beside the old one and renamed over it, so a crash leaves one or the
other. If the disk is full the old file stays, which makes the limit stale and
not absent. With no file, or one that does not read, the broker enforces nothing
until its first answer and logs that.

## Where it is enforced

**Decided:** only the shard's leader refuses, before the write enters the log.
A follower never looks at a quota. It appends whatever its leader sends, over
the limit or not, so members cannot diverge and an accepted entry is accepted
everywhere. A check in the state machine, as `cache_full` does it, was
rejected: that works because its bound is a constant and its input is the log
itself, while usage totals differ between brokers and moments.

Every write to a stream goes through one module, `shards/write.rs`, whichever
listener or broker it came from (`shards/write.rs:100` `write`). It hands the
write to `Broker::propose`, and that is where the check goes. **Decided:** it
runs before any other effect of the write, the offset included.

| Path | Check | Why it is before any offset |
| --- | --- | --- |
| Every stream write: publish, conditional, idempotent, atomic commit | `publish/proposed.rs:212` `propose`, before `hand_over` | Nothing is proposed. |
| Cache puts and counter adds | The leader, before `raft/engine/cache.rs:214` `write_cache` | Nothing is proposed. |
| Publishes nobody waits on | Also at ingress, beside the check in `handlers/publish/ingress.rs:201` `fence_now` | A refusal later would reach no one. This one is advisory: it uses the ingress broker's estimate and saves queue space. |

There is no second path for a broker without a cluster. A durable stream is
always served by a Raft group, of one member on a standalone broker.

Two things in `propose` need care:

- It also carries trims (`broker/trim/proposed.rs:176` `propose`). They pass
  unchecked.
- An atomic commit stops trims while it is in flight, from just before it is
  proposed. A refused one lifts that again when it is dropped
  (`stream/state.rs:255` `drop`), so a refusal does not take away the tenant's
  way to free space.

The check cannot sit higher up, in `shards/write.rs`. Whether an idempotent
batch is new is known only below it.

An idempotent batch the log already holds is answered `Held` before `propose`
is reached (`publish/proposed.rs:361` `Held`). So a producer that lost its
answer still gets it from a full tenant.

The worker merges queued publishes to one stream into one proposal
(`publish/worker.rs:528` `take_queued_on_raft`). The merged batch is admitted
or refused whole. Near the limit a small publish can be refused with a large
one it was merged with; it is safe to send again.

**Forwarded publishes.** The owner decides, and answers with one of two new
internal codes: `StorageQuota` or `DiskLow`, on the next two free numbers, 16
and 17 today. The owner turns a refusal it has no code for into `Unavailable`
(`shards/write.rs:473` `peer_code`), which the ingress broker sends again until
its deadline. An older broker fails to decode an unknown code
(`internal/error_code.rs:73` `from_u16`), so the code waits for the fleet
feature below. Neither code is retryable between brokers. Before the feature is
finalized the owner answers `Unavailable`, which is true, since nothing was
written, but costs the re-sends.

**Kafka and MQTT** go through the same broker functions, so they are enforced
by the same rows. They still need their own mapping, or the refusal is answered
wrongly. MQTT turns any broker error it does not name into an unknown outcome
(`mqtt/writes.rs:735` `claim_failure`), and a forwarded refusal it does not
name into "not the owner".

**Decided:** the refusal is a new `BrokerError`, `StorageRefused`, that says
tenant, namespace or disk. `StorageFull` is not reused, because it also reports
a write the disk failed, where the listeners cannot tell that nothing was
written. QUIC clients and forwards get it from the two mappings beside the write
(`shards/write.rs:462` `into_anyhow` and `peer_code`), and caches from theirs.
Kafka and MQTT have their own. All of them map `StorageRefused` in the change
that first returns it.

**A leader change.** Suppose A leads a shard, its tenant is at the limit, and B
takes over.

- Entries A accepted are in the log and B commits them, whatever B's estimate.
- B already has an answer for the tenant, because answers go to every broker
  that is assigned one of its shards. It puts its own copy's size in the place
  of A's figure ("A change of leader"), and its report at the new term
  replaces A's.
- B may accept for a moment what A refused, or refuse what A would have
  accepted. Both are within the bound above.
- A refused batch took no sequence. A producer that sends the same batch to B
  under that sequence has it appended or refused again.

An unsequenced write that was sent before and never answered may have landed
already. The refusal speaks only for the attempt it answers, as every refusal
does, so a client that got no answer to an earlier attempt still treats that
one as unknown.

With no limit set the check is one load of a cell kept on the stream handle,
which has no limit in it.

## At the limit

### What still works

A publish is refused when `estimate + cost` is over the limit. So a tenant
that can publish no more usually sits a little under its limit, not over it.
The rules for consumer groups therefore do not test "over the limit". Each
broker keeps one state, **full**, for each tenant and each namespace that has a
limit. Let `M` be the smaller of 64 MiB and one sixteenth of the limit.

| | Condition |
| --- | --- |
| Becomes full | `estimate >= limit - M`, tested after each write is admitted or refused, and on every new total |
| Stops being full | `estimate < limit - 2M`, tested only when a new total arrives |

A refused write is not in the estimate, so one oversized publish cannot make a
tenant full. The gap between the two lines keeps the state from flapping. A
standalone broker tests both against its own count. The state does not change
what a publish gets: a small publish that still fits is accepted while the
tenant is full. A large one can be refused before the tenant is full; group
writes then use the room that is left and no more, since they count towards the
estimate.

Reads, subscriptions, replays, group polls within the allowance below,
`describe`, trims, stream and cache deletes, cache gets and cache deletes.

A trim and a cache delete each write an entry, and neither can be used to grow
without end. A trim that moves nothing writes nothing, so there is at most one
for each record it hides. What cache deletes leave behind is cut on the
retention tick ("Getting space back"), so it is at most what a tenant can send
in about a minute, or as much again as the live state.

Consumer groups write to the stream's own log (`raft/engine.rs:414`
`propose_groups`), so they add usage. Refusing them would mean a full tenant
could not finish the work it has. Accepting all of them would leave a way
around the quota: a seek to the start and a new round of acks writes entries
without publishing anything.

**Decided:** while the tenant or namespace is full, a leader refuses `seek`,
`redrive`, `configure` and an explicit group create. Everything a poll, an ack,
a nack, a claim extension, a dead letter, a discard, a group delete or a
planned transfer writes is accepted.

**Decided:** those writes have a *group allowance*. While a tenant is full,
each broker meters the group bytes it writes for the tenant, times the
replicas, and takes off, down to zero, what purges free of the tenant's logs on
the shards it leads. The allowance `A` is one sixteenth of the limit, at least
1 MiB and at most 1 GiB. When the meter reaches `A`, a leader there also
refuses polls, discards and group deletes. Acks, nacks, claim extensions,
explicit dead letters and planned transfers go on. The meter is cleared when
the tenant stops being full. A full namespace has a meter of its own, under the
same rules.

The meter ignores the tenant's total. A publish overshoot, or a limit set below
what the tenant already holds, can put the total far past any fixed line
without one group write, and polls would then stop with unread records left.
The meter is kept per broker, so over `N` brokers the allowance adds up to at
most `N x A`, plus `A` for each time a broker restarts or a shard moves while
the tenant is full.

Discards and group deletes are refused with polls because neither frees log
bytes and each appends an entry.

Every group refusal happens when the request arrives, before the operation
takes a claim or proposes anything. One poll can write a group's first advance,
a dead letter, attempt counts and a durable claim, so refusing one of those
entries would fail the poll halfway. A poll that has started, or is parked
waiting for records, always finishes. A planned transfer writes what its leader
holds in memory (`queue/raft.rs:1258` `flush_shard`), and is never refused. A
refused poll answers the quota error below, the same as a refused publish.

Without the allowance the accepted entries have no bound. A client can poll
under new group names, let claims expire, or delete a group and poll it again.
With it, no new claims are handed out once it is spent, and each claim already
out can be settled once. What is left is a consumer that extends a durable
claim over and over: one small entry a request, for as long as it holds the
claim. Refusing that would redeliver a healthy consumer's work, so it stays,
and the usage metric shows it.

A tenant that trims the records its groups have finished gets those bytes back
in the allowance and can go on polling, even while it is still full.

Slowing polls down was considered instead of the allowance: a byte rate for
group writes, with polls held when it is spent. It needs a debt rule, a share
per group so that one group does not hold up another, and an answer for a poll
held past its deadline. It also bounds only the rate: 256 KiB/s per broker is
still about 380 GiB a day over six brokers and three copies. The allowance is
one counter and bounds the total.

### The error

**Decided:** QUIC clients get `limit_exceeded` with the retry class
`retry_after`, `detail.reason` = `storage_quota` or `namespace_storage_quota`,
and `retry_after_ms` = 30000. A publish needs no new client code: a client
follows the class, and one that predates the reason still sees
`limit_exceeded`. The idempotent producer is the exception, described below.

`retry_after` is right because nothing was applied and the same request can
succeed later without the client changing it, once retention or a trim frees
space. That is the difference from `cache_full`, which is `fatal`
(`quic/client_error.rs:97`). `overloaded` was rejected because it reads as a
passing burst, and dashboards already treat it as one.

The Rust client returns a hint longer than `max_backoff` (2 s by default,
`cluster/retry.rs:67`) to the caller at once instead of sleeping on it. So an
application hears about a full tenant immediately and the client does not keep
asking the broker. The application can drop, buffer, or tell someone.

The Python and TypeScript clients are built on the Rust client and take its
retry behaviour. Neither has an exception kind for `limit_exceeded`: Python
raises the base `FelixError` with `code`, `retry` and `detail` set
(`felix-python/src/errors.rs:219` `kind_for_code`), and TypeScript has the same
generic kind. That is usable, and the class wins over the code in all of them,
so `retry_after` with `limit_exceeded` breaks nothing. The slice that adds the
error adds a test of the pair to every client, the C and .NET ones included,
and a named exception where the client has named ones.

The idempotent producer needs no protocol change, but it does need a client
change. A quota refusal writes nothing and takes no sequence. Today the Rust
client only knows that about `stale_width`
(`publish/idempotent.rs:1176` `refused_unapplied`). Any other refused batch is
left in doubt, and the producer will not send a different batch on that shard
until the same one is answered or the call to abandon it is made. A full tenant
may stay full for a long time.

**Decided:** the rule for a client is this. A refusal frees the batch's sequence
when all of these hold:

- The answer is `limit_exceeded` with reason `storage_quota` or
  `namespace_storage_quota`, or `overloaded` with reason `disk_low`.
- No earlier attempt at this run of batches ended without a clear "nothing was
  written". A timeout or a lost connection is such an end.
- The batch is not a re-send of one already in doubt.
- It is the only batch of the call still unanswered.

The client already reads all of these as "nothing was written" for the second
condition: their retry class is not `outcome_unknown`
(`publish/idempotent.rs:1167` `applied_nothing`). What it lacks is the step
that frees the sequence.

Then the next call may send a different batch under that sequence. In every
other case the batch stays in doubt. The second condition matters because an
earlier attempt may still be on its way into the log. The rule covers both ways
the client gives up: at once, when the broker's hint is too long to wait out,
and after its retries run out.

When several batches are unanswered, the producer keeps them all, and the next
call must send the same batches again or abandon them.

The change is in the Rust client's producer. Widening `refused_unapplied`
(`publish/idempotent.rs:1176` `refused_unapplied`) is not enough. The cluster
path calls it only for `stale_width`. A quota or `disk_low` refusal leaves by
one of two other exits: an answer that is not retried, or retries that run out
or are given up because the wait is too long. Both exits must call it with
`!ambiguous`. The Python, TypeScript and C clients drive that producer, and the
.NET client uses the C one, so they get it with no change of their own; each
needs a test. A client written separately has to follow the same rule, so
`docs/protocol.md` states it. An older client stays in doubt after a quota
refusal until it re-sends the same batch with room to spare, or abandons it.

| Protocol | Answer to the quota |
| --- | --- |
| Kafka | `POLICY_VIOLATION`. `StorageFull` maps to `KAFKA_STORAGE_ERROR` today (`felix-kafka/src/errors.rs:33`), which clients retry until their delivery timeout. |
| MQTT 5, QoS 1 | PUBACK with 0x97, Quota exceeded (`felix-mqtt-wire/src/reason.rs:69` `QuotaExceeded`). |
| MQTT 3.1.1, QoS 1 | The connection closes, as for every other refusal that version cannot name. |
| MQTT, QoS 0 | Dropped and counted. |

MQTT needs a new `Refusal` (`felix-mqtt/src/write.rs:52`), and it has to be
final: the MQTT writer re-sends a batch when the leader is unknown or does not
answer.

### Getting space back

Usage falls when the leader's log gets shorter: by retention or a trim, by
deleting a stream or cache, and by a cache snapshot. An acked record frees
nothing by itself. Felix keeps records until retention or a trim takes them.

Today that can leave a full tenant stuck. A trim hides records, and members
then purge whole sealed segments below the floor on the retention tick, 60 s by
default (`shards/raft/retention.rs:106`). The active segment is never removed
(`raft_log/frame_log.rs:1662` `purge_through`), and it can hold 256 MiB. A
64-shard stream at replication factor 3 can keep 48 GiB in active segments that
no trim reaches. Refused writes also mean the segments never fill and roll. A
cache's log is cut only every 16,384 entries
(`raft/runtime.rs:172` `cache_snapshot_every`), 1,024 entries stay behind the
cut whatever their size, and the active segment stays too.

**Decided:** three changes, each local to a member. Segment boundaries are not
something members agree on, so none of them can make members diverge.

*Seal what a trim has covered.* On the retention tick, before it purges, a
member seals a stream shard's active segment if that holds at least 1 MiB, no
seal is pending, and the floor covers every record in it. It does this only for
a log that holds the offset-rule marker (`docs/storage-format.md`, "The offset
rule"). From that marker on, trims and group writes take no offset. The purge
then takes the segment, on this tick or on the next one once the seal has
finished.

This is done on the tick because a trim cannot be counted on to come again.
With publishes refused the tail stands still, and a second trim to it is a
no-op (`broker/trim/proposed.rs:166`). The tick looks at the floor that is
there, so a pending seal costs one more tick. A trim written before the marker
took an offset of its own, so the tenant trims once more to reach the tail.

*Let the purge reach the end of the log.* Sealing is not enough with today's
purge bound. A member purges up to the entry before the first one at or past
the floor (`raft/group.rs:1543` `purge_below_floor`, `:3877` `below_floor`,
`segment/frame/reader.rs:199` `index_at_offset`). An entry that holds no record
counts as "at" the floor when it follows the last record. After a trim to the
tail, the trim entry is such an entry, and so is any group entry behind it. The
bound stops short of them, the sealed segment holds entries past the bound, and
it is kept on every tick.

**Decided:** the bound is the last entry that *ends* at or below the floor. It
is one before the first entry holding a record at or past the floor. When there
is no such record, as with the floor at the tail, it is the log's last entry.
It is still capped as today, at what the member has applied, and on a leader at
what every live member has. A pass starts only when it would purge another
record or let a sealed segment go, so that each group write behind the tail
does not cost a snapshot on every tick.

**Store the floor before the entry that set it goes.** Today's bound never
reaches the trim entry behind the floor. The new one does. After that purge the
log forgets the trim (`raft_log/frame_store.rs:1756` `keep_head`,
`disk_log/head.rs:180` `prune_below`). The floor is rebuilt at open only from
trim entries and the `raft-floor` file (`disk_log/head/frames.rs:32`
`rebuild`), and that file is written today only by a snapshot install
(`raft/machine.rs:1206` `keep_floor`) or a re-form. A member that purged its
own log would have no floor: the trim's headers would be gone, its next purge
snapshot would fail (`raft/machine.rs:1127`), and a re-form that read its copy
could give out an offset again. The record log rules this out by never deleting
the trim that set its floor (`disk_log/head.rs:202` `delete_bound`).

**Decided:** every purge of a stream log that holds a trim first writes the
floor in force and its headers to `raft-floor`, with `carry_floor`, synced. It
does so before it records the purged id or drops anything, whoever asked for
the purge. If the write fails, nothing is purged. That floor covers every trim
the purge can take, since a trim asks for no floor above its own offset.

| A crash | What the member opens with |
| --- | --- |
| Before the floor is synced | The log as it was. |
| After it, before the purged id is recorded | The trim entry and the file. |
| After the purged id, before the files are removed | The file. The entries are hidden. |
| After the removal | The file. |

A re-form reads `raft-floor` without a keyring (`raft_copy/reform.rs:274`), so
it cannot open a sealed one. Today few copies of an encrypted shard have the
file. After this change every trimmed and purged one does, so slice 2 has to
give that read the keys.

No member loses an entry that another still needs:

- Every entry purged holds no record at or above the floor. Reads below the
  floor are already refused.
- The floor and headers are in `raft-floor` before the entry that set them
  goes, as above.
- The member has applied it, and writes its snapshot first. The snapshot holds
  what the entries without records did: the group table, the floor and the
  trim's headers, the producer table, the offset rule and the membership.
- A member purges only its own log. A leader stops at the slowest live member.
- A member further behind installs the leader's snapshot. It accepts one that
  ends at or below the floor the snapshot carries, and an entry without records
  at the floor ends exactly there. Building that snapshot already accepts such
  an entry (`raft/machine.rs:1049`).
- A learner pulling the base of a re-formed group starts at the first entry
  still held at or past the floor. This already happens when a trim has passed
  the whole base, and slice 2 tests it for a floor at the tail.

The TLA+ model for this is `docs/formal/FelixRaftStreamPurge.tla` with the
offset switch on. Its bound is already the one above, so the code is stricter
than the model. It does not show the floor problem: each member's floor there
is a value that a purge cannot touch, and a restart takes it from the snapshot.
The head trim model, `FelixHeadTrim.tla`, gives every trim an offset and cannot
show this case. Before slice 2 is implemented, the stream purge model needs:

- the floor's storage: a member's floor comes only from the trim entries it
  still holds and a stored floor, which is what a restart and a re-form read; a
  purge writes the stored floor before it drops, with a crash between the two;
  and a configuration without that write fails;
- a group write entry that takes no offset and changes the tables, so that the
  tables check covers it;
- a reachability configuration where a member purges an entry that sits at the
  floor, after the last record;
- every offset switch configuration to pass as before, and the one that purges
  the entry holding the floor offset to still fail.

With the new bound, group entries written after the last record are freed the
same way: once 1 MiB of them has gathered behind a floor at the tail, they are
sealed and purged. A segment that still holds a record above the floor is left
alone, so a trim behind the tail can leave up to 256 MiB a copy until the rest
is read and trimmed.

A broker whose retention interval is 0 has no tick today, so it never purges and
a full tenant there would stay full. Such a broker keeps a 60-second tick for
sealing and purging, and leaves only retention itself off.

*Snapshot a cache when that frees something.* A cache's log goes in whole
segments, up to its last snapshot. An ordinary snapshot, every 16,384 entries,
usually ends inside the active segment and seals nothing. So on the retention
tick each member adds up the segments that its last snapshot does not cover
completely, the active one included, plus that snapshot's size, less the size
of the live state. When that is at least 1 MiB and at least the size of the
live state, a snapshot is due.

The tick does nothing more while a seal is pending, and tries again on the next
one. Otherwise it seals the active segment if that holds at least 1 MiB and
either a snapshot is due or the last one already covers it, takes the snapshot
if it is due, and purges up to the last snapshot without keeping 1,024 entries.
Deletes and expiries raise the number without any new put. Segments that are
covered and only wait for a purge are not counted, so neither an idle shard nor
a slow member makes it repeat. A leader purges no further than what every live
member has, as for a stream (`raft/group.rs:1543` `purge_below_floor`), and a
follower purges its own log up to its own snapshot.

What is left per shard is then about the 1 MiB it is charged anyway, plus live
data. The tenant can write again within one or two retention ticks and a
report, about 65 to 125 seconds.

Retention does not get this. It weighs sealed segments only
(`raft_log/frame_store.rs:734` `retention_cut`), so each shard can keep a
segment beyond its bound, and `docs/durable-storage.md` says that a small
`retention_bytes` does not empty the log. A tenant that relies on retention
needs a limit of at least `(retention_bytes + 256 MiB) x shards x replicas` for
each stream, which `felixctl` checks when it sets a limit. At the limit such a
tenant gets back by reading what it needs and trimming to the tail. Sealing an
active segment that has passed its age bound is a follow-up. Sealing for the
size bound was rejected: a cut at the new boundary would hide records written a
moment ago.

A crash between the steps loses nothing. Each member seals, snapshots, stores
the floor and then purges, in that order, and each step is one the log already
takes and recovers from today. A member that stops halfway finds the same floor
or snapshot when it is back, and its next tick goes on.

Freeing space needs a little space: a snapshot, a new segment, a trim's entry, the
floor file. On a disk that is already full they fail, and a member whose appends fail stops
after 60 seconds as it does today. That is why the disk guard has to stop
writes while there is still room, and why a quota alone does not protect a
disk.

Three cases stay:

- Taking a backup point holds cache snapshots back for ten minutes, or until a
  shard's log has grown by 1 GiB (`raft/runtime.rs:174` `backup_hold`). The tick
  respects the hold, so a full cache gets nothing back during it, and what it
  writes in that time counts.
- A stream that holds atomic commits refuses trims. It only grows, and a full
  tenant can free it only by deleting it or getting a higher limit. The docs
  for commits have to say so.
- A counter is never freed; no command removes one
  ([#3243](https://github.com/GetFelix/felix/issues/3243)). A cache of counters
  shrinks to one entry per counter and no further, and the way out is deleting
  the cache. #3243 should be done before cache quotas are recommended for
  counters.

**Decided:** there is no separate resume threshold. Usage only falls in whole
segments or snapshot cuts, never record by record. Close to the limit a small
write can pass while a large one is refused.

Deleting a tenant's oldest records to make room was rejected. Data would
disappear because of a limit the publisher may not know about. A tenant that
wants that sets size retention.

## Limits and who sets them

**Decided:** limits live in the control plane's metadata. The current metadata
version is 67 (`store/raft/command.rs:58` `METADATA_VERSION`), and the change
that moves the tenant key levels to 65 to 68
([#4115](https://github.com/GetFelix/felix/pull/4115)) takes 68. This page
calls the size checkpoint's version 69 and the limits' version 70. If other
work takes those first, they take the next free numbers.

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

Three gates, all of kinds that exist:

- The control plane refuses to set a limit with 409 until every metadata member
  is at version 70, as for other new commands. Below 69 the leader keeps its
  table without a checkpoint, and no limit can be set yet.
- Internal codes 16 and 17 wait for the fleet feature `storage_refusals`, which
  ships with the first slice.
- A limit also needs the fleet feature `storage_quotas`. Once it is finalized,
  every serving broker reports it and a broker without it can no longer
  register, so no broker ignores a limit. It needs `storage_refusals` and
  `raft_snapshot_offsets` first. The second is what lets a shard write the
  offset-rule marker that "Getting space back" needs.

A new cluster finalizes both at its first registration, and the operator does
on an upgraded one.

**Rolling back.** Until the operator finalizes, every broker can go back to 0.8.
It ignores the answer file, and codes 16 and 17 were never sent. Finalizing
cannot be undone, as for every fleet feature. After it, the way back from a bad
limit is to clear the limit, not to install 0.8. A control-plane member cannot
go back once its log holds an entry at version 69, so the checkpoint is written
only when every member is at that version.

Brokers that report usage before the finalize are harmless, and the usage `GET`
works then too, marked incomplete. Client frames do not change.

### Metrics, logs and audit

| Metric | Labels |
| --- | --- |
| `felix_tenant_storage_used_bytes`, `felix_tenant_storage_limit_bytes` (control plane) | `tenant_id` |
| `felix_tenant_storage_refused_total` (broker) | `tenant_id`, `scope` = `tenant`, `namespace`, `disk` |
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
second. By default it only warns: below the smaller of 5% of the volume and 5
GiB it sets `felix_storage_disk_low` and logs. It refuses only when the
operator sets `FELIX_DISK_RESERVE_BYTES`. Below that reserve, the shards the
broker leads there refuse new data, with the same checks, the same exemptions
as at a quota. Instead of the allowance, polls, discards and group deletes are
refused for every tenant once half of the reserve is gone.

Refusing by default was rejected for the first release. A 20 GiB volume that
retention holds at 96% has 0.8 GiB free. It works today, and under any useful
default it would stop taking writes after an upgrade and never start again,
since retention sees no reason to delete more. No reserve above zero is safe on
every deployment that exists. So 0.9 warns, the hardening page tells operators
to set the reserve, and the upgrade notes say that a later release will refuse
by default and how to check for it: `felix_storage_disk_low` must be 0.

The risk is plain: by default, a disk can still fill up and stop the member.
A warning does not prevent it. Until the reserve is set, a tenant with no
quota can cause this. The upgrade note and the threat model both have to say
so.

The guard lifts once free space is 1.25 times the reserve, because here other
tenants' writes can make it flap. A reserve has to be below the free space that
retention leaves, by that factor, or the guard stays on. The broker logs both
numbers when it starts to refuse.

QUIC clients get `overloaded` with reason `disk_low`, Kafka
`KAFKA_STORAGE_ERROR`, and MQTT what a quota gives. The operator has to fix it,
and a tenant below its limit did nothing wrong, so it does not say
`storage_quota`.

The limits of this guard:

- A follower still never refuses. A broker whose disk is low keeps appending
  for shards led elsewhere. So a broker reports `disk_low`, the answers name
  the low nodes, and a leader refuses new data when the members that are not
  low are fewer than a majority. With one low follower of three the leader goes
  on, and that follower can still fill up and stop, as today.
- That exchange has the same staleness as usage, so the reserve has to cover
  about 11 s of the node's total write rate. A 5 GiB reserve covers about 460
  MiB/s.
- A leader forgets which other nodes are low when its last answer is older than
  30 s, and then looks at its own disk alone. Otherwise a control-plane outage
  would keep a shard refusing writes after the disks were cleared.
- Placement does not avoid low disks. That is a separate issue.

## Alternatives

- **Reserve at create.** See [To decide](#to-decide), 1.
- **Grants.** The control plane hands each broker a slice of the remaining
  bytes, and the sum never passes the limit. It gives a strict bound. It also
  makes publishing depend on the control plane, and strands bytes on brokers
  that do not use them just when a tenant is nearly full. The rate-based bound
  is enough for a guard measured against terabytes. If a strict bound is
  needed, grants can replace the estimate without changing the API or the
  error.
- **A fixed limit per broker**, like the rate limits. It is simple, but the
  tenant's total changes whenever a shard moves.
- **Brokers telling each other their usage.** No control plane involved, but
  every broker talks to every other, and each has to work out which reports are
  current.
- **Usage in the metadata log.** Survives a leader change, at one majority
  fsync per report.

## Slices

Each is one pull request with its tests and docs. The first is useful alone.
For each refusal test, the check is removed once to see the test fail.

1. **Refusals and the local disk guard.** `StorageRefused` with every mapping:
   QUIC, forwards (codes 16 and 17, the feature `storage_refusals`), Kafka and
   MQTT for all three reasons, so slice 5 adds no mapping. The free-space
   warning, the reserve, the check on every path in the table above, the full
   state, the group refusals and the allowance, and the producer rule under
   "The error", with `refused_unapplied` called with `!ambiguous` at both of
   the cluster path's exits. The upgrade note. Tests: a low disk refuses a
   publish and takes no offset; a refused commit leaves the stream trimmable;
   an ack, a poll of a new group, a trim on both paths, a delete and a planned
   transfer pass; a seek is refused; with the allowance spent a poll is refused
   before it claims anything, and an ack and an extension pass; with half of
   the reserve gone the same holds; a follower with a low disk appends; a
   forwarded refusal is not re-sent; MQTT answers a refusal and not an unknown
   outcome; with no reserve set nothing is refused; every client library reads
   the error; a producer refused once sends a different batch next, and one
   with an unanswered earlier attempt does not.
2. **Freeing space.** The model additions and then the changes under "Getting
   space back", and the retention and trim sections of
   `docs/durable-storage.md` with them. Tests: a trim to the tail leaves about
   1 MiB on every member, although the trim entry and group entries follow the
   last record; a learner pulls a re-formed base after such a purge; a member
   restarted after purging its own trim entry keeps the floor and headers and
   can build the next snapshot; a re-form that reads that copy gives out no
   offset again, encrypted or not; a crash on each side of the floor write and
   of the purge keeps the floor; a backup point restore of such a copy still
   judges it; a log without the marker is not sealed; a small `retention_bytes`
   still does not empty the log; a trim to the tail during a pending seal frees
   the segment a tick later with no new publish; group entries behind a floor
   at the tail are freed; many small trims make at most one segment per 1 MiB
   written; a cache snapshot taken at the entry count, with a few deletes after
   it, does not stop the tick from freeing the segment; deletes in a small
   cache free its space within a tick; a broker with retention off still frees
   what a trim covered; an idle cache is snapshotted once; a member that was
   down through each of these catches up. This one touches the log, so it gets
   the crash and history suites and a paired benchmark.
3. **Measuring, reports and totals.** Shard sizes with the 1 MiB minimum, the
   endpoint, the table and its checkpoint at version 69, `settled`, usage
   `GET`, `disk_low` and the majority rule. Tests: the sum matches the files
   after writes, a roll, a purge and a cache snapshot; a leader change does not
   count a shard twice; a late report at an old term, or an old sequence at the
   same term, is ignored; after a control-plane leader change a shard with
   every broker down still counts; answers past 1024 rows arrive whole; a lost
   answer is followed by a full one; a checkpoint of more than 1024 rows takes
   several entries; a delete removes the row.
4. **Limits.** Version 70, the API for tenants and the default, `felixctl`, the
   feature `storage_quotas`, the create check. Tests: 409 below version 70 and
   before the finalize; a tenant administrator cannot set the tenant's limit;
   an export and import keep limits.
5. **Enforcement for streams.** The estimate, the full state, the answer file,
   the rate limit charging encoded bytes, and commits (#4000). Tests: a refused
   publish leaves its sequence usable and the estimate unchanged; a tenant
   refused just under its limit is full; a takeover by a follower that caught
   up after the last answer counts nothing twice, and a broker that loses
   leadership still counts what it let in, both with the control plane down;
   a held batch is still answered; `cost` equals the bytes the log grew by,
   state updates included; a full tenant can read, ack, trim and write again;
   leadership that moves back and forth with the control plane down does not
   pass the bound; a limit set below the usage does not stop polls, and a trim
   refills the allowance; a leader killed while its tenant is at the limit
   loses no acknowledged record and its members' logs match; the overshoot in a
   simulated cluster stays under the formula; a pipelined producer ends with
   every batch once. A paired benchmark shows no cost with no limit set. Kafka
   and MQTT are checked with the real client libraries the test suites use.
6. **Caches and counters.** The check before `write_cache`. Tests: deletes at
   the limit free space; a counter add is refused and a get is not.
7. **Namespace limits and standalone brokers**, and the status of this page,
   the security page and the threat model.

Slices 1 to 5 bound what a tenant with a limit can keep in streams, apart from
repeated claim extensions. A tenant without a limit can still fill a disk
unless the broker's reserve is set. Slice 6 has to ship in the same release, or
a cache is the way around the quota. A refusal is a write that was never
proposed, so slices 1 and 3 to 7 change nothing the TLA+ models describe. Slice
2 changes when segments seal, how far a stream log is purged and when a cache
log is purged. The model additions under "Getting space back" come before its
code.

## To decide

These are for the maintainers. Everything marked **Decided** above assumes the
recommendation.

**1. Count what is stored, or reserve it when a stream is created?** The
simpler limit needs no reports, no totals and no refusal on the publish path.
For a tenant with a limit the control plane would add up

```text
(retention_bytes + 256 MiB) x shards x replicas
```

over its streams, and the fixed bound for its caches. It would refuse a create
or an update that passes the limit, and any stream without size retention.
Retention does the rest. The sum is checked in one place and is never stale.

| | Count (this page) | Reserve at create |
| --- | --- | --- |
| At the limit | New writes are refused, old data stays | Old data is deleted, new writes go on |
| Tenant without size retention | Works | Its streams have to change first |
| Streams with atomic commits | Work, but only grow | Not possible: they refuse retention |
| Exactness | Overshoot by the formula above | Passes the sum by what arrives in one retention tick, 60 s |
| Unused capacity | Free for other streams | Reserved whether used or not |
| Size of the work | Seven slices | About one |

Recommendation: count. The issue asks for a refusal at publish against retained
bytes, and a quota that deletes a tenant's records to make room is the choice
this page rejects under "Getting space back". If NineLives needs a limit before
slice 5 can ship, build the reservation first. It stays useful as a check beside
the quota.

**2. Should the disk guard refuse by default in 0.9?** Recommendation: no, warn
only, for the reason given with the guard. The cost is that by default a disk
can still fill up and stop the member.

**3. Should polls stop for every tenant when half of a disk reserve is gone?**
One tenant can then hold up the others' consumers on that broker.
Recommendation: yes. The member would otherwise fill the disk and stop, which
ends everyone's polls and publishes on it.

**4. Should repeated extensions of a durable claim be bounded?** They are the
one write a tenant can repeat without end at its limit. Recommendation: not in
the first version. Each needs a live claim and writes one small entry, and the
usage metric shows it. Revisit it if a real workload does this.

## To measure while building

- Whether real Kafka producers surface `POLICY_VIOLATION` cleanly for a
  transient condition. Slice 1 decides with the clients in hand.
- Whether `M`, the distance from the limit at which a tenant is full, is right.
  It comes from no measurement either.
- Whether a sixteenth of the limit, up to 1 GiB, is a good group allowance. It
  comes from no measurement. Queues of very small records, each acked on its
  own, are the case to look at: an ack can take as much log as the record it
  finishes, so trimming refills little, and such a queue can still get stuck
  with unread records.
- What the reports of tens of thousands of busy shards cost the control-plane
  leader. At 1024 shards a request, 10,000 changing shards are ten requests
  every 5 s.
