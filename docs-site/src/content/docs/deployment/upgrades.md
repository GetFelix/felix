---
title: Upgrades and compatibility
description: What happens when two versions of Felix meet on the client protocol, between brokers, against the control plane and on a broker's own disk, and the upgrade order that follows.
---

Two versions of Felix can meet in five places. This page says what happens on
a mismatch in each. What changed in each release is in the
[release notes](/release-notes/). There is no upgrade from 0.7 to 0.8: a 0.8
cluster starts on empty data directories, and
[Upgrading to 0.8](/release-notes/upgrading-to-0-8/) says what to do.

## The five compatibility surfaces

| Surface | Between | On mismatch |
|---|---|---|
| Client protocol | client ↔ broker | Negotiated; old and new interoperate |
| Internal protocol | broker ↔ broker | Version bump is a **hard cutover**; new *kinds* are additive |
| Control-plane REST | broker ↔ control plane | Additive JSON; old and new interoperate |
| Fleet features | broker ↔ every other broker | Off until an operator finalizes it, which needs every serving broker to have it; then an older broker is refused |
| Storage format | broker ↔ its own disk | Unknown version **refuses to start**; no rollback |

### Client protocol: negotiated, so order does not matter

`felix-wire`'s frame flags are capabilities, not a version. A client offers
`Auth.client_flags`, the broker answers `AuthOk.server_flags`, and each side
uses the intersection. A peer that predates negotiation sends or receives a
plain `Ok`, which is read as `ORIGINAL_V1_FLAGS`. Those are the three bits that
existed before negotiation, and the set is frozen: adding to it would make new
clients assume support that old brokers do not have.

An unknown flag bit is *rejected*, not masked off, because a flag selects the
payload layout and ignoring one means confidently misparsing the body.

**So within 0.8, clients and brokers upgrade independently, in either order.**
0.7 and 0.8 do not mix: a 0.8 broker refuses a 0.7 client with `below_baseline`,
and a 0.8 client refuses a 0.7 broker. Between two 0.8 releases, a new client
against an old broker loses the features the old broker did not advertise, and
nothing else.

An old client against a new broker keeps the behaviour it was built for. For
example, a consumer group created on a Raft shard by a client that does not
offer `FEATURE_LEADER_CLAIMS` holds `durable` claims, and only a client that
offers it creates `leader` groups. A group that exists keeps its setting
whichever client polls it (see [Queues](/features/queues/)).

`VERSION` (1) exists for a change negotiation cannot express, such as a
header change. Bumping it would break every client at once, and nothing has
needed to.

### Internal protocol: a version bump is a cutover

`INTERNAL_VERSION` (1) is checked on every frame. A peer speaking a
different one is refused. There is no negotiation: no capability
exchange in `Hello`, and no way to speak an older dialect on request.

**A bump therefore requires every broker to restart together.** There is no
rolling upgrade across it, and no partial cluster. That is deliberate. The
design says the version exists for "the change that cannot cover: the header, or
an existing body layout". It is still a maintenance window, so plan it as one.

Adding a message kind is the additive path, and behaves differently in each
direction:

- **New broker → old broker.** The old one does not know the kind. A current
  broker steps over the frame and answers `UnsupportedKind`, keeping the
  stream. A much older one drops the stream instead, and
  because those streams multiplex every in-flight request to that peer, it takes
  the requests with it. They are retried, so the cost is latency, not loss.
- **Old broker → new broker.** Nothing happens. An old broker never sends a kind
  it does not have.

**So during a rolling upgrade, upgrade brokers one at a time and let each settle
before the next.** A new broker will send new kinds to peers that may refuse
them, and refusal is the designed outcome. You are waiting out the
window in which that costs a dropped stream rather than a typed answer.

### Control-plane REST: additive, and the broker tolerates absence

The broker seeds from the control plane and watches its change feed. The shapes
are serde types shared through `felix-common::membership`, and optional fields
default to the pre-existing behaviour, so a field a broker does not know is
ignored and one the control plane does not send takes its default.

**Upgrade the control plane first.** A new broker may report fields an old
control plane drops (the reports still land, minus the new information), while
an old broker against a new control plane simply does not use what it cannot
see. Neither direction fails, so the order is only a preference.

**Draining a broker that serves in-memory streams during a roll.** A control
plane on this release moves an in-memory stream's shard off a broker that is
still up in two steps: it releases the shard, and names the new owner only once
the broker reports on a heartbeat that it closed it. A broker on an older
release closes the shard but never sends that report, so the shard stays
unavailable until the broker is marked down. While some brokers are older than
the control plane, either upgrade the brokers before the control plane, or stop
an older broker rather than drain it: once it is marked down its shards are
placed elsewhere at once.

**Clean stops and crashes.** A broker now records in
`<FELIX_DURABLE_STORAGE_DIR>/run-state` whether it stopped cleanly. Under
`FELIX_DURABLE_FSYNC_MODE` `periodic` (the default) or `none`, one that
crashed, or whose SIGTERM drain ran past `FELIX_SHUTDOWN_DRAIN_TIMEOUT_MS`,
starts under a new storage id. The first start on this release finds no record and keeps its id
unless startup would repair a torn tail, so a roll of brokers stopped with
SIGTERM changes no id. Give the drain time to finish during a roll: each copy
on a broker killed partway through rejoins its Raft group as a new member, and
the leader has to send it the shard again. A downgrade and
upgrade again keeps whatever the newer release last recorded, so a crash on
the older release in between is not detected.

**A first start of the metadata Raft group.** Members now record each other
before any of them votes
([forming the group](https://github.com/GetFelix/felix/blob/main/docs/metadata-raft-design.md#forming-the-group)),
over a new peer route, `POST /internal/raft/v2/forming`. A group that already
runs never uses it, so upgrading one within a release line needs nothing
(from 0.7 to 0.8 the group starts over: see
[Control plane metadata in 0.8](#control-plane-metadata-in-08)). A group that has not
formed yet needs every control-plane member on a release with the route: a
member on an older release answers 404, and the others wait and log
`it runs a build without the forming route`. Start a new cluster with every
member on the same release.

Members also say which member they are when they answer, and a first start
counts an empty answer only for the member that gave it. A member on a
release that predates this is not counted, and the others log
`its answer does not say which member it is`. A group that already runs is
not affected here either.

**`stream.create` grants.** Write a policy with the create-only action only
once every control-plane member runs a release that has it. An older member
answers the policy write with `400`, leaves the action out of the tokens it
mints, and refuses a create from a token that carries only it. A refresh at an
older member that leaves a token with no permissions ends that refresh chain,
so a create-only component has to exchange again.

### Fleet features: on only when an operator finalizes them

A change to how brokers treat each other, such as how a key maps to a shard,
cannot be negotiated per connection: two brokers can parse every frame and
still route the same key differently. Those changes ship as fleet
features. Each broker reports the ones it implements when it registers, and
the control plane tracks which ones every live or draining broker
*supports*. Support alone turns nothing on. A feature is *enabled* only when
an operator finalizes it, and brokers act on the enabled set alone.

**So a rolling upgrade is safe to stop or reverse at any point before the
finalize.** Old and new brokers mix freely, and any broker can be rolled back
on its own. Nothing changes behaviour until you finalize.

**Finalizing is one-way.** The control plane refuses to finalize while any
serving broker lacks the feature. After it, a broker without the feature is
refused at registration with 409 naming the feature, and exits, rather than
being let in to switch the fleet's routing back. That holds for a broker that
was down during the finalize too.

Once `raft_snapshot_offsets` is finalized, each Raft stream shard's leader
writes a marker into its log that changes how later entries number their
offsets. Do not start an older build on a data directory after that: it
cannot read the log, and it may delete the newest segment, acknowledged
records included, before it refuses to start.

**Every 0.8 cluster starts with them finalized.** There is no older build to
roll back to, so the control plane finalizes every feature its brokers
report, in order, except four. `publisher_principal` stays an opt-in because
it grows every record by its publisher's id. `encrypted_storage` and
`storage_refusals` are finalized only on a new cluster
([below](#encrypted_storage)).
`raft_written_commit` relaxes
how often Raft logs fsync, so the control plane finalizes it only on a new
cluster: one whose shards were never placed on a broker, whose control plane
was never restored from a backup, and whose brokers have not registered
twice. A cluster that is not new keeps fsyncing on every Raft commit until
you finalize it ([below](#raft_written_commit)). The control plane
finalizes at the first broker registration, and under the Raft backend once
every member runs this release. `joint_fence` and `replica_election` belonged to
the 0.7 replica election, which is gone with the 0.7 replication protocol:
no broker reports them, so neither can be finalized. If a control-plane
member is still starting when the brokers register, the control plane
retries in the background for up to ten minutes and then logs a warning;
its placement passes keep trying after that. The runbook below applies to
`publisher_principal`, to `raft_written_commit`, `encrypted_storage` and
`storage_refusals` on a cluster that is not new, and to features added after 0.8.

#### The 0.8 baseline

Every 0.8 broker reports the same baseline of fleet features: everything it
implements except `publisher_principal`, `raft_written_commit`,
`raft_batch_entries` and `raft_cache_batch_entries`, and uses them from its
own start.
No setting removes one. The control plane refuses a broker that does not
report the whole baseline at registration with 409 (`below_baseline`),
because such a broker predates 0.8:

```text
node broker-2 does not report the 0.8 baseline fleet feature(s)
generation_start, majority_ack; it predates 0.8: run a 0.8 build
```

Run a 0.8 build on that broker. There is no rolling upgrade from 0.7.

#### Runbook: rolling out a fleet feature

1. **Roll every broker** to the new build, one at a time as in
   [Upgrade order](#upgrade-order). Nothing turns on yet.
2. **Verify.** Run the new build for as long as you would want the option to
   roll back. Check that the feature shows as supported and that no broker is
   missing it:

   ```bash
   felixctl features ls
   felixctl features finalize jump_hash_routing --dry-run
   ```

   The dry run names any live or draining broker that lacks the feature. A
   broker that is down is not counted, and will be refused if it comes back
   on the old build, so replace or retire it first.
3. **Finalize.** This is the point of no return for the feature:

   ```bash
   felixctl features finalize jump_hash_routing --yes
   ```

   Every broker turns it on within a heartbeat. Watch
   `felix_broker_fleet_feature_enabled{feature="jump_hash_routing"}` go to 1
   on each broker, or `GET /v1/fleet/features`.

After step 3, rolling back means a build that still has the feature. There
is no way to disable a finalized feature.

What finalizing `jump_hash_routing` changes: streams created from then on map
routing keys to shards with jump consistent hashing, which keeps most keys in
place should a stream's shard count ever grow (it cannot change today). Streams that already exist keep the modulo mapping they were created
with, and nothing about them moves.

#### `generation_start`

A Raft shard marks the start of each leadership with its term, so this feature
changes nothing about how a shard runs. Brokers still report it, a new cluster
still finalizes it, and the control plane still requires it before
`majority_ack` and the features after them. Finalizing it
writes nothing to disk and is one-way like any fleet feature: a broker that
does not report it is refused at registration once it is enabled.

#### `majority_ack`

Changes nothing on a Raft shard. A `Quorum` publish is acknowledged once a
majority of the shard's copies has committed it, with or without this
feature. It is still reported and finalized in order, and the control plane
refuses to finalize it until `generation_start` is enabled. It is a
prerequisite of `lease_free_reads` and `fenced_caches`.

#### `lease_free_reads`

Changes nothing about how a Raft shard reads. A `Quorum` read is bounded by the
shard's commit index. A cache get or watch confirms leadership with a read-index
round, and a group or atomic-commit state read takes one too (see
[Semantics](/architecture/semantics/)).

Every 0.8 broker reports it as part of the [baseline](#the-08-baseline). The
control plane refuses to finalize it until `generation_start` and
`majority_ack` are enabled.

#### `atomic_commit`

Once finalized, a cluster member accepts atomic commits: an event and its state
updates written as one record. Until then a commit over QUIC is refused with
`invalid_request` ("atomic commits are not enabled for this fleet"). The
record needs a replication mark an older build refuses.

- Replication carries it. A replica that predates the record would refuse
  the batch and stop replicating, so the cluster waits for the whole fleet.
- A single broker accepts commits from the start: it has no replicas.
- A new cluster starts with it finalized.
- Clients see nothing until a client commits. See
  [Atomic commits](/clients/rust/groups-and-commits/#atomic-commits).

#### `publisher_principal`

Once finalized, a durable stream stores the principal that published each
record, and subscribers and consumer groups that ask are told it (see
[Who published an event](../../api/broker-api/#who-published-an-event)).

- It is the one-way step. The feature is what lets a broker write a record
  with its publisher, and the finalize cannot be undone. Take a backup first.
- Replication carries it. A follower that predates the feature refuses a
  batch with publishers, which is why it waits for the whole fleet.
- Each record grows by its publisher's length plus one byte: about
  65 bytes for a 64-character principal id. A record from a connection with no
  principal grows by nothing.
- A single broker has no fleet; `FELIX_RECORD_PUBLISHERS=true` turns it on
  there, with the same one-way step.
- Clients see nothing unless they ask. A client that asked gets the
  publisher on records written after the finalize, and none on older ones.

#### `group_cursor_dependencies`

Has no effect from 0.8 on. A 0.7 broker used it to gate a consumer-group
cursor layout that recorded the dead letters it depended on. 0.8 keeps group
state in the shard's Raft log, so nothing reads or writes that layout. The
name is still reported and finalized so a mixed fleet agrees on it.

#### `fenced_caches`

Changes nothing on a Raft shard: a `Quorum` cache write is acknowledged on a
majority commit like a stream's. It is still reported and finalized in order,
and the control plane refuses to finalize it until `generation_start` and
`majority_ack` are enabled.

#### `stream_incarnations`

Once finalized, every stream the control plane creates gets an incarnation,
higher for every creation of its name, and brokers keep each incarnation's
logs, group positions and dead letters in directories of their own. A stream
deleted and created again under the same name then starts empty on every
broker, including one that was down for the delete: the control plane keeps a
tombstone per deleted name and serves it in the catalog snapshot.

Before the finalize a deleted stream's data stays on the brokers, and the
control plane refuses with 409 to create a stream under a name deleted since
this release, naming the finalize to run first. A stream created again under
an older deleted name still reopens the old data. That data goes once the name
is deleted again after the finalize.

- Upgrade every control-plane instance first. Under the Raft backend the
  finalize is refused with 409 until every member is at metadata version 10,
  when proposed through an upgraded member. A member below version 10, such
  as one still on `v0.6.0-preview.7`, does not know the feature and accepts
  it. That is safe from version 14 on: until every member is at 14, streams
  are created at incarnation 0 and no delete of one records a tombstone, on
  every member. A cluster that ran an unreleased build between versions 10
  and 13 may need members rebuilt from a snapshot; see
  `docs/metadata-raft-design.md`.
- **Under Raft, deletes keep shard state until every member is at metadata
  version 10.** Before that, deleting a namespace or tenant keeps its streams'
  and caches' shard assignments, as the older release does, so every member
  holds the same state. From then on a delete takes them.
- Every broker must report it. A broker that predates it would keep a new
  stream's records in the directory a deleted stream of that name used.
- Nothing moves on disk. Existing streams keep incarnation 0 and their
  directory names. Downgrading a broker below the release that added it loses
  sight of incarnated streams' data, which sits in directories it does not
  look for.
- Brokers check it. Once a broker has seen a stream with an incarnation it
  records that on disk, and from then on, and from the start after a restart,
  opens a stream's logs only at the incarnation the catalog registered; a
  follower refuses records for an incarnation it does not hold until its
  catalog catches up, which it polls for at once. A broker never moves a name
  to a lower incarnation or to one the control plane deleted, and refuses a
  catalog record without the incarnation for a name it has seen incarnated;
  `felix_broker_stream_incarnation_refused_total` counts both.
- The finalize is one-way. As with every fleet feature, it cannot be
  undone, and a broker that does not report it is refused from then on.
- Clients see nothing. Stream answers carry `incarnation` once it
  is not 0.

#### `cache_incarnations`

The same as `stream_incarnations`, for caches. Once finalized, every cache the
control plane creates gets an incarnation, and brokers keep each
incarnation's entries and counters in directories of their own, so a cache
deleted and created again starts empty on every broker, including one that
was down for the delete.

- Upgrade every control-plane instance first. Under the Raft backend an
  upgraded member refuses the finalize with 409 until every member is at
  metadata version 14. A member still on the older release does not know
  the feature and accepts it. That is safe, because the members still apply
  every entry alike. Until every member is at version 14, caches are created
  at incarnation 0 and no cache delete records a tombstone; a cache create
  through an upgraded member is refused with 409 meanwhile. Finalize through
  an upgraded member anyway.
- Every broker must report it. A broker that predates it would open a new
  cache in the directories a deleted cache of that name used.
- Nothing moves on disk. Existing caches keep incarnation 0, their
  directory names and their data. Before the finalize a deleted cache's data
  stays and a cache created again under the name reopens it, as before.
- Brokers check it. Once a broker has seen a cache with an incarnation it
  opens a cache's logs only at the registered incarnation, refuses stale
  registrations (`felix_broker_cache_incarnation_refused_total`), and a
  follower refuses cache and counter records for an incarnation it does not
  hold.
- The finalize is one-way.
- Clients see nothing. Cache answers carry `incarnation` once it is
  not 0.

#### `head_trim`

Once finalized, a durable stream accepts head trims: a trim record that hides
the stream's history below an offset. Until then a broker in a cluster refuses
every trim and writes nothing. A `trim_before` over QUIC is refused with
`feature_not_enabled` and `detail.reason` `head_trim`. The Kafka listener
has no request that trims.

- It is the one-way step. The finalize cannot be undone. Take a backup
  first.
- On Raft a trim is an entry of its own kind, so it also needs
  [`raft_head_trim`](#raft_head_trim).
- A single broker allows trims from the start: it has no followers.
  A data directory that trimmed as a single broker joins a cluster only once
  that cluster has finalized `head_trim`, since a log that has trimmed holds
  records an older broker cannot read. So the first trim writes a `head-trimmed` marker in the data directory,
  before the trim record, and a broker holding it that registers with a
  fleet that has not finalized `head_trim` deregisters and stops with an
  error saying so. Finalize `head_trim` first, then start it.
- The control plane mints the `stream.trim` grant into broker
  tokens only once `head_trim` is finalized, since a broker that predates
  the action refuses a whole token naming it. `stream.manage` lets a holder
  trim before that.
- Clients see nothing until something trims. Reads below a trim's
  floor are then refused as too old, with the trim's headers for a client
  that offered `FEATURE_HEAD_TRIM`.

#### `raft_head_trim`

Once finalized, a stream shard that runs on Raft accepts head trims too. It
needs `head_trim`. Until then a broker in a cluster refuses a trim on a Raft
shard with `feature_not_enabled` and `detail.reason` `head_trim`, and
proposes nothing. A trim on Raft is an entry of its own kind that a broker
built before it refuses, and replication to that broker would stop at the
entry. A single broker allows Raft trims from the start.

- A new cluster starts with it finalized.

#### `raft_follower_read`

Once finalized, a follower of a stream shard on Raft serves a resume from an
offset or from `earliest`, or a cursor subscribe, itself, after it has asked the
leader for a read index and applied it. That keeps it from serving records below
a head trim the leader already answered. Only the leader answers a page read
(`stream_read`), before and after. The read index
is a Raft message a broker built before it does not know. Until then a
follower answers such a subscribe with a redirect to the shard's leader, or
with a retryable `shard_unavailable` (`not_ready`) when it knows none. A tail
subscribe is redirected the same way. A single broker has it from the start.

A 0.8.0 follower has a bug here: until it receives a head trim, it can still
serve the trimmed records after the leader answered the trim (#4139). Retention
and purges on a Raft shard rest on a head trim too. Only an upgrade of the
follower's broker fixes it, so upgrade every broker. Until then, if trimmed
records must not be read again, publish a record to the shard after the trim,
with the stream at `Quorum`, and wait for its acknowledgement. A 0.8.0 follower
then waits for that record, and so for the trim before it, before it serves a
new read.

At `Leader` one record is not enough: a failover can lose it although it was
acknowledged, and the gap opens again. On such a stream, publish one again after
each failover until every broker is upgraded. 0.8.0 creates durable streams at
`Quorum` by default, but one made on a 0.8 preview, or with
`--consistency leader`, can be at `Leader`. `felixctl stream info` shows the
level.

A 0.8.0 broker cannot tell a follower which log entry a read needs. While a
shard's leader still runs 0.8.0, followers on a later build redirect these reads
to it, so clients keep reading through a rolling upgrade. If the leader moves to
a 0.8.0 broker while a follower is sending history, the subscription ends with
`shard_moved`, and `Client` resumes it after the last record it delivered.

- A new cluster starts with it finalized.

#### `raft_written_commit`

Once finalized, a Raft shard on a broker whose `fsync_mode` is `periodic` or
`none` counts an entry toward its commit once the entry is written, and its
log fsyncs on the broker's periodic schedule (once a second under `none`)
instead of on every commit. That
is the loss window of `periodic`: a power cut
of a majority of a shard's brokers before the flush can take records that
were acknowledged. A broker applies it when it next opens a shard, so a shard
already open keeps fsyncing on commit until its broker restarts. Brokers on
`on_commit` are not affected. Once finalized, do not downgrade a broker to a
build that does not report it: that build would move a copy aside without the
reservation the next epoch needs.

- A new cluster starts with it finalized. A restored cluster, or one whose
  brokers served before, keeps fsyncing on commit until you finalize it with
  the runbook above.

#### `raft_alone_reform`

Once finalized, a broker that holds the only copy of a replication factor 1
Raft group can re-form it itself after a machine crash that rotated its
storage id, by asking the control plane to record the group's next epoch. The
control plane writes it only when the group is alone on that broker, with no
set change or move in flight. Finalizing it needs every control-plane member
at metadata version 55. Until then such a group stays not ready after the
crash, as before.

- A new cluster starts with it finalized.

#### `record_headers`

Once finalized, a durable stream in a cluster accepts record keys and headers
from clients that send them, stores them with the record, and replication and
forwarding carry them. Until then a broker in a cluster does not offer
`EXT_RECORD_HEADERS`, so a client never sends any. A frame that carries them
anyway is refused as invalid (`unsupported frame flags`) and nothing is stored.

- It is the one-way step. The finalize cannot be undone. Take a backup
  first.
- On Raft the record is an entry of its own kind, so it also needs
  [`raft_record_headers`](#raft_record_headers). A forward that carries keys
  or headers goes only to a broker that offered `RECORD_HEADERS` in its
  handshake.
- MQTT forwards need the owner to be on a build that offers
  `SEQUENCED_FORWARDS` too. During a rolling upgrade, an MQTT message that
  reaches an upgraded broker for a shard an older broker owns is refused
  `not_owner`, which is what every broker did before forwarding existed. It
  is forwarded once the owner is upgraded.
- Kafka keys and headers reach this format only with
  `FELIX_KAFKA_RECORD_HEADERS=true`, which is off by default. Enabling the
  Kafka listener alone never stores keys or headers, though nearly every Kafka
  producer sends keys. Setting it is the one-way step for those producers.
- A single broker accepts headers from the start, unless
  `FELIX_RECORD_HEADERS=false`. A data directory that stored a record with
  headers joins a cluster only once that cluster has finalized
  `record_headers`, since an older broker cannot read the record. So the
  first such record
  writes a `record-headers` marker in the data directory, before the record,
  and a broker holding it that registers with a fleet that has not finalized
  `record_headers` deregisters and stops with an error saying so. Finalize
  `record_headers` first, then start it.
- A new cluster starts with it finalized.
- Nothing changes for a client that never sends headers.
  One that does learns at connect time whether the cluster accepts them.

#### `raft_record_headers`

Once finalized, a stream shard that runs on Raft stores record keys and
headers, and the publisher id when `publisher_principal` is finalized, in its
log entries, so every member holds them. It needs `record_headers`. Until then
a broker in a cluster refuses a publish with headers to a Raft shard with
`feature_not_enabled` and `detail.reason` `record_headers`, and proposes
nothing; a publisher id is not stored. Such a record is an entry of its own
kind that a broker built before it refuses, and replication to that broker
would stop at the entry. A single broker allows them from the start.

- A new cluster starts with it finalized.

#### `raft_atomic_commit`

Once finalized, a stream shard that runs on Raft accepts atomic commits
(`commit` and `commit_if`). It needs `atomic_commit`. Until then a broker in a
cluster refuses a commit to a Raft shard with `invalid_request` and proposes
nothing. A commit is an entry of its own kind that a broker built before it
refuses, and replication to that broker would stop at the entry. A single
broker allows them from the start.

- A new cluster starts with it finalized.

#### `raft_conditional_batches`

Part of the 0.8 baseline, so it gates nothing in 0.8: every broker reports it
and uses it from its own start. The name stays because brokers report it by
name. A conditional batch of several records waits on `raft_batch_entries`.

#### `raft_consumer_groups`

Once finalized, a stream shard that runs on Raft serves consumer groups. Until
then a broker in a cluster refuses a group operation on a Raft shard with
`invalid_request` and proposes nothing. A group write is an entry of its own
kind that a broker built before it refuses, and replication to that broker
would stop at the entry. Claims are held by the shard's leader only, so after
a leader change the next leader hands out what was in flight again at once
(at least once delivery).

- A new cluster starts with it finalized.

#### `raft_stream_purge`

Once finalized, a stream shard that runs on Raft frees the disk below its head
trim: each member writes a stream snapshot at a point below its floor and
deletes its log up to it, and a member that fell behind the purge catches up by
installing that snapshot. It needs `head_trim` and `raft_head_trim`. A build
older than this release refuses every stream snapshot, so a purge would leave
it stuck behind its leader; that is why it waits for the whole fleet. Until
then a Raft shard keeps its whole log. A single broker allows it from the
start.

- A new cluster starts with it finalized.

#### `raft_snapshot_offsets`

Once finalized, a stream snapshot on a Raft shard carries the offset after
its last entry, so a member that installs it resumes at that offset. A build
older than this release refuses a snapshot laid out that way, so it waits for
the whole fleet. Until then snapshots keep the older layout, which is right
while every entry takes one offset. A single broker allows it from the start.

- A new cluster starts with it finalized.

#### `raft_reform_offsets`

Once finalized, a re-formed Raft epoch starts at the first offset its base
records, not at one derived from the first index, and the re-form survey
reports each copy's next offset. It is part of the 0.8 baseline, but a
finalize needs the control plane at metadata level 61. Until then a re-form
starts the epoch's offsets at its first index, which an older broker derives
by itself.

#### `raft_batch_entries`

Once finalized, a stream shard's leader on Raft proposes a publish of several
records as one entry, so a leader change commits all of the batch or cuts all
of it, and an idempotent producer's batch is checked as one. Until then a plain
publish of several records is an entry per record, and a conditional or
idempotent publish of several is refused with nothing written. It needs
`raft_snapshot_offsets` and `raft_reform_offsets` first, and the control plane
at metadata level 63. It is not in the baseline: a broker waits for the control
plane to finalize it, and every new cluster does after registration. Once it is
finalized, a broker built before it is refused at registration, since it would
refuse the entries and stop replicating its copies. A single broker allows it
from the start.

#### `raft_cache_batch_entries`

Once finalized, a Raft cache shard's leader puts the writes that queue while it
appends into one entry. It needs `raft_batch_entries` first, and every new
cluster finalizes it right after that one. A build with only
`raft_batch_entries` refuses a packed cache entry, so this is a feature of its
own. Until it is finalized each cache write is an entry. A broker built before
it is refused at registration once it is finalized.

- A new cluster starts with both finalized.

#### `encrypted_storage`

Once finalized, a broker with `FELIX_ENCRYPTION_ROOT_KEY_FILE` seals the shards
of each tenant that has an encryption key: a shard gets a keyring when it next
opens, and its new segments are encrypted. A build before 0.9 takes an
encrypted segment for a damaged one, so until it is finalized no broker makes a
new keyring, and a data directory that holds an encrypted segment is refused by
a fleet without it. A shard that already has a keyring keeps opening under it.

A broker with an encryption root key and `FELIX_DURABLE_STORAGE_DIR` refuses to
start without `FELIX_NODE_ID`, `FELIX_NODE_ADVERTISE_ADDR` and a node credential,
so that it registers with the control plane, which needs every broker's report
before it retires an old tenant key. Set them before adding a root key.

Give every broker with durable storage the root key before you add the first
tenant key. One without it opens no shard of a tenant that has a key, rather
than write it in the clear, so a shard with most of its replicas on such brokers
stops at their next restart. New shards of the tenant are placed only on brokers
that report a root key, and wait if there are fewer of those than the
replication factor.

Retiring a tenant key version (`DELETE /v1/tenants/{t}/encryption-keys/{kid}`)
needs every control-plane member at metadata level 68 and every broker on a
0.9 build, which reports `tenant_key_retire`: until then each retire is
refused with `409` and nothing changes. A broker before 0.9 would drop a
retired version it still needs. See
[A tenant key version will not retire](/deployment/diagnosing/#a-tenant-key-version-will-not-retire).

- A new cluster starts with it finalized.
- A cluster upgraded from 0.8 waits for you. Finalize it once you no longer
  want to roll back; from then on no broker may run a build before 0.9.

#### `storage_refusals`

Once finalized, a broker that refuses a write forwarded to it because its disk
is low says so, and the client gets `overloaded` with reason `disk_low`. A build
before 0.9 cannot read that answer, so until then the broker answers
"unavailable": the forwarding broker tries again until its budget runs out, and
the client gets `shard_unavailable`. A write sent to the shard's leader directly
gets the right error either way.

- A new cluster starts with it finalized.
- A cluster upgraded from 0.8 waits for you, as for `encrypted_storage`.

A control plane older than fleet features sends none, so brokers keep them
all off. Under the Raft backend a broker's features are kept, and a feature
can be finalized, only once every control-plane member is at metadata
version 2; a broker registered before that reports them again on its next
restart. `jump_hash_routing` needs metadata version 3, because a member
before it would store a jump-hash stream as modulo: until every member is
there the finalize, and any request for a `jump_hash` stream, is refused
with 409. Upgrade the control plane first.

Under the Raft backend a member is added to the group only if it runs a
build at or above the metadata version the group already uses: the one a
finalized fleet feature needed (10 for `stream_incarnations`, 3 for
`jump_hash_routing`, 2 for the others), or the newest one any committed
entry needed, such as 10 once a delete has taken shard state. The leader
asks the new member before the membership changes and refuses a lower
build, or one that does not report a version, with an error naming both
versions. Added anyway, it would refuse entries the other members apply,
and its metadata would part ways with theirs. While neither applies, an older
build may join, as it would part-way through a rolling upgrade.

A member already in the group that comes back on an older build, for
example after its volume was lost, is held rather than fed: the leader
sends it no entries and no snapshot, logs a warning once, and sets
`felix_meta_raft_member_below_floor{member}` to 1. The leader holds a
member only on evidence: the member reported an older version, or it lost
the log it had acknowledged and has not reported a version since. A member
that answers with a conflict before it has accepted anything from the
current leader, as an empty one does, is held only until a probe of that
member alone answers, or gives up after 200 ms and a second try of up to a
second: a version at the group's or no answer releases it. After a leader change, a member that is behind can be
held that briefly for each conflict while the leader finds where their logs
match. A member that is slow to answer or cannot be asked is otherwise not
held. A held member that is behind gets no heartbeats either, so it may
call elections; the others refuse them while they hear from the leader, but
once it is released it can cost one extra election. The group keeps committing with the other members, but a held
voter is one fewer failure the group can survive. Upgrade that member; replication to it resumes within about a
second of it starting on a build at the group's version.

### Storage format: the one that does not roll back

The format version is in every segment header, and one the build does not
read, older or newer, is a `Corruption`, not a warning. A broker will not open
a log written by another format version.

That makes a storage format bump irreversible without restoring from backup: a
broker that has written one segment at the new version cannot be rolled back to
the old build, because the old build refuses to read its own data directory.

Two things soften it, and neither is a rollback path:

- Indexes are derived. A `.index` file whose version does not match is
  rebuilt from the segment it describes, so the index format can change freely.
- The generation history is derived too. An `epochs` file that is absent,
  short, or fails its checksum reads as empty rather than failing, which costs
  automatic divergence repair and never a record.

**So before an upgrade that changes `FORMAT_VERSION`: take a backup, and treat
the rollout as one-way.**

This build reads and writes storage format 9 only. A segment of any other
version is refused at open, before any record is read, so a data directory an
older release wrote does not open on this build and nothing in it is cut. 0.8
starts fresh: move to it with a new data directory. Generation-start records,
atomic commits, publishers, trims, and keys and headers all go into the same
version 9 segment once their feature is enabled.

Format 9 is frozen for 0.8. A Raft log from an earlier 0.8 preview that holds a
piece entry (one record of a conditional or idempotent batch, written before
batch entries) is refused when the open or a read reaches the piece: start such a shard on
an empty data directory.

### A recreated control plane

A Raft control plane picks a random **group id** when its metadata group first
forms, and keeps it for the life of the group. A broker with durable storage
writes the group id it first served under into its data directory, in a file
named `controlplane_group`, and checks it against the control plane every time
it starts.

A broker refuses to start when:

- its data directory names a different group id. The control plane was
  recreated (new volumes, or a release whose control plane starts from empty
  data directories), and the streams this broker holds belong to a catalog
  that no longer exists. Serving them under the new catalog would mix old
  records into new streams that happen to reuse a name.
- its data directory already holds data but names no group id, and the
  control plane recorded its group id on an empty catalog. That control plane
  was created fresh, so nothing says which catalog the data belongs to.

The second also happens after a restore that left `controlplane_group` out. The
error names the path where the file belongs. If the directory holds shard data,
copy the file there from the broker's backup or its old data directory, and
start the broker again.

If the control plane lost its volumes, leave the broker's data directory as it
is and read
[Restoring beyond quorum loss](/architecture/metadata-raft/#restoring-beyond-quorum-loss).
Felix 0.8 has no tested way to bring the old group back, and the brokers hold
the only copy of the streams.

If you recreated the control plane on purpose and do not need the old data,
stop the broker, move its data directory aside and start it with an empty one.
It joins as a new, empty broker. When every broker does this, every stream and
cache is lost.

A broker that is already running when the control plane is recreated refuses
the new catalog's snapshots and change-feed pages and stops, with the same
message, rather than serving its old data under the new catalog. An answer
that names no group at all, from a control-plane member that has not applied
the record yet, is skipped and asked for again.

An empty data directory adopts the control plane's group id on its first
start. A control plane on the in-memory backend has no group, so its brokers
skip this check.

#### Upgrading an existing cluster to the release that adds the check

Existing broker data directories name no group id, and they keep their data:

1. Upgrade every control-plane member first. The group records its id once
   all members run the new release (metadata level 32) and a leader exists.
   Because it already holds streams, it records that the id was taken over an
   existing catalog. `GET /v1/cluster/identity` then answers with
   `"adopts_existing": true`. Until every member has reported its version
   once, stream and cache creates answer `503`.
   From then on a member cannot roll back to a release before level 32.
2. Then roll the brokers as usual. Each one finds data and no group id, sees
   `adopts_existing`, records the group id and starts. Nothing is wiped.

A broker started before the record exists waits for it, logging that it is
retrying. A control plane that is still on the older release answers 404 and
the broker logs that it must be upgraded first; a node token without
`node.view:cluster:*` gets 403 and an error naming that permission. The broker
keeps retrying in each case and never starts without the check.

### The cluster's shard engine

The same record holds the cluster's **shard engine**, the engine that
replicates durable stream shards: `raft`. It is the only engine
a broker or control plane runs. `FELIX_SHARD_ENGINE` is retired: unset or
`raft` start, and `hybrid`, the replication protocol 0.7 used, is refused with
"FELIX_SHARD_ENGINE=hybrid is refused". A group formed by an older control
plane that recorded `hybrid` is not migrated. Start a new cluster with a new
control-plane store and empty broker data directories.

## Free disk space in 0.9

A 0.9 broker watches the free space on its data volume. By default it only
warns: below 5% of the volume or 5 GiB, whichever is smaller, it logs and sets
`felix_storage_disk_low` to 1. It takes writes as before, so a disk can still
fill up, and a full disk stops the broker's shards.

A later release will refuse new data on a low disk by default. Before you
upgrade to it, `felix_storage_disk_low` must be 0 on every broker. To get the
refusal now, set
[`FELIX_DISK_RESERVE_BYTES`](/reference/environment-variables/#felix_disk_reserve_bytes).
First check how much space retention leaves free: a volume that normally runs
with less than 1.25 times the reserve free stops taking writes and does not
start again by itself.

## Upgrade order

For a release that changes none of the versions above (the ordinary case):

1. **Control plane**, instance by instance. Readiness takes an instance out of
   rotation while it restarts, and brokers serve from the catalog they already
   hold while it is away. Under the Raft backend, restarting the *leader* pauses
   metadata writes for one election (about 1.2s).
2. **Brokers**, one at a time, waiting for each to report ready and for its
   shards to be back in their replica sets before the next. `felix_broker_raft_shards_stopped_on_storage_error` on the metrics port should
   be `0` before continuing. A copy that stopped during the previous restart is
   one that will not be there for the next.
3. **Clients**, whenever. The protocol negotiates.

If the release changes `INTERNAL_VERSION`, step 2 is not rolling: stop every
broker, upgrade, start every broker.

If it changes `FORMAT_VERSION`, back up first and do not plan to roll back.

If it adds a fleet feature, the feature stays off after step 2 until you
finalize it. See the runbook above.

`raft_memory_shards` turns nothing on. A broker serves in-memory stream
shards on the Raft engine whether or not the fleet finalized it, because it
has no other way to serve them, and reports it only so that a fleet that
finalized it still admits the broker. A broker restarted onto a new build
starts its in-memory shards empty and ends their subscriptions, as every
restart does.

## Control plane metadata in 0.8

0.8 does not upgrade a 0.7 control plane's metadata. There is no in-place
upgrade and no conversion tool. To move to 0.8, stop the cluster, start the
control plane and every broker on 0.8 with empty data directories, and recreate
tenants, namespaces, streams, caches, RBAC policies and tokens (steps below).

**Why.** 0.8 keeps the control plane's Raft state (log, vote, snapshot) in
`store/` under `FELIX_RAFT_DATA_DIR`, on the same storage engine the brokers
use. 0.7 and earlier kept it in one file, `raft.redb`, in that directory.
0.8 cannot read that file, and no tool converts it.

**What happens if you start 0.8 on a 0.7 data directory.** The member
refuses to start and names `raft.redb`. It writes nothing, so starting it on
0.7 again carries on where it stopped. A 0.8 member also never talks to a
0.7 one: their peer routes differ, so a mixed group is two partitions, not
one group.

**What starts over.** Everything the control plane holds: tenants,
namespaces, streams, caches, consumer checkpoints, signing keys (so every
issued token stops working) and shard assignments. The brokers' data does
not carry over either, since the new group knows nothing of the old streams
and caches. Wipe the brokers too. A 0.8 broker refuses to start on a 0.7 data
directory that holds a log, with or without a control plane; see
[Upgrading to 0.8](/release-notes/upgrading-to-0-8/#what-08-does-with-a-07-data-directory)
for exactly what it checks.

**How to move a cluster to 0.8.**

1. Stop every client, broker and control-plane member.
2. Keep the old data directories if you may want to go back.
3. Remove [retired variables](/release-notes/upgrading-to-0-8/#retired-settings)
   from your configuration. Some of them stop 0.8 from starting.
4. Start every control-plane member on 0.8 with an empty
   `FELIX_RAFT_DATA_DIR` and `FELIX_RAFT_INITIAL_CLUSTER_STATE=new`, as for a
   new cluster, with
   [bootstrap mode](/security/authentication/#bootstrap-mode-day-0) enabled.
5. Initialize an operator tenant and mint new broker credentials. 0.7 tokens
   no longer work, and new ones for the control plane have to be exchanged with
   `"audience": "felix-controlplane"`.
6. Start every broker on 0.8 with an empty data directory and its new
   credential.
7. While bootstrap mode is still on, initialize each of your other tenants with
   its issuers, admins and RBAC rules. A tenant made with
   `felixctl tenant create` has none, so no token for it can be had.
8. With a `felix-controlplane` token exchanged for each tenant, create its
   namespaces, streams and caches.
9. Turn bootstrap mode off, upgrade every client to 0.8 and issue new client
   tokens.

[Upgrading to 0.8](/release-notes/upgrading-to-0-8/) has the same steps with
commands.

**Going back.** Stop everything and start 0.7 on the directories kept in
step 2. Do not start 0.7 on a directory 0.8 wrote: 0.7 does not recognise
`store/`, creates an empty `raft.redb` beside it and starts as a new member
([#2424](https://github.com/GetFelix/felix/issues/2424)).

## Rollback

| Changed | Rollback |
|---|---|
| Nothing versioned | Reverse the order above |
| Client protocol capability | Safe; clients lose the feature |
| Internal protocol *kind* | Safe once every broker is back on the old build; see the note on credentialed forwards below |
| Fleet feature, not finalized | Safe; broker by broker |
| Fleet feature, finalized | **Not possible** to a build without it; a broker on such a build is refused. Roll back to a build that still has the feature |
| Control-plane metadata version (Raft) | Safe until something at the new level is written, such as a jump-hash stream, or the group identity, which the group records as soon as every member runs a release at level 32. After that, **not** below it: a member from metadata version 3 on refuses entries and snapshots with fields it does not know, and stops; an older one silently drops them. Roll the member forward |
| Control plane 0.7 to 0.8 (Raft) | Only to the 0.7 data directories kept before the move; see [Control plane metadata in 0.8](#control-plane-metadata-in-08) |
| `INTERNAL_VERSION` | Cutover again, in both directions |
| `FORMAT_VERSION` | **Not possible.** Restore from backup |

## What this does not cover

Topology, install steps and replacing a persistent volume are on
[Kubernetes Deployment](/deployment/kubernetes/). Adding, draining and
removing a broker have their own page:
[Adding, draining and removing brokers](/deployment/scaling/).

The two observable checks available during any upgrade:

```bash
# Copies stopped by a storage error. Zero before you continue.
curl -s http://broker:8080/metrics | grep felix_broker_raft_shards_stopped

# What a broker would actually run with, without starting it.
felix-broker --print-config
```

See [Observability](/features/observability/) for what to watch while a
rollout is in progress.

### A note on credentialed forwards

Forwarded publishes and cache operations carry the client's credential on
kinds of their own, and an upgraded owner refuses the credential-less legacy
kinds. That refusal is the fix. During a rolling broker
upgrade the two builds meet in both directions, and they behave differently:

- **Upgraded broker forwarding to an old owner.** The old owner answers
  `UnsupportedKind`. The forwarder sends the legacy kind once instead, and the
  publish goes through. That owner checks nothing either way, so nothing is
  lost that the upgrade had gained.
- **Old broker forwarding to an upgraded owner.** Refused `Unauthorized`, and
  the client's publish fails, until that broker is upgraded too.

The window lasts as long as un-upgraded brokers keep forwarding to
upgraded ones, so upgrade brokers quickly and in one pass, and expect publishes
that cross the boundary in that direction to fail with `Unauthorized` while it
is open. Rolling back closes it the same way in reverse.
