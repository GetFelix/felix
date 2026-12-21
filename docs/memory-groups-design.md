# In-memory stream shards as single-voter Raft groups: design

Status: decided. `MemLog` (step 2 of the pull request sequence), the
runtime's memory groups (step 3), their single-voter write path (step 4) and
the broker side of step 5 are built. The Raft engine serves every in-memory
shard in a cluster itself (`shards/raft/memory.rs`), with no fence, whatever
the fleet has finalized: `shards::memory` and the fleet switch between the
two paths are deleted (see "Serving on the engine"). The shard
lifecycle and its open path are deleted, and the lease gate lives on the
ingress router, not the fence. The fence's gates, its shard guard and the
servable set are deleted too; `fence::enter` and `fence::answer` stay as the
mapping from a memory group's lease answer to a refusal. A standalone broker
runs its in-memory streams as memory groups too, and one without a disk runs
the memory-only runtime (see "Brokers without a disk"). The move hold is
deleted; the non-Raft serving branches are not deleted yet. The
release in "Moving a live owner's shard" runs on the engine
([#3526](https://github.com/GetFelix/felix/issues/3526)). `FelixRaftReplace`
is still only planned. Tracks
[#3361](https://github.com/GetFelix/felix/issues/3361), one of the four core
0.8 items with [#3359](https://github.com/GetFelix/felix/issues/3359),
[#3360](https://github.com/GetFelix/felix/issues/3360) and
[#3362](https://github.com/GetFelix/felix/issues/3362). The questions still
open are listed at the end.

Decided in the 2026-11-27 architecture review: an in-memory stream shard runs
as a single-voter Raft group over a log kept in memory, so it is served by the
one engine, and the shard lifecycle and write fence that serve it today can
go. In-memory streams stay a feature, with every guarantee they document
today.

Decided on 2026-12-02, after the first draft of this document:

- **The control-plane lease stays, as the fence.** Raft alone cannot fence a
  shard the control plane places again (see "The fence"). The lease's check
  moves into the engine; the lease itself is kept.
- **In-memory latency gates 0.8.** The single-voter fast path of
  [#3482](https://github.com/GetFelix/felix/issues/3482) is in 0.8 for memory
  groups.

This document checks the decision against the code on `main` at ebbd6ae31
and says how to build it. Three findings shape it:

1. **There is no memory log openraft can run over.** The memory filesystem in
   `felix-storage` is the simulator's, and it is not fit to carry production
   data. The design adds a small purpose-built one.
2. **Raft alone cannot fence an in-memory shard.** A durable RF 1 shard has one
   copy and is never placed anywhere else while that copy lives. An in-memory
   shard is placed again when its owner is lost, draining, internal or out of
   region, and each placement creates a second, unrelated group. Nothing
   inside Raft stops the first group. The lease covers an owner that is cut
   off; an explicit release covers one that is alive (see "Moving a live
   owner's shard").
3. **Raft terms cannot carry the generation.** openraft starts every group at
   term 0. The generation stays the ordering key clients see, apart from the
   term.

## What the code does today

### Opening, leading and closing a shard

On a Raft broker every shard assignment passes through one feed. The Raft
engine takes the durable stream shards and every cache shard first. For a
stream, `durable_rf` reads the stream's registration and answers `Durable::No`
for one that is not durable (`shards/raft.rs:1058` `durable_rf`,
`shards/raft.rs:1077` `Durable`), and `take` skips it
(`shards/raft.rs:1726` `Durable`). The in-memory path then takes every stream
shard left (`shards/routing.rs:970` `in_memory`), and anything left after
that goes to the old shard lifecycle.

`MemoryShards` (`shards/memory.rs`, since deleted; its rules now live in
`shards/raft/memory.rs`) served a shard when the assignment names this broker
as leader, the shard is not draining, and the stream is registered here in
memory at the assignment's incarnation
(`shards/raft/memory.rs:324` `in_memory_at`). It opened the shard's write
fence at the assigned generation. The next generation on the same owner
carries on with what it holds (`shards/raft/memory.rs:469` `continues_to`);
any other change closes the shard, waits up to `QUIESCE_BOUND` for writes in
flight, and ends every reader with the generation it moved at and the next
owner if one is known (`shards/raft/memory.rs:385` `close`,
`shards/raft/memory.rs:484` `handoff`). A new owner starts empty.

### Writing

A publish to an in-memory shard is dispatched by the engine that serves it
(`shards/routing.rs` `dispatch_write_by`), checks its group's lease through
`fence::enter`, and is written by `publish_in_memory`
(`publish/worker.rs` `publish_in_memory`). It checks again at its claim, which
is where the lease is read from the clock (`publish/worker.rs`). It is answered once it is in
the stream's ring, before the fanout, and the lane is held until the fanout is
done.

There are no offsets on the wire. A delivered event carries none, a publish
answer names none, and a subscriber cannot resume or replay. The ring keeps
the newest records only so a subscriber can start at the tail.

### The lease and the generation

The lease is the time since this broker's last accepted heartbeat to the
control plane, on the broker's own clock, less a safety margin of a quarter
(`cluster/lease.rs:59` `LeaseState`,
`cluster/lease.rs:50` `SAFETY_MARGIN_FRACTION`). The control plane grants it
by keeping the broker live. The broker stops serving a margin before the
control plane can declare it down, which is what keeps a cut-off owner from
serving beside its replacement.

The lease covers only an owner that is cut off. `in_memory_step` keeps the owner
while `is_live` holds (`placement/in_memory.rs:38-41` `is_live`), and for this
step `is_live` is the shard's own: live, not internal, and in the stream's
region. An owner that is draining is not live for this purpose
(`placement/plan.rs` `is_draining`). Until #3526 a drain, an internal label or
a region change placed the shard on another broker in the same pass while the
old owner was alive and held a valid lease, and the two owners acted on their
own feeds with nothing ordering them, so both could admit writes while the old
owner's feed trailed. The in-memory path now releases the shard first (see
"Moving a live owner's shard"): `in_memory_step` writes the release, the old
owner's `EngineMemory` closes its group and lists it in the heartbeat's
`released_shards`, and `place_released` names the successor on that beat.

Every write path that reaches the fence is refused once the lease has lapsed
(`shards/routing.rs:210` `require_lease`). The lease is bound to the
ingress router at startup (`felix-broker-service/src/node.rs:285` `bind_lease`),
not to the fence, which only checks the generation. On a
lapse, `watch_leadership` ends the readers of every shard the lifecycle holds
and every shard the engine serves in memory
(`shards/lifecycle.rs:90` `watch_leadership`). Publishes are also shed at
admission when the lease looks lapsed
(`publish/route.rs:137` `looks_valid`), or wait when it is about to run
out (`handlers/publish.rs:248` `must_wait_for_write`). Reads are refused on a
lapse (`handlers/redirect.rs:195` `lease_valid`).

The control plane places an in-memory shard with its own step: one owner from
`choose`, kept while live, placed again in the same pass otherwise
(`placement/in_memory.rs:35` `in_memory_step`). Every placement write is a new
assignment at the next generation (`model/shard.rs:753` `next_generation`),
and generations stay monotonic across a metadata restore because the first
one is seeded from the restore incarnation and the change sequence
(`model/shard.rs:738` `first_generation`).

### Who else uses this path

| Code | Users on a Raft cluster today | After this design |
| --- | --- | --- |
| `ShardFence` gates and phases | Nothing. No gate was ever opened on a cluster member, so every guard was empty and `admit` always refused | Deleted |
| The lease gate (`check_lease`, `require_lease`, `lease_valid`) | In-memory shards, through the non-Raft branches of publish, forwarded publish (`forward/owner.rs:141` `on_raft`). The cache and counter branches read it too (`serving/cache_routing.rs` `lease_valid`) | Moved into the engine for memory groups (see "The fence"); the gate code is deleted, and each non-Raft branch is unreachable after PR 5 |
| `LeaseState` heartbeat clock | In-memory shards, and the Raft engine, which reads the control plane's log head and placement incarnation off the same heartbeat (`shards/raft.rs:2406` `head`, `shards/raft.rs:2424` `placement`) | Kept, reduced (see "The fence") |
| `ShardReaders::watch_leadership` | In-memory shards | Kept: it ends a memory group's readers on a lapse, which nothing in the engine does yet |
| `ShardLifecycle` open path, generation start included | Nothing in a cluster: the engine takes every stream and cache shard before it, in-memory ones included, as #3362's review suspected | Deleted, with the lifecycle's tests and its phase metrics |
| `placement/in_memory.rs` and the generation bump | In-memory shards only once #2262 lands | Kept as the placement rule; see "The control plane" |

The servable set and the move hold are gone: a write to a released shard is
refused as `moving` and the client retries.

### What in-memory streams guarantee now

These are documented, and every one is kept:

- Acknowledged on enqueue, at either consistency level. Lost when the owner
  dies or restarts. No offsets, no timestamps, no replay and no consumer
  groups.
- Served through any broker; a broker with no disk can own them (#3067).
- One owner placed by the control plane, placed again at once when the owner
  is lost. The new owner starts empty and a subscriber sees its subscription
  end and resumes at the new owner's tail.
- A cut-off owner refuses writes and ends its readers once its lease runs out.
- Idempotent producer sequences last as long as the owner.
- A replication factor above 1 is accepted and ignored: the shard has one
  copy (`placement/plan.rs:747-753` `replication_factor`, and the stream API
  skips the live-broker check for it, `api/streams.rs:194` `durable`).
- Waiting for the control plane: with it down, a lost owner is not replaced.

The status tables say an in-memory stream "runs no Raft group" (rows
"Streams" and "In-memory streams on a Raft cluster" in
`docs-site/src/content/docs/getting-started/what-felix-is-for.md`). That
sentence changes with this work, and nothing else in those rows does.

The cluster tests that pin this behaviour stay unchanged as the acceptance
tests for the move:

> `an_in_memory_stream_is_served_by_its_owner_through_any_broker`: any broker
> takes a publish and forwards it to the owner.

> `an_in_memory_shard_whose_owner_dies_restarts_empty_at_a_new_generation`:
> owner loss gives an empty new owner, and a subscriber sees the move.

> `an_in_memory_owner_cut_off_from_the_control_plane_refuses_after_its_lease`:
> the cut-off owner refuses and ends its readers with the reason.

## The memory log

### What exists

Nothing openraft can use. `RaftLog` is a log of records read as an
openraft log, over a `RaftStore`: a `DiskLog`, or the frame log that no group
opens on yet (`raft_log.rs:143` `RaftLog`,
`raft_log/store.rs:73` `RaftStore`). The
`AppendOnlyLog` trait has one implementation, the disk log
(`felix-storage/src/log.rs:27` `AppendOnlyLog`), and `RaftLog` holds the
concrete type, not the trait.

The memory filesystem the issue names, `fs/mem.rs`, is the simulator's. It
compiles only under the `sim` feature (`felix-storage/src/fs.rs:17-20` `sim`),
routes every file call in the process through a registry by path, and keeps
two copies of every file, the page cache and what the last flush made durable
(`fs/mem.rs:3-5` `current`). Running `RaftLog` over it would turn every flush
into a copy of the file and would put the simulator's routing on every
storage call a production broker makes. It stays a test tool.

### What openraft needs from it

openraft 0.10.2's `RaftLogStorage` asks for the log state, a reader, the
vote, append with a callback once entries are persisted, truncate after a log
id, and purge up to one (lines 50 to 148 of
`storage/v2/raft_log_storage.rs`). Its contract says the vote must be
persisted before `save_vote` returns. The state machine beside it builds and
installs snapshots.

`MemLog`, new in `felix-storage/src/raft_log/`, provides these over a
`VecDeque` of entries:

- **Append** pushes and calls the callback at once. In memory, written is
  persisted.
- **The vote** is a field. "Persisted" means it outlives every call in this
  process, which is all the contract can mean here: the vote only has to
  survive as long as the member that cast it, and a memory member dies with
  the process.
- **Purge** drops entries from the front. The log does it itself, keeping
  only its newest `keep` entries (one, as the broker opens a group), and only
  at or below the index the state machine reports applied
  (`raft_log/memory.rs` `trim`). Waiting for openraft's purge would mean
  building a snapshot every time the ring fills. openraft's own purge still
  works and is a no-op below what the log already dropped.
  openraft never learns of entries the log dropped on its own, so a read
  that reaches them is an error. A second member would be replicated from
  there, and failing loudly is safer than a short read.
- **Snapshot.** The state machine's snapshot holds the idempotent producer
  table and the last applied id. Nothing ever installs one, because a memory
  group never has a second member, and the log's own purge means none has to
  be built to bound memory.

`MemLog` runs openraft's storage suite as `RaftLog` does
(`raft_log/tests/suite.rs:50` `RaftLogStorage`,
`raft_log/tests/memory.rs` `a_memory_log_passes_the_whole_storage_suite`).
An empty one holds 192 bytes on a 64-bit build and no entry buffer
(`an_empty_memory_log_holds_no_entry_buffer` pins the figure), and a buffer
grown by a burst shrinks once its entries are applied and dropped.

### Writes that skip openraft

A memory group's own writes do not go through openraft's propose, replicate
and commit round. openraft forms the group: `initialize` writes the
membership at index 0 and the first leader's blank entry at index 1. Once
openraft has applied both, the group checks that the membership in force
names this member alone and holds its log for direct writes
(`MemLog::hold_for_direct`), which is refused while anything openraft wrote
is not yet committed and applied. From then on a write is appended on the
writer's task (`MemLog::append_direct`): one index per record, under the
leader id of the last entry, which is the one openraft's leader stamps on
everything it writes. The entries are marked committed and applied in the
same step, since one voter is a majority of itself. Only the entries the log
keeps are built, with the same calls openraft's leader uses (`Entry::new`
with the payload's `normal`); the rest would be dropped in that same step,
so they are counted as appended and dropped. With the broker's one kept
entry, a batch builds one entry.

Indexes stay serialized because there is only ever one writer:

- **Direct writes among themselves.** The next index is read and the entries
  are pushed under the log's one lock, so two writes cannot take one index
  and a batch's entries are consecutive.
- **Direct writes and openraft.** After the open, openraft proposes nothing
  for the group. It has no ticker, heartbeat or election, its snapshot policy
  is never, it has no peer, and every membership change is refused. Its view
  of the log stops at the open, so if anything did make it propose, it would
  write at an index a direct write already took. The held log refuses
  openraft's append and truncate, and ignores a committed mark that is not
  newer than its own, so such a write stops openraft and lands nothing. The
  group then admits no more writes, because it no longer leads.
- **What openraft reads.** The log keeps the last entry, the committed mark
  and the applied mark the direct writes left, and the state machine reports
  the log's applied mark. An openraft started over the log therefore reads
  exactly where the group is, and its next entry lands at the next index
  (`openraft_started_over_direct_writes_carries_on_at_the_next_index`, which
  also checks that a direct entry is stored in the same bytes as openraft's
  entry for the same record). Nothing in the broker restarts openraft over a
  live group; that test does it to show nothing diverged.

The lease and the close are read as before: at admission, and again once
the entries are in the log and before the write is answered, with the close
read last. A write that loses its lease or sees a close at that second read
is in the log and answered as outcome unknown
(`a_move_during_a_direct_write_is_not_acknowledged`).

### A vote lost on restart

The question is whether a group whose vote is forgotten can elect two
leaders or reuse an offset after a restart. Inside one group it cannot,
because a memory group has exactly one voter and can never get another:

- **One voter, fixed.** The group is initialized with this broker's member as
  its only voter. Every membership change is refused before it is proposed,
  and the runtime admits no peer message for a memory group, so no other
  member can ever vote in it. As built, `initialize` and `retarget` find no
  Raft member for a memory shard, a peer message for one is refused before
  any member sees it (`runtime/admission.rs`), and the group's log refuses a
  membership entry that names anyone else, which stops the group before the
  entry takes effect (`memory_group/alone.rs` `OneVoterLog`). The group
  sends nothing either, because its network reaches no peer. A restarted
  broker cannot rejoin it: the
  group's identity includes a member id drawn at random when it opens
  (`random_copy_id`), so the old group and the new one never share a voter.
- **A restart is a new group.** The process that held the vote is gone, and
  with it every write path into the old group. The broker opens a fresh group
  with an empty log, as the owner today opens an empty shard.

The real two-leader risk is between groups, not inside one: an old owner that
is cut off or being moved, and a new group on another broker. "The fence: an
owner that is cut off" and "Moving a live owner's shard" cover it.

### Offsets and restart

Raft indexes inside a memory group start at 0 in each new group, so the same
index names different records in two groups. That is invisible, because a
memory group never puts an index or an offset on the wire. Publish answers
and delivered events stay byte-identical to today's, without offsets. A
subscriber learns of a new group the way it learns of a new owner today: its
subscription ends with a handoff, and it resubscribes at the tail. "Requests
that carry offsets" says how the paths that would show one are kept shut.

### The ordering key is the generation, not the term

Clients order owners by generation. A Raft shard's dispatch reports its term
as the generation (`shards/raft.rs:2260` `generation`), and the client keeps a
cached owner unless a newer answer has a higher generation
(`felix-client/src/cluster/routing.rs:164-171` `replaces`). A new memory group
on another broker starts again at term 1, so its term would lose to a dead
owner's cached term until a publish to the dead owner failed.

Seeding the group's vote at the generation is not supported. openraft's
`initialize` refuses a node whose vote has a term other than the default
(`engine/engine_impl.rs:238-252` `initialize`, and `is_initialized` at lines
254 to 266 of openraft 0.10.2's `raft_state/mod.rs`), and it always writes the
first entry at term 0. Writing a vote and a membership entry into `MemLog`
and skipping `initialize` would rest on openraft reading a log it did not
write as a formed cluster, which its formation docs do not promise.

So a memory group is initialized the supported way, its first leader is at
term 1, and the term stays inside the engine. The group carries the
assignment's generation beside it: its dispatch answers
`Dispatch::Local { generation }` with the generation, not the term, a handoff
names the generation, and a forwarded write carrying a different nonzero
generation is refused, as the fence refused one before it was deleted. The generation is the same
monotonic per-shard number the control plane writes now.

The same owner at the next generation keeps its group and raises the
generation it reports and admits at, as `continues_to` keeps the shard
(`shards/raft/memory.rs:469` `continues_to`),
unless that generation is a release (see "Moving a live owner's shard"). Any
other generation change on the same broker closes the group and opens a new,
empty one, as `apply` does (`shards/raft/memory.rs:162` `closes`). A
restart that the control plane did not see reopens at the same generation, as
today.

As built in the runtime, `open_memory` takes the generation, `memory_generation`
and `memory_reads` report it, `continue_memory` raises it for the same owner,
and `write_memory` refuses a write routed at any other nonzero generation
(`a_memory_group_reports_the_generation_not_the_term`).

## The fence: an owner that is cut off

Raft's own lease does not help here. A sole voter holds it without any
answer, because "no other member can lead without first taking a membership
this one wrote" (`raft/lease.rs:32-36` `sole`, `raft/lease.rs:145` `sole`).
That premise is false for a shard the control plane places again: the new
group never took a membership from the old one.

So a memory group is a **replaceable** group: it may admit or answer a write
only while the broker's control-plane lease holds. The check moves from the
fence into the engine, at the two places every Raft write already passes:
admission into `propose` (next to the term check) and the answer
(`raft/group.rs:2836` `admit`).

Reads follow the lease too. Today a new read on a lapsed lease is refused
(`handlers/redirect.rs:195` `lease_valid`). A lapsed memory group would still
answer `Leads` and so `Local` (`shards/raft.rs:2260` `Leads`) and report that
it serves reads while it hears its own leader
(`shards/raft.rs:2291-2292` `serves_reads`), so a new subscribe would be
accepted and then hang. For a memory group both answers read the lease: on a
lapse dispatch answers unavailable with the lease reason, `serves_reads` is
false, and a new subscribe gets the same `LeaseLapsed` refusal it gets today.
Existing subscribers are ended the way the engine ends a leaderless member's
(`shards/raft.rs:1693` `end_deposed_subscriptions`), naming no owner. As
built, the group serves again as soon as the lease holds. Checking that the
assignment still names this broker at its generation, and closing the group
if it does not, is the broker's job and is not built yet.

This keeps today's argument for a silent owner intact. The broker stops a
margin before the control plane can declare it down, and the control plane
places the shard again only after that. What changes is where the check
lives: one predicate inside the engine, instead of a gate every write path has
to remember to enter.

As built, the runtime reads the lease through a `BrokerLease` handed to
`open_memory`, which `LeaseState` implements over its clock check. The group
reads it before a write is appended and again before `write_memory` returns.
Refused at admission, nothing is appended. Refused at that second read, the
write is in the group's log, `write_memory` reports the outcome unknown, and
the client is told so
(`a_memory_group_stops_admitting_when_the_broker_lease_lapses`).

Until step 5 the group's answer is not the client's. The broker's write
paths call `write_memory` first and then append to the stream's ring, fan
out and acknowledge, so the group's second read comes before the client is
answered. The read that guards the acknowledgement is the fence's
`answer_lease`, which every in-memory answer path makes right before it
answers (#3568): `fence::answer` for QUIC and direct publishes, and the
forwarded and MQTT paths call it themselves. So an in-memory write is
acknowledged only if the lease held when the group admitted it, when the
group took it, and right before the answer. A write can still reach the ring
and be fanned out after a lapse, and its publisher is then told the outcome
is unknown.
`memory_reads` refuses a new reader with `LeaseLapsed`
(`a_lapsed_memory_group_refuses_a_new_subscribe`).

`LeaseState` stays for its clock and for the head and placement the Raft
engine already reads off each heartbeat. Its admission flag, headroom wait,
and fence binding go.

## Moving a live owner's shard

The lease says nothing about an owner that is draining, internal or out of
region: it is alive and its lease is valid. Today the control plane places
such a shard elsewhere in one write, and the old and new owners act on it
independently (see "The lease and the generation"). The Raft engine would
make that worse, not better: `RaftShards::take` keeps leading a group whose
placement names another broker and only counts it
(`shards/raft.rs:2241-2245` `LED_OFF_PLACEMENT`), so the old group would admit
beside the new one until something closed it. A memory group is therefore
moved in two control-plane writes, with a report from the old owner between
them.

1. **Release.** When `in_memory_step` would place the shard on another broker
   while the old owner is still serving (live or draining,
   `placement/plan.rs:200` `is_serving`), it writes a release instead: the
   same leader, the next generation, and `successor` naming the chosen
   broker. No broker opens a group from a release. Today a `successor` on an
   in-memory assignment is a hybrid leftover that `hybrid_leftovers` clears
   (`placement/in_memory.rs:245` `hybrid_leftovers`); that rule changes with
   it.
2. **Close.** The old owner's engine, on reading the release, stops
   admitting at once. It waits for writes already admitted, up to
   `QUIESCE_BOUND` (`shards/lifecycle.rs:45` `QUIESCE_BOUND`), refuses any
   still unanswered at their answer check, ends its readers with a handoff
   naming the successor, and drops the group.
3. **Report.** Every heartbeat carries the routing-feed checkpoint the broker
   has applied and the memory shards it may still admit for. A shard is
   listed from the moment the feed reads an assignment naming this broker
   until its group has closed, so a group that is still opening is listed.
4. **Place.** The control plane writes the successor as leader at the next
   generation only after one of two things: an accepted heartbeat from the
   old owner whose checkpoint is at or past the release and which does not
   list the shard, or the old owner being declared down. The new owner opens
   only from this write.

What fences the order is the report for an owner that can still talk to the
control plane, and the lease for one that cannot. Neither depends on how long
the close takes. A slow close holds back step 4 and leaves the shard
unavailable for that time; it never lets the new group open early. A
partitioned old owner sends no report, so step 4 waits until it is declared
down, by which time its lease has lapsed by the margin and it has stopped
admitting. An owner that goes down mid-release is the same case. The
generation check at admission is not part of this argument. It only stops a
forwarded write that a broker with stale routes sends to the wrong group.

The property is `AtMostOneAdmitting`: at no instant do two groups of one
shard both admit or answer a write. "TLA" models it with drain, slow close,
partition, suspend and clock drift.

The cost is one heartbeat interval added to a planned move of an in-memory
shard. A lost owner is replaced as fast as today.

The report is a new heartbeat field. A broker without it would leave a
drained shard waiting for a down that never comes, so the field is required
from 0.8, under #3362's baseline, with no fallback to the one-write move.

As built on today's in-memory path (#3526), before the engine takes these
shards:

- The release is the existing `Draining` state with the successor named, and
  the successor is also the assignment's only replica, because the store
  requires a successor to be one. Brokers already refuse to serve a
  `Draining` assignment and hold writes for its route as for a move, so a
  broker that predates the change closes on a release too; it only never
  reports it.
- The report lists each released shard closed here with the release's
  generation (`released_shards`), not a feed checkpoint and the shards still
  admitting. It says the same thing for the one shard it names: the broker
  has applied that release and holds nothing open for it. The control plane
  needs no per-node state for it, and the write that names the successor is
  conditional on the release's generation and the placement token.
- The close stops the group answering at once and waits up to
  `QUIESCE_BOUND` for writes still fanning out. Every in-memory answer path
  (`publish_in_memory`, `publish_idempotent`, forwarded publishes, MQTT and
  the direct path) asks the group right before answering
  (`MemoryWrite::answer`), so a write still unanswered when the close began
  is refused. The release is listed only after the close.
- A release whose successor is no longer live is released again to another
  broker, or handed back to its owner if the owner is live and no other can
  take it. Nobody else opened it, so either is safe.

## Serving on the engine

The broker side of step 5 first shipped behind a fleet feature,
`raft_memory_shards`, with `shards::memory` serving the shards until a fleet
finalized it. That switch is gone. In a cluster the routing feed hands every
in-memory shard to the engine (`EngineShards::serve_memory`) on every pass,
whatever the fleet has finalized, and there is no other path to serve one
on. A broker still reports the feature, so a fleet that finalized it admits
the broker.

No fleet needs the old path. There is no upgrade from 0.7 to 0.8: a 0.8
cluster is always new, and a new cluster finalizes every feature at its first
registration, so a 0.7 broker, which reports none of the Raft features, is
refused at registration. A cluster started on a 0.8 preview without the
feature changes path only when a broker restarts onto this build, and a
restart already starts its in-memory shards empty and ends their
subscriptions. No broker switches a shard from one path to the other while
it runs, so the generation bump the switch needed (`place_released` naming
the same broker again) and the off flip of
[#3648](https://github.com/GetFelix/felix/issues/3648) are gone with it.

The engine's `EngineMemory` follows the rules `shards::memory` followed for
ownership:
it serves the assigned leader at the assigned generation, keeps the group at
the next generation on the same owner, closes it on any other change, and
lists a release only once the group has closed. The differences are where the
checks live:

- **Dispatch** is the engine's. It answers local at the group's generation
  while the group serves, and while the lease has lapsed, so a write is
  refused with the lease's reason.
- **The fence is not entered.** `fence::enter` returns no guard for a shard
  the engine serves, and refuses one with the reason the fence would give, so
  clients see the same answers.
- **The group orders delivery.** A write takes the group's write order
  before its append (`write_memory_in_order`) and holds it until its fanout
  is done, so subscribers see the group's log order. The answer check is the
  group's, made right before the publisher is answered: the lease holds and
  no close has begun. Under `Quorum` as under `Leader`, the answer comes once
  the write is in the log.
- **A close** stops the group admitting at once, waits for writes still
  fanning out, up to `QUIESCE_BOUND`, and then ends the readers.
- **Reads** ask the group (`memory_reads`). A lapsed lease refuses a new
  reader with `LeaseLapsed`, and `watch_leadership` ends the engine's
  readers on a lapse as it ends the fence's.

The offset-bearing requests below reach the paths they reached before,
because `on_raft` stays false for a memory group. Each is refused or
answered empty as before, and nothing is appended to the group
(`a_memory_group_refuses_every_offset_bearing_request`).

## Requests that carry offsets

Once the engine runs memory shards, every entry point that asks
`on_raft(key)` or `raft_groups(key)` would send them down a path that assigns
or returns offsets. Today's documented behaviour is kept for each one:

| Request | Today on an in-memory stream | Raft path it would reach | Decision |
| --- | --- | --- | --- |
| Consumer-group poll, ack and the rest | An empty poll: nothing to hand out | `serving/group_ops/raft.rs:61` `raft_groups` | Keep the empty answer. The memory group keeps the shard's group table (`raft/memory_group/groups.rs`), and a poll of a shard with no log waits out its wait and answers empty without touching it (`serving/group_ops/raft.rs` `wait_out`). Every offset a group sees is 0 |
| Kafka produce | Not a topic (`features/kafka.md`) | `serving/kafka.rs:304-308` `produce_on_raft` | Refuse as an unknown topic, checked before the Raft branch |
| Conditional publish (`expected` offset) | Refused (`broker/publish.rs:239` `ExpectedOffsetNeedsDurableStream`, documented in `features/pubsub.md`) | The Raft claim, which supports it | Refuse with the same error before proposing |
| Atomic commit | Refused (`CommitNeedsDurableStream`) | `serving/commit_ops.rs` `commit_on_raft` | Refuse with the same error before dispatching |
| Trim | Not available without a log | `serving/commit_ops.rs` `trim_at_on_raft` | Refuse with `TrimNeedsDurableStream` before dispatching |
| Replay, bounded subscribe, `offset_for_time` | Refused: needs a durable stream (`docs/protocol.md`) | Raft log reads | Refuse |

The engine gets one question for these, whether the shard has a durable log,
asked before `on_raft`; `on_raft` keeps meaning "this engine runs it". A
failing-first test, `a_memory_group_refuses_every_offset_bearing_request`,
drives each row. A conditional publish, commit, trim or state read to an
in-memory stream is refused before its write dispatch (`serving/commit_ops.rs`
`refuse_in_memory`), which on a standalone broker would open the stream's
memory group
(`an_offset_bearing_request_to_an_in_memory_stream_never_reaches_its_group`).
The refusal is final only on the broker that serves the shard. Any other
cluster member answers from routing, because its registration of the stream
may be stale: `not_leader` naming the owner, or `shard_unavailable` while the
owner is unknown or unreachable
(`an_in_memory_stream_led_elsewhere_answers_not_leader`). One to a durable
stream goes to the shard's Raft group, and a broker with no group for it
answers from routing: `not_leader` naming the leader, or not ready
(`a_durable_shard_without_a_raft_group_here_takes_no_write`).

## The control plane

The control plane already has the rule an in-memory shard needs: one owner,
kept while live, placed again at once on loss
(`placement/in_memory.rs:35` `in_memory_step`). It stays, because a durable
RF 1 shard must never be placed again while its only copy may live, and a
memory shard must be. It gains the release step above. What changes on the
broker is that the Raft engine takes the shard instead of `MemoryShards`.

The control plane keeps writing the generation on every owner change for
memory shards. It is the ordering key clients see, and it is one number in
the assignment, not an ownership mechanism on the broker. #2262 removes it
for durable shards and leaves it here, as `docs/hybrid-retirement.md`
already plans.

A memory group reports no copy id and gets no target. There is nothing for
the control plane to form: the group is complete the moment it opens.

## Brokers without a disk

A broker with no `FELIX_DURABLE_STORAGE_DIR` runs no group today (#3067). It
must now run memory groups and nothing else. The runtime's data root gate,
copy id reports and mark logs (`raft/root.rs:9` `open_root`,
`shards/raft/copy_id.rs:1-5` `copy`) belong to members with a disk, so a
memory group must open without any of them. The runtime gets a memory-only
mode in which opening a disk member is an error. Placement already keeps
every durable shard off such a broker.

As built: a cluster member without a disk runs the ordinary runtime, which
opens a memory group without a root, and the control plane gives it nothing
else. A standalone broker without a disk starts the memory-only runtime
(`start_memory_only_shards` in `node/cluster.rs`): the standalone feed
(`shards/raft/standalone.rs`) serves each in-memory stream shard as a memory
group and drops any durable shard with an error, since no root ever opens.
A standalone broker with a disk serves its in-memory shards the same way
beside its durable groups. Its groups read a lease that always holds
(`AlwaysHeld`): nothing places a standalone broker's shards anywhere else,
so there is no second owner to fence. A durable shard's assignment is at
generation 1, and a memory group's at its stream's incarnation plus one
(`alone_memory_generation`), so a write routed to a deleted incarnation's
group is refused by the next one's.

The feed opens a new stream's group within a pass, 50 ms after the catalog
changes. A write that arrives first opens it itself, from the write dispatch
every front-end shares (`standalone_dispatch_write`), under the same lock as
the feed, so the first write to a new stream is served rather than refused
(`the_first_write_to_an_in_memory_stream_opens_its_group`). The feed reads
the catalog under that lock too, so a pass never closes a group a write
opened for a stream newer than the pass's read.

Deleting a stream, or registering a later incarnation over it, closes its
memory groups at once (`close_through` in `shards/raft/memory.rs`), before
the next incarnation can register. A standalone broker has no control plane
to move the shard, so nothing else would close the old group before the
feed's next pass, and a write to the new incarnation meanwhile would pass
through the old group and be dropped when the pass closed it
(`a_recreated_stream_keeps_what_it_acknowledged_before_the_next_pass`). The
delete has already ended the old incarnation's subscribers; the new one
starts empty at offset 0. Every broker build has memory groups: the service
always builds the Raft engine.

## Cost

### Latency

The Raft-only steps a single-voter publish takes were measured by hop trace
on the RF 1 durable cell (#3482, run 46285905136): 8 µs from the publish
handler to the shard's propose task, 7 µs in openraft up to the append, 3 µs
preparing the entry, and 8 µs from written to the publisher's task, about
26 µs. That is a floor for memory groups, not an estimate. It is what Raft
costs over v0.7.3's durable path, which already paid a hop to an append
thread and back. Today's in-memory path has no such hop: it appends to the
ring on the publisher's task. So a memory group through openraft costs at
least 26 µs per publish more than today, plus the hop the durable path
already had.

The single-voter fast path of #3482, in 0.8 for memory groups, removes the
propose task and openraft's core from the write: the publisher's task appends
the entry itself, in the bytes openraft would write, and answers (see
"Writes that skip openraft"). #3482's hard part is the fence when a second
voter is added. A memory group can never get one, so for memory groups that
part disappears, and only the byte-for-byte equivalence with openraft's
append is left to review. Whether that is enough is for the paired cells
below to say, not for arithmetic.

Fanout becomes ordered by the log, which removes the race `semantics.md`
documents for concurrent publishers. The paired cells measure what that
costs.

### Memory and tasks

An idle Raft member measures about 87 KB in Linux CI on the pinned openraft.
The test sets a 96 KB budget (`raft_memory.rs:149-155` `MEMBER_BUDGET`), which
is a drift alarm: it is asserted only on Linux, and the release gate's row 10
(250 MB over v0.7.3 at 1,500 members a broker) is the real bound:

> `an_idle_member_stays_within_the_designs_memory`: 40 groups on three
> brokers, each member under the drift alarm.

At that cost a 48-shard in-memory stream is about 5.4 MB of members across
the cluster, and a broker owning 1,000 memory shards (a few hundred
per-room presence streams of a few shards each, as the canvas example uses,
`canvas.presence.<room>`) holds about 115 MB of idle members and counts 1,000
members toward the 5,000 gate. Today the same shards cost their ring and a
few map entries.

Each member also runs its own tasks: the leadership task
(`raft/group.rs:986` `lead`), the target driver
(`raft/group.rs:1077` `driver`), the propose queue
(`raft/group.rs:2913` `spawn`), and openraft's core and state machine worker.
That is five tasks a group, 5,000 at 1,000 memory shards.

A memory group needs less of this, and PR 3 builds it lighter. It has no
peers and no target, so it runs no driver. With the fast path its writes skip
the propose queue, so it runs none. Snapshots are never built on a timer,
only for purge, so it has no snapshot work in the background. openraft's
channel sizes are configurable per group, and a memory group needs room for
one writer's traffic, not a leader's.

As built, a memory group runs no driver, no leadership task, no propose
queue and no ticker, and openraft's tick, heartbeat, elections and snapshot
policy are all off. It still costs about 72 KB idle (200 groups measured,
group and empty log together), which misses the recommended 32 KiB. Nearly
all of it is openraft's floor: each node spawns six tasks (its core, the
state machine worker, a step-down watcher and three deadline notifiers) and
allocates the first block of four channels, and no config setting turns
these off. Smaller channel sizes do not help, because a channel's first
block has a fixed size. The cost is accepted: single-voter openraft groups
ship in 0.8 at about 72 KB each, and
`an_idle_memory_group_stays_within_its_budget` holds them under 80 KiB.

### The perf gate

The gate has nine durable ingest cells (`.github/workflows/gate-perf.yml`, the
cell table) and three in-memory cells on three brokers, which run when they
are named. `felix-cluster up --in-memory` creates the stream in memory, and
`scripts/ci/gate-baseline-in-memory.sh` gives the baseline's harness the same
flag, so both sides measure the same stream:

| Cell | Payload | Batch | Rule |
| --- | --- | --- | --- |
| `mem-1k-b1` | 1 KiB | 1 | p50 and p99 by the paired rule |
| `mem-1k` | 1 KiB | 64 | throughput by the paired rule |
| `mem-64k` | 64 KiB | 64 | throughput by the paired rule |

These cells gate 0.8 (decided 2026-12-02). The A/B is paired, both sides on
one runner, alternating, against v0.7.3, with the existing pass lines:
throughput's lower bound above 0.97, p99's upper bound under 1.10. A second
paired run with `baseline_ref` at the commit before PR 5 and
`baseline_engine=raft` isolates this change from the rest of 0.8. A run
counts only if its log shows the stream was created with `durable: false` and
the brokers ran memory groups. `gate-perf-cell.sh` checks both on every mem
trial: the harness prints the stream it created, and a broker logs
`memory_group=true` when it serves an in-memory shard as a group, so a Raft
side with no such line, or a baseline with one, fails the trial. No ratio
from two different runs is quoted anywhere in this work.

Two more named cells, `cache-put-1k` and `cache-get-1k`, measure the caches of
a standalone broker without storage: a control plane, one broker with no node
id and no storage directory, and `felix-loadgen --scenario cache` with 1 KiB
values (`scripts/ci/standalone-cache-trial.sh`). A trial counts only if the
broker logged that its caches have no storage behind them and, where it runs
them as memory groups, logged `memory_group=true` for the measured cache.
`perf-pr.yml` runs the same trial on every pull request, merge-base against
head.

The named cell `mem-standalone-1k` ingests 1 KiB records, batch 64, into an
in-memory stream on that same kind of broker
(`scripts/ci/standalone-stream-trial.sh`). Both sides publish the same way,
through the loadgen's cluster client or, with the gate's `cluster=off`, plain
connections, one per publisher. A v0.7.x loadgen and a 0.8 one default to
different modes, so the trial names the mode and fails unless the loadgen
reports it. A Raft side counts only if its log shows the stream opened as a
memory group, and the baseline only if it shows none.

## RF above 1

An in-memory stream created with a replication factor above 1 gets one copy
today and keeps getting one. Its memory group has one voter. Replicated
in-memory streams stay out of scope; #3158 already removed the empty disk log
their followers used to get. The stream API keeps accepting the factor, and
the docs keep saying it is ignored.

## Interaction with #3359 and #3360

**#3359** makes a Raft entry a record batch whose offset differs from its
index. A memory group never shows an offset, so it does not care which number
is which, and `MemLog` keeps whole openraft entries in memory, so it has no
frame format and is untouched by format v9. The shared code is the entry type,
apply and fanout (`raft/deliver.rs`, `raft/machine.rs`) and the fast path's
"bytes openraft would write". PR 3 and PR 4 below land after #3359's step 7,
when entries hold more than one record, so this work is written once against
batch entries and not rebased through the step order. The models can go
first.

**#3360** makes a group claim leader-held. In-memory streams serve no consumer
groups (`demos/queue-semantics.md`), and a memory group keeps answering a poll
with nothing ("Requests that carry offsets"), so the two share no state. The
one shared file is `serving/group_ops.rs`: this work replaces its non-Raft
branch with the empty answer for memory groups, and #3360 changes only the
Raft branch.

**#3362** asked for a reviewed removal of the lifecycle's open path. Once
memory shards move, nothing reaches the lifecycle at all, so PR 6 removes it
whole, and the fleet bits it alone read (`generation_start` among them) lose
their last reader. Retiring the bits themselves stays with #3362's baseline.

## Safety

**Can an acknowledged record be lost while its broker is up?** Not by this
change. Under `Leader` and `Quorum` alike the answer comes once the entry is
in the memory log, which at one voter is committed, and only while the group
may admit (the lease holds and no release has been read). Once step 5 fans
out from the group's apply, it is applied and fanned out in log order. Until
then the broker appends to the ring after the group answers, so ring order
and group order can differ between lanes. Three things lose an acknowledged record, all as
today: the owner dies or restarts; the subscriber's queue overflows (which ends
the subscription with `subscription_dropped` for a client that offered it, see
`docs/state-sync-design.md`); or the owner's lease lapses, or a release arrives,
after the answer and before the fanout reached a subscriber, which ends that
subscription with the reason. An in-memory stream's answer comes before the
write unless `FELIX_ACK_ON_COMMIT` is on, and can be for a write that is then refused.

**Can records be reordered?** Within one group, not once step 5 fans out
from the group's apply: every subscriber then sees log order. Until then
subscribers see ring order, as today. This is stronger than today, where two racing publishers can fan out
in different orders to different subscribers. Across a move there is no
order, as today: the new group starts empty.

**Can offsets be reused undetectably?** No offset is shown, and every request
that would show one is refused or answered empty, so none can be reused
visibly. Indexes repeat across groups. Generations do not: each new group
reports a higher one. A resuming subscriber cannot detect a lost record, which
is the documented contract for in-memory streams, and it always learns of a
new group because its subscription ends.

**Two groups admitting at once?** Not for a moved shard, as on today's
in-memory path since #3526. A live owner stops admitting before it reports, and the new owner
opens only after the report. A silent owner stops on its lease before the
control plane can declare it down. Both arguments are what the model checks.

## TLA

No model checks in-memory shards today. `FelixShard`, whose
`AtMostOneServing` covered the lease, has had its configurations deleted
(`docs/hybrid-retirement.md`, the specs table). `FelixRaftLease` checks the
sole voter's local acknowledgement, which assumes no other group.

PR 1 adds `FelixRaftReplace`, small and self-contained: one shard, one
single-voter group per placement, the broker lease with drift and suspend
(taken from `FelixRaftLease`), heartbeats that can be lost, a close that can
take any number of steps, and a control plane that releases a live owner and
places the successor on its report, or places again once a silent owner is
declared down. Invariants:

- `AtMostOneAdmitting`: at no state do two groups of the shard both admit or
  answer a write.
- `GenerationsRise`: every group opens at a generation above every earlier
  group's.

Two configurations must fail, to pin why each fence exists: one where the
control plane places the successor without waiting for the report (finds the
drain overlap today's code has), and one where a group ignores the lease
(finds the partition overlap). Nothing is deleted from `docs/formal`; the
`FelixShard` module goes with #2264 as planned.

## What goes

Counted at ebbd6ae31, tests included:

| Code | Lines | Goes in |
| --- | --- | --- |
| `shards/memory.rs` and its tests | 784 | Done (#3361) |
| `shards/lifecycle/` lifecycle, open path, stores and their tests | About 5,900 lines | Done |
| `shards/lifecycle/` fence gates and shard guard | 397 lines, 215 left | Done (#3361) |
| `shards/routing/` servable set | part of 3,540 in 5 files | Done (#3361) |
| `shards/routing/` `dispatch_in` and the memory feed arm | part of 3,540 in 5 files | PR 6; the move hold and `settle` are gone (#3361) |
| `cluster/lease.rs`: admission flag, headroom, fence binding, refusal metrics | part of 982 in 5 files | PR 5 |
| Non-Raft branches of `publish/worker.rs` and `serving/commit_ops.rs` | | Done (#3361) |
| Non-Raft branches of `serving/group_ops.rs`, `serving/kafka.rs`, `serving/mqtt/writes.rs`, `serving/forward/owner.rs` | to count in PR 6 | PR 6 |
| Non-Raft branches of `serving/cache_routing.rs`, `node/cache_expiry.rs` | | Done (#3361): a cache without logs runs as a memory group |
| `handlers/publish.rs` lease headroom and its tests | under 200 | PR 5 |

The control plane loses nothing: `in_memory_step` and the generation stay.
`#3369`'s table gets the broker-service `shards/` and `cluster/` stat for PR 5
and PR 6.

Docs that change: `docs/hybrid-retirement.md` ("In-memory shards"),
`docs/control-plane.md` ("In-memory shards"), the "Streams" and "In-memory
streams on a Raft cluster" rows and the ordering note in
`what-felix-is-for.md`, the fanout ordering bullet in `semantics.md`, and
`durable-storage.md`'s in-memory paragraph.

## Pull request sequence

Each step is green on its own and each can be reverted alone.

1. **Model.** `FelixRaftReplace` with its passing and its two expected-violation
   configurations, run in Actions.
2. **`MemLog`.** The storage, the openraft suite over it, and
   `a_memory_log_keeps_only_the_newest_entries_past_applied`. No users.
3. **Memory groups, built light.** The runtime opens a replaceable single-voter
   group over `MemLog` with `initialize`, refuses membership changes and peer
   messages for it, carries the generation beside the term, reads the broker
   lease for writes and reads, and runs no driver and no background snapshot.
   Failing first: `a_memory_group_refuses_a_second_voter`,
   `a_memory_group_stops_admitting_when_the_broker_lease_lapses`,
   `a_lapsed_memory_group_refuses_a_new_subscribe`,
   `a_memory_group_reports_the_generation_not_the_term`,
   `an_idle_memory_group_stays_within_its_budget`. Not yet used by the broker.
4. **The single-voter path for memory groups** (#3482), with its review, less
   its voter fence. Failing first, each with its fix reverted:
   `concurrent_direct_writes_never_share_an_index`,
   `openraft_started_over_direct_writes_carries_on_at_the_next_index` (which
   also compares a direct entry with openraft's byte for byte),
   `openraft_cannot_append_to_a_log_held_for_direct_writes`,
   `a_move_during_a_direct_write_is_not_acknowledged` and
   `a_reopened_memory_group_still_refuses_a_second_voter`. The gate cells
   land here too, with the harness flag, and run against v0.7.3.
5. **The switch.** Broker and control plane together, because the release needs
   both. `RaftShards::take` takes `Durable::No` shards and opens memory groups;
   a release closes one and the heartbeat reports it; the control plane writes
   the release and waits for the report; every offset-bearing request is refused
   or answered empty; a broker without a disk runs the memory-only runtime.
   `MemoryShards`, the lease gate, `watch_leadership` and the headroom wait go.
   Failing first: `an_in_memory_shard_runs_as_a_raft_member` (today
   `engine_holds` is false for it),
   `a_memory_group_refuses_every_offset_bearing_request`,
   `a_released_memory_group_stops_admitting_before_it_reports`, and in the
   control plane `a_live_owners_memory_shard_moves_only_after_its_report`. A new
   cluster test, `a_drained_in_memory_owner_never_serves_beside_its_successor`,
   publishes through both brokers across a drain. The three cluster tests above
   pass unchanged. Paired A/B before merge.
6. **Deletion.** The lifecycle, the fence, the servable set and the non-Raft
   serving branches, which are unreachable after PR 5; each is first driven by a
   test on a Raft broker that shows it is not taken. Docs updated in the same
   PR.

**Rollback.** In-memory state does not survive a restart under either path,
so going back costs nothing beyond what a restart costs already. Until PR 6,
reverting PR 5 restores the old path whole, broker and control plane
together. PR 5 needs every broker and the control plane at the same build,
which a 0.8 preview cluster is: the release's report is a required heartbeat
field. After PR 6 rollback is a revert of PR 6 and PR 5 together.

## Alternatives

**Keep `shards::memory` and the lease gate.** No consensus is needed for one
unreplicated owner, as #3064 pointed out, and it costs nothing. It loses
because it keeps a second ownership path in the broker, the router and the
fence, which is the thing the core is measured by losing.

**Run `RaftLog` over the simulator's memory filesystem.** No new storage
code. It loses on cost and risk: a flush copies the file, and the simulator's
routing would sit on every production storage call.

**Run `RaftLog` on a tmpfs directory.** Reuses everything, but needs a
directory on brokers that have no disk by design, and pays segment and index
work for data nobody reads back.

**A memory member without openraft.** The engine runs the shard behind the
same interface with no openraft instance. Cheapest at run time, but it is two
member implementations behind one engine, the duplication this work removes.
The no-openraft fallback is deferred; see [#3561](https://github.com/GetFelix/felix/issues/3561).

**No re-placement on loss.** Make an in-memory shard wait for its owner like
a durable RF 1 shard, so Raft alone fences it. It drops a documented
guarantee, that a lost owner is replaced at once.

## Decisions

Settled on 2026-12-02: the control-plane lease stays as the fence; in-memory
latency gates 0.8; #3482's single-voter path is in 0.8 (milestone v0.8.0) for
memory groups. The fast path for durable RF 1 shards is #3482's own question.

Settled with the memory-only runtime: a standalone broker's in-memory
stream moves too, before the deletion rather than after it, so the deletion
has one in-memory publish path to keep. Its lease always holds, and its
generation changes only with the stream's incarnation.

Settled after PR 3 measured it: an idle memory group costs about 72 KB, mostly
openraft's tasks and channels, and that cost is accepted. The 32 KiB
recommendation is dropped, the test bound is 80 KiB, and the no-openraft
fallback is deferred; see [#3561](https://github.com/GetFelix/felix/issues/3561).

Still open:

1. **Expose offsets on in-memory streams later?** A memory group has indexes
   now, and with a group identity on the wire a subscriber could detect drops.
   Recommendation: not in this work; the wire stays byte-identical, and it is
   a separate feature with its own negotiated bit. Drops are now visible
   without offsets: an in-memory subscription ends at its first drop with
   `subscription_dropped` (`docs/state-sync-design.md`), which leaves only
   resuming within the ring for this question.

No diagram is included; the steps above are linear.
