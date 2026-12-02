# In-memory stream shards as RF 1 Raft groups: design

Status: proposed, not built. Tracks
[#3361](https://github.com/GetFelix/felix/issues/3361), one of the four core
0.8 items with [#3359](https://github.com/GetFelix/felix/issues/3359),
[#3360](https://github.com/GetFelix/felix/issues/3360) and
[#3362](https://github.com/GetFelix/felix/issues/3362). The decisions this
design needs from the maintainer are listed at the end.

Decided in the 2026-11-27 architecture review: an in-memory stream shard runs
as an RF 1 Raft group over a log kept in memory, so its leadership and its
fencing come from the one engine, and the lease and generation path that
serves it today can go. In-memory streams stay a feature, with every
guarantee they document today.

This document checks that decision against the code on `main` at ebbd6ae31
and says how to build it. Two findings change its shape:

1. **There is no memory log openraft can run over.** The memory filesystem in
   `felix-storage` is the simulator's, and it is not fit to carry production
   data. The design adds a small purpose-built one.
2. **Raft alone cannot fence an in-memory shard.** A durable RF 1 shard has one
   copy and is never placed anywhere else while that copy lives. An in-memory
   shard is placed again the moment its owner is lost, which creates a second,
   unrelated group. Nothing inside Raft stops the first group's leader if it
   is only cut off. A bound in time from the control plane is still needed.
   The design moves that bound into the engine instead of deleting it, and
   deletes everything around it.

## What the code does today

### Opening, leading and closing a shard

On a Raft broker every shard assignment passes through one feed. The Raft
engine takes the durable stream shards and every cache shard first. For a
stream, `durable_rf` reads the stream's registration and answers `Durable::No`
for one that is not durable (`shards/raft.rs:1012` `durable_rf`,
`shards/raft.rs:1025` `Durable`), and `take` skips it
(`shards/raft.rs:1660` `Durable`). The in-memory path then takes every stream
shard left (`shards/routing.rs:1091` `in_memory`), and anything left after
that goes to the old shard lifecycle.

`MemoryShards` (`shards/memory.rs:32` `MemoryShards`) serves a shard when the
assignment names this broker as leader, the shard is not draining, and the
stream is registered here in memory at the assignment's incarnation
(`shards/memory.rs:101-103` `in_memory_at`). It opens the shard's write fence
at the assigned generation (`shards/memory.rs:186` `open`). The next
generation on the same owner carries on with what it holds
(`shards/memory.rs:258` `continues_to`); any other change closes the shard,
waits up to `QUIESCE_BOUND` for writes in flight, and ends every reader with
the generation it moved at and the next owner if one is known
(`shards/memory.rs:213` `finish_close`, `shards/memory.rs:265` `handoff`). A
new owner starts empty.

### Writing

A publish to an in-memory shard is dispatched by the routes and the servable
set (`shards/routing.rs:499` `dispatch_write_by`), takes its place in the
fence (`shards/lifecycle/fence.rs:155` `admit`), and is written by
`publish_in_memory` (`publish/worker.rs:852` `publish_in_memory`). It enters
the fence again at its claim, which is where the lease is read from the clock
(`publish/worker.rs:872` `enter_or_keep`). It is answered once it is in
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
by keeping the broker live, and it places an in-memory shard elsewhere only
once the owner is no longer live (`placement/in_memory.rs:38-41` `is_live`).
The broker stops serving a margin before the control plane can decide that,
which is what keeps two owners from serving one shard.

Every write path that reaches the fence is refused once the lease has lapsed
(`shards/lifecycle/fence.rs:165` `check_lease`). The lease is bound to the
fence at startup (`felix-broker-service/src/node.rs:271` `bind_lease`). On a
lapse, `watch_leadership` ends the readers of every shard the lifecycle holds
and every shard `MemoryShards` serves
(`shards/lifecycle.rs:981` `watch_leadership`). Publishes are also shed at
admission when the lease looks lapsed
(`publish/route.rs:142-144` `looks_valid`), or wait when it is about to run
out (`handlers/publish.rs:250` `must_wait_for_write`). Reads are refused on a
lapse (`handlers/redirect.rs:170` `lease_valid`).

The control plane places an in-memory shard with its own step: one owner from
`choose`, kept while live, placed again in the same pass otherwise
(`placement/in_memory.rs:25` `in_memory_step`). Every placement write is a new
assignment at the next generation (`model/shard.rs:823` `next_generation`),
and generations stay monotonic across a metadata restore because the first
one is seeded from the restore incarnation and the change sequence
(`model/shard.rs:808` `first_generation`).

### Who else uses this path

| Code | Users on a Raft cluster today | After this design |
| --- | --- | --- |
| `ShardFence` gates and phases | In-memory shards only. A Raft shard never enters it: its dispatch is answered by the engine before the fence is read (`shards/routing.rs:505` `engine_dispatch`) | Deleted |
| The lease gate (`check_lease`, `require_lease`, `lease_valid`) | In-memory shards, and the non-Raft branches of cache, counter, group, Kafka, MQTT and forwarded writes, which serve only shards the hybrid lifecycle opened (`serving/group_ops.rs:694` `require_lease`, `observability/backup.rs:136` `lease_valid`) | Deleted |
| `LeaseState` heartbeat clock | In-memory shards, and the Raft engine, which reads the control plane's log head and placement incarnation off the same heartbeat (`shards/raft.rs:2301` `head`, `shards/raft.rs:2304` `placement`) | Kept, reduced (see "The fence") |
| `ShardReaders::watch_leadership` | In-memory shards and the lifecycle's active shards | Deleted |
| `ShardLifecycle` open path, generation start included | Nothing in a cluster: the engine and `MemoryShards` take every stream and cache shard before it, as #3362's review suspected | Deleted |
| `placement/in_memory.rs` and the generation bump | In-memory shards only once #2262 lands | Kept as the placement rule; see "The control plane" |

The routing feed also keeps the servable set and the move hold for these
shards (`shards/routing.rs:670` `store`).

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
  copy (`placement/plan.rs:750-756` `replication_factor`, and the stream API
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

Nothing openraft can use. `RaftLog` is a `DiskLog` read as an openraft log
(`raft_log.rs:124` `RaftLog`, `raft_log.rs:182` `DiskLog`). The
`AppendOnlyLog` trait has one implementation, the disk log
(`felix-storage/src/log.rs:28` `AppendOnlyLog`), and `RaftLog` holds the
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
- **Purge** drops entries from the front. It is driven by the ring's
  capacity, the same newest-records bound in-memory streams keep today, and
  only below the applied index.
- **Snapshot.** The state machine's snapshot holds the idempotent producer
  table and the last applied id. Nothing ever installs one, because a memory
  group never has a second member, but openraft's purge policy needs one to
  exist.

`MemLog` runs openraft's storage suite as `RaftLog` does
(`raft_log/tests/suite.rs:49` `RaftLogStorage`).

### A vote lost on restart

The question is whether a group whose vote is forgotten can elect two
leaders or reuse an offset after a restart. Inside one group it cannot,
because a memory group has exactly one voter and can never get another:

- **One voter, fixed.** The group is initialized with this broker's member as
  its only voter. Every membership change is refused before it is proposed,
  and the runtime admits no peer message for a memory group, so no other
  member can ever vote in it. A restarted broker cannot rejoin it either: the
  group's identity includes a member id drawn at random when it opens
  (`random_copy_id`), so the old group and the new one never share a voter.
- **A restart is a new group.** The process that held the vote is gone, and
  with it every write path into the old group. The broker opens a fresh group
  with an empty log, as the owner today opens an empty shard.

The real two-leader risk is between groups, not inside one: the old owner cut
off but alive, and a new group on another broker. "The fence" covers it.

### Offsets and restart

Raft indexes inside a memory group start at 0 in each new group, so the same
index names different records in two groups. That is invisible, because a
memory group never puts an index or an offset on the wire. Publish answers
and delivered events stay byte-identical to today's, without offsets. A
subscriber learns of a new group the way it learns of a new owner today: its
subscription ends with a handoff, and it resubscribes at the tail.

Terms do reach clients. A Raft shard's dispatch reports its term as the
generation (`shards/raft.rs:2179` `generation`), and the client keeps a
cached owner unless a newer answer has a higher generation
(`felix-client/src/cluster/routing.rs:164-171` `replaces`). A fresh group
whose terms restart at 1 would lose to a dead owner's cached term 5 until a
publish to it failed. So each memory group starts its first term above every
term an earlier group of the shard could have held: its initial vote is the
assignment's generation, the same monotonic per-shard number the control
plane writes today. A restart that the control plane did not see (the broker
came back inside its liveness window) reopens at the same generation, as
today.

## The fence

Raft's own lease does not help here. A sole voter holds it without any
answer, because "no other member can lead without first taking a membership
this one wrote" (`raft/lease.rs:32-36` `sole`, `raft/lease.rs:145` `sole`).
That premise is false for a shard the control plane places again: the new
group never took a membership from the old one.

So a memory group is a **replaceable** group: its leader may accept a write
only while the broker's control-plane lease holds. The check moves from the
fence into the engine, at the two places every Raft write already passes:
admission into `propose` (next to the term check) and the answer
(`raft/group.rs:2630` `admit`). On a lapse the group stops admitting, and the
engine ends its subscribers the way it ends a leaderless member's today
(`shards/raft.rs:1628` `end_deposed_subscriptions`), naming no owner. When the
lease comes back, the group serves again only if the assignment still names
this broker; otherwise it closes.

This keeps today's argument intact. The broker stops a margin before the
control plane can declare it down, and the control plane places the shard
again only after that. What changes is where the check lives: one predicate
inside the engine, instead of a gate every write path has to remember to
enter.

`LeaseState` stays for its clock and for the head and placement the Raft
engine already reads off each heartbeat. Its admission flag, headroom wait,
and fence binding go.

## The control plane

The control plane already has the rule an in-memory shard needs: one owner,
kept while live, placed again at once on loss
(`placement/in_memory.rs:25` `in_memory_step`). It stays, because a durable
RF 1 shard must never be placed again while its only copy may live, and a
memory shard must be. What changes
is what the broker does with the placement: the Raft engine takes the shard
instead of `MemoryShards`, and opens a memory group on the named broker.

The control plane keeps writing the generation on every owner change for
memory shards. It is the term floor, and it is one number in the assignment,
not an ownership mechanism on the broker. #2262 removes it for durable shards
and leaves it here, as `docs/hybrid-retirement.md` already plans.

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

## Cost

In-memory streams are the latency path. One publish in flight costs 160 to
180 µs end to end on the cloud runs (`features/v060-performance.md`).

The Raft-only steps a single-voter publish takes were measured by hop trace
on the RF 1 durable cell (#3482, run 46285905136): 8 µs from the publish
handler to the shard's propose task, 7 µs in openraft up to the append, 3 µs
preparing the entry, and 8 µs from written to the publisher's task. That is
about 26 µs, plus the memory append, which replaces a ring push of the same
cost. Against today's in-memory path that is about a 15% rise in batch-1
latency on the cloud numbers, and more on the gate runners, where a batch-1
RF 1 durable publish is 68.5 µs on v0.7.3. Batch 64 spreads it over 64
records.

That fails "no regression on steady cells against v0.7.3". The fix is the
single-voter path #3482 plans for v0.9.0: the publisher's task appends the
entry itself, in the bytes openraft would write, and answers. #3482's hard
part is the fence when a second voter is added. A memory group can never get
one, so for memory groups that part disappears, and only the byte-for-byte
equivalence with openraft's append is left to review. This design takes that
reduced path into the work (PR 4).

Two more costs to watch. Each memory shard is an openraft instance, so idle
memory per group matters (the idle RSS fix is upstream work Felix waits for,
not a fork), and a stream with 48 shards makes 48 groups. Fanout becomes
ordered by the log, which removes the race `semantics.md` documents for
concurrent publishers. The publish lane already holds each shard's fanout in
order for one connection, so the A/B should show no cost from it; if it does,
that is a finding, not something to accept.

### The perf gate

The gate has eight cells today, all durable
(`.github/workflows/gate-perf.yml`, the cell table). Add three in-memory
cells on three brokers, with `felix-cluster up` taking a flag that creates the
stream in memory (the harness is the candidate's on both sides, so the
baseline gets the same stream):

| Cell | Payload | Batch | Rule |
| --- | --- | --- | --- |
| `mem-1k-b1` | 1 KiB | 1 | p50 and p99 by the paired rule |
| `mem-1k` | 1 KiB | 64 | throughput by the paired rule |
| `mem-64k` | 64 KiB | 64 | throughput by the paired rule |

The A/B is paired, both sides on one runner, alternating, against v0.7.3, with
the existing pass lines: throughput's lower bound above 0.97, p99's upper
bound under 1.10. A second paired run with `baseline_ref` at the commit before
PR 3 and `baseline_engine=raft` isolates this change from the rest of 0.8. A
run counts only if its log shows the stream was created with `durable: false`
and the brokers ran memory groups.

These cells are RF 1 by construction, and single-node cells are informational
under the current gate rules. They run on three brokers, though, and
in-memory streams are the headline latency path, so the recommendation is
that they gate (see "Decisions").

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
groups (`demos/queue-semantics.md`), so there is no shared state. The one
shared line is the non-Raft branch of `serving/group_ops.rs`, which this work
deletes and #3360 does not touch.

**#3362** asked for a reviewed removal of the lifecycle's open path. Once
memory shards move, nothing reaches the lifecycle at all, so PR 6 removes it
whole, and the fleet bits it alone read (`generation_start` among them) lose
their last reader. Retiring the bits themselves stays with #3362's baseline.

## Safety

**Can an acknowledged record be lost while its broker is up?** Not by this
change. Under `Leader` and `Quorum` alike the answer comes once the entry is
in the memory log, which at one voter is committed. It is applied and fanned
out in log order. Three things lose an acknowledged record, all as today: the
owner dies or restarts; the subscriber's queue overflows (dropped silently,
as documented); or the owner's lease lapses after the answer and before the
fanout reached a subscriber, which ends that subscription with the reason.
`FELIX_ACK_ON_COMMIT=0` still answers before the write, and such an answer
can be for a write that is then refused.

**Can records be reordered?** Within one group, no: every subscriber sees log
order. This is stronger than today, where two racing publishers can fan out
in different orders to different subscribers. Across a move there is no
order, as today: the new group starts empty.

**Can offsets be reused undetectably?** No offset is shown, so none can be
reused visibly. Indexes repeat across groups, and generations do not: each
group starts above the last one's term. A resuming subscriber cannot detect
a lost record, which is the documented contract for in-memory streams, and
it always learns of a new group because its subscription ends.

**Two serving owners?** Only if the control plane places the shard again
before the old owner stops, which needs the broker's lease to outlive the
control plane's liveness timeout. That argument is unchanged; only the place
it is checked moves.

## TLA

No model checks in-memory shards today. `FelixShard`, whose
`AtMostOneServing` covered the lease, has had its configurations deleted
(`docs/hybrid-retirement.md`, the specs table). `FelixRaftLease` checks the
sole voter's local acknowledgement, which assumes no other group.

PR 1 adds `FelixRaftReplace`, small and self-contained: one shard, a sole
voter per group, the broker lease with drift and suspend (taken from
`FelixRaftLease`), a control plane that declares a broker down after its
liveness timeout and opens a new group at a higher generation. Invariants:
`AtMostOneServing` (no two groups admit a write over overlapping time) and
`TermsRise` (a new group's terms are above every earlier group's). A
configuration with the outside bound turned off must find two serving groups,
which pins why the bound exists. Nothing is deleted from `docs/formal`; the
`FelixShard` module goes with #2264 as planned.

## What goes

Counted at ebbd6ae31, tests included:

| Code | Lines | Goes in |
| --- | --- | --- |
| `shards/memory.rs` and its tests | 784 | PR 5 |
| `shards/lifecycle/` (lifecycle, fence, metrics, tests) | 4,807 in 9 files, less `ShardReaders::begin_term` and `close`, which move to the engine | PR 6 |
| `shards/routing/` servable set, move hold, `dispatch_in`, the lifecycle and memory feed arms | part of 3,540 in 5 files | PR 6 |
| `cluster/lease.rs`: admission flag, headroom, fence binding, refusal metrics | part of 982 in 5 files | PR 5 |
| Non-Raft branches of `publish/worker.rs`, `serving/cache_routing.rs`, `serving/commit_ops.rs`, `serving/group_ops.rs`, `serving/kafka.rs`, `serving/mqtt/writes.rs`, `serving/forward/owner.rs`, `node/cache_expiry.rs` | to count in PR 6 | PR 6 |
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

1. **Model.** `FelixRaftReplace` with its passing and its expected-violation
   configurations, run in Actions.
2. **`MemLog`.** The storage, the openraft suite over it, and
   `a_memory_log_keeps_only_the_newest_entries_past_applied`. No users.
3. **Memory groups.** The runtime opens a replaceable sole-voter group over
   `MemLog`, refuses membership changes and peer messages for it, starts it at
   the generation, and checks the broker lease. Failing first:
   `a_memory_group_refuses_a_second_voter`,
   `a_memory_group_stops_admitting_when_the_broker_lease_lapses`,
   `a_memory_group_starts_above_the_generation`. Not yet used by the broker.
4. **The single-voter path for memory groups**, with the review #3482 asks
   for, less its voter fence. Failing first:
   `a_memory_groups_fast_append_matches_openraft_byte_for_byte`. The gate
   cells land here too, with the harness flag, and run against v0.7.3.
5. **The switch.** `RaftShards::take` takes `Durable::No` shards and opens
   memory groups; publish answers and events keep no offsets; a broker
   without a disk runs the memory-only runtime. `MemoryShards`, the lease
   gate, `watch_leadership` and the headroom wait go. Failing first, in
   `shards/raft/tests.rs`: `an_in_memory_shard_runs_as_a_raft_member` (today
   `engine_holds` is false for it). The three cluster tests above must pass
   unchanged. Paired A/B before merge.
6. **Deletion.** The lifecycle, the fence, the servable set and the non-Raft
   serving branches, each confirmed unreachable by a test that drives the
   path on a Raft broker before it is removed. Docs updated in the same PR.

**Rollback.** In-memory state does not survive a restart under either path,
so going back costs nothing beyond what a restart costs already. Until PR 6,
reverting PR 5 restores the old path whole. The control plane does not change
in PR 5, so a fleet with old and new brokers works: each owner serves its own
shards whichever way it runs them, and every other broker only forwards.
After PR 6 rollback is a revert of PR 6 and PR 5 together.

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
It is the fallback if PR 4's A/B cannot pass.

**No re-placement on loss.** Make an in-memory shard wait for its owner like
a durable RF 1 shard, so Raft alone fences it. It drops a documented
guarantee, that a lost owner is replaced at once.

## Decisions

1. **Bring the single-voter path into 0.8 for memory groups only?**
   Recommendation: yes. Without it the in-memory cells regress by roughly 26
   µs per publish, and for a group that can never get a second voter the
   fence that makes #3482 hard does not exist. #3482 stays v0.9.0 for durable
   RF 1.
2. **Do the in-memory cells gate?** Recommendation: yes, at the existing
   pass lines. They run on three brokers, and the in-memory path is the
   latency headline.
3. **Keep the generation for memory shards as the term floor?**
   Recommendation: yes. The alternative, the target version, is two numbers
   and is not written for memory shards. The generation is already monotonic
   across a restore.
4. **Does a standalone broker's in-memory stream move too?** A standalone
   broker has no lease and no placement, so its in-memory path has no
   ownership code to delete, but it is the default for anyone trying Felix.
   Recommendation: yes, last, after PR 6 and behind the same A/B, so there is
   one publish path; otherwise the old in-memory publish branch stays for
   standalone only.
5. **Expose offsets on in-memory streams later?** A memory group has indexes
   now, and with a group identity on the wire a subscriber could detect drops.
   Recommendation: not in this work; the wire stays byte-identical, and it is
   a separate feature with its own negotiated bit.

No diagram is included; the steps above are linear.
