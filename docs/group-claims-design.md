# Leader-held group claims on Raft shards: design

Status: the format (PR 2), `group_configure` on the wire (PR 3),
leader-held polls and extensions (PR 4) and the planned-transfer hand-over
(PR 6) are built, and so are the simulation and history checks (PR 5). Tracks
[#3360](https://github.com/GetFelix/felix/issues/3360). Lands in the same
window as [#3359](https://github.com/GetFelix/felix/issues/3359) (a Raft entry
is a record batch), before format v9 freezes. The design decisions are listed
at the end.

## What is decided

`Advance`, `DeadLetter`, `Seek` and `Delete` stay durable group entries. A
claim is held by the shard's leader with a visibility lease and is not written
to the log. A failover redelivers records that were claimed and not yet
acknowledged, which at-least-once delivery already permits. A per-group
setting keeps durable claims for workloads that need them, such as KBL's work
queue.

## What the code did before leader-held claims

Checked against `main` at 7c5f53d. PR 4 changed the poll, the extension and
the drop sites below; "Design" says what they do now.

A group on a Raft stream shard is served by `RaftGroups`
(`crates/server/felix-broker/src/queue/raft.rs`). The leader keeps a
`GroupTracker` in memory and every member folds the committed group entries
into the same `GroupTable` (`queue/table.rs`).

A poll does three things in order. It confirms the term with a read index and
waits for this member to apply up to it (`services/felix-broker-service/src/shards/raft/groups.rs:74` `OnRaft::fresh`, which runs
`felix-replication/src/raft/group.rs:3834` `ReadPolicy::ReadIndex`). A poll on
a tracker current in the term this member serves skips the round and only
waits for this member's own applies, as described under acks below. On a
new incarnation's first hand-out it writes the creation `Advance`
(`queue/raft.rs:528` `GroupOp::Advance`). Then it writes one `GroupOp::Claim` entry naming every record
it hands out, with the holder, the attempt counts and the visibility, and
answers only once that entry has applied (`queue/raft.rs:1472` `write_held`). An extension writes
a one-record `Claim` the same way (`queue/raft.rs:559` `GroupOp::Claim`).

The table keeps every standing claim until the cursor passes it, a dead letter
replaces it, or a seek voids it (`queue/table.rs:42` `claims`, `:148` `claims`). Nacks are not
written, so their records stay in the table as claims. A new leader rebuilds every table claim as held for its full
visibility from the moment it hydrates (`queue/raft.rs:2017` `visibility_ms`), with its attempt
count, on connection 0 so a named member's `reclaim` takes it back
(`queue/tracker.rs:554` `restore_claim`). The snapshot carries the claims, acks, counts and settings (table version 4,
`queue/table.rs:294` `TABLE_VERSION`).

Nacks and delayed nacks are leader memory already (`queue/raft.rs:900` `nack`).
An ack is not: every ack answered OK is durable, so it is never handed out
again, even after a change of leader. An ack that closes a run writes the
`Advance`; one that closes no run and is at or above the table's cursor (an
ack above a gap, or of a redriven dead letter there) writes a `GroupOp::Ack`
(op 8) of its own, which the table keeps until the cursor passes it and a new
leader takes as settled (`queue/raft.rs:1435` `GroupOp::Ack`, `queue/table.rs:246` `GroupOp::Ack`,
`queue/raft.rs:680` `acked`). The ack is answered only after that entry has applied.

An ack queues on the group's slot before it asks for it. The ack that takes the slot
writes every ack queued behind it as one proposal (`queue/raft.rs:612` `ack`,
`write_acks`): each is checked on its own (handed out, not a dead letter, not a stale
redriven ack), one `Advance` covers the run they close, and an ack above a gap still
writes its `GroupOp::Ack`. The tracker settles them only once the proposal is accepted,
as for a single ack. An ack that fails its checks is the only one refused. If the
proposal is refused the others ask again, and if it may still commit they are all
answered unsettled. Each ack then waits for the proposal after releasing the slot
(`queue/raft.rs:1534` `applied_kept`), so acks on one group commit together instead
of one commit apart, and a poll batch's acks cost a few entries, not one each. An ack
whose future is dropped leaves the queue. One a holder already took, whose answer
never came, is answered unsettled and never as a refusal. Apply is in log order, and
an entry of a term commits only with every earlier one, so once the ack's last entry
has applied, everything the leader proposed before it has too; an entry a new leader
cuts fails the wait. The next ack on a current
tracker skips the wait for the leader's earlier entries for the same reason;
a hydrate still waits for all of them, since it reads the table.

An ack on a tracker hydrated in the term this member still serves skips the
read-index round too (`RaftGroups::locked_with`, `Await::Own`). The round
would only confirm the term, and the ack's own entries already do: they are
proposed bound to that term (openraft's `expect_leader`) and answered only
once applied. If another leader was elected meanwhile, they cannot commit
and the ack fails. If they commit, every later leader holds them ahead of
anything it decides, and hydrates from a table that includes them. The
tracker is current only if its term is the one served and the applied table
still names it, so a forgotten tracker or a new term falls back to the read
index and a hydrate. The settle path's `inherit_below` before the ack skips
it on the same terms; its answer only steers the ack. An ack that writes
nothing, because the applied cursor already passed the record, has no entry
to prove the term, so it takes the read index before it answers. It also
waits for this leader's own entries in flight, and answers only if the fold
kept them: a retry finds the record settled by its first attempt, whose entry
(a redrive's finish, say) may not have applied yet (#3620). A poll that
writes an entry bound to the term skips the round on the same terms, since
that entry proves the term; one that hands records out without writing one
takes the round. A `leader` group's first deliveries write no entry, so its
poll always takes the round, before it claims anything. In place of the round it waits for this
member to apply every write the leader committed or acknowledged before
it, so it still hands out every record acknowledged before it (#3146). A
poll that wrote no entry is taken again with the read index before it
answers (`RaftGroups::poll_below`). An
extension and every other operation keep the round: they answer from the
table.

Since an ack or a poll may now find a deposed leader at the write instead
of at the read, one whose entries may still commit is answered retryable,
with the codes the failed read index gave (`shard_unavailable`), not outcome
unknown: acking a record again writes nothing new or an ack the table
already holds, and a claim the consumer never heard of only holds its
records until it lapses.

A settle's entries (the finish of a redriven record, an ack above a gap, the
advance it closes) go out as one proposal, appended at consecutive indexes
in that order or not at all (`RaftShard::propose_groups`). The ack waits
for one local write instead of up to three in a row. A change of leader can
still commit a prefix of them, exactly as when they were proposed one by
one; the ack is answered only once the last has applied.

### The issue's claims

- "A poll answers only once a claim entry for what it hands out has applied,
  and an extension likewise." Correct.
- "A read pays commit latency: a quorum round, plus an fsync per copy on
  `on_commit`." Correct for the claim. A poll on a current tracker takes no
  read-index round, because the claim proves the term. A `leader` poll
  writes no claim, so it takes the read-index round instead. What goes is
  the commit: the append, the replication, the fsync on each copy and the
  apply wait. A poll goes from a commit to a read index. Removing the
  read-index round too needs a lease read, which is a separate question
  (see "Not in scope").
- "Claim volume grows with consumers × polls." Correct in kind. It is one
  entry per poll that hands out at least one record (the entry lists all of
  them) plus one per extension. Empty polls write nothing. A long-running
  consumer that extends every few seconds, as KBL's agents do every 30 s,
  writes an entry per extension.
- "It lands under the data's retention and in every member's replay and
  snapshot." Correct for retention and replay: group entries are segment
  records with `RecordMark::Group`. The snapshot carries only the claims still
  standing, pruned at every advance, so its size is bounded by what is in
  flight, not by poll volume. Stream members refuse every snapshot install
  today (`docs/per-shard-raft.md`, "Group runtime"), so that path is not live.
- "Each claim entry uses up a stream offset." Correct below the offset-rule
  marker: the poll skips group records as not data (`queue/raft.rs:480`
  `is_data`), and `skipped_before` counts them. Past the marker, which every
  0.8 cluster has, no group entry takes an offset (#3359).

### Doc claims the code does not back

- `docs/per-shard-raft.md` ("Consumer groups") says
  `docs/formal/FelixRaftGroups.tla` "leaves out discard ... and `if_new`". It
  also leaves out claims, visibility and attempt counts entirely
  (`FelixRaftGroups.tla`, "Abstracted"). The durable-claim rule, that a new
  leader holds every claim a consumer was told about, is checked by no
  model. Only unit and cluster tests cover it
  (`queue/raft/tests.rs`, `a_claim_survives_a_change_of_leader`, now on a
  `durable` group).
- Neither the history checker nor `felix-sim` exercises consumer groups. The
  history checker's delivery rules cover subscribers only
  (`felix-cluster/src/history/checker/delivery.rs`).

## What a failover costs a leader-held group

The issue names one cost: claimed, unacknowledged records are delivered
again. Reading the code, a leader change loses four more things the table
holds today, and each needs a rule or a line in the docs.

1. **Concurrent delivery.** The old holder may still be working when the new
   leader hands the record to someone else. Two consumers process it at once,
   for up to the old claim's remaining visibility. At-least-once allows it;
   consumers must be idempotent.
2. **Attempt counts.** The tracker's counts die with it. Without a rule, a
   record that has failed four times starts again at attempt 1, `attempts`
   lies to the consumer, and the dead-letter bound holds only per term.
3. **Named-member reclaim.** A member that reconnects with `reclaim` gets
   nothing back on the new leader: its records are owed to the whole group.
4. **Extensions.** An extension of a claim made under the old leader is
   refused as `group_claim_lapsed` on the new one. The consumer stops or
   polls again.

One thing gets better. A nacked record is owed again at once on the new
leader, where today the table holds it as claimed for a full visibility.

## Design

### The setting

Each group has one setting, `claims`, with two values:

- `leader` (the default): claims are leader memory with a visibility lease.
- `durable`: every claim and extension is a group entry, applied before the
  answer, exactly as today.

**Default `leader`.** The decision text makes the durable mode the exception.
`leader` is the behaviour 0.7 users had. It takes a commit off every poll, and
most queue workloads (webhook relays, fan-out jobs, short tasks) finish within a visibility and are idempotent. The
workloads that need `durable` are the ones where two workers on one item is
expensive, which in practice means long claims kept alive by extension.

**KBL sets `durable`.** KBL's consumer group is "what keeps two agents off
the same item" (`docs-site/.../built-on-felix/agents.md`), and its agents hold
claims for minutes, extending every 30 s. A leader-held claim would let a
failover put a second agent on an item the first is still working, and cost
both their tokens. The durable acks KBL needs on `work.events` are a stream
ack level and are unrelated; this setting is about the group. KBL configures
its group once at setup; that change is filed against KBL.

**A client that predates the setting creates `durable` groups.** Decided: a
client keeps the claims it was built for. A client that knows about leader-held
claims offers `FEATURE_LEADER_CLAIMS`, an extended feature bit that is not in the
0.8 baseline. A group its first poll or `group_seek` creates gets `leader`. A
group created by any other client gets `durable`: the broker puts a `Configure`
in the proposal that creates the group, ahead of the creation, so every member
folds the group with that setting from its first hand-out, and the poll that
created it writes its claim before it answers. A group that already exists
keeps its setting whichever client polls or seeks it, so a client without the
bit on a `leader` group gets leader-held claims: its polls are not commits, and
a change of leader hands out again what it held. Only `group_configure` changes
an existing group's setting. A `leader` group created by a client with the bit
writes no `Configure`, because a group with no setting in the table is `leader`
on every member.

The setting is per group, not per stream, because two groups on one stream
can want different things (a durable work queue and a best-effort audit
reader). It is stored in the shard's group table so every member agrees on
it. It is kept by name, apart from the group's incarnations, so it survives a
seek and a delete: a seek or a delete resets a position, not a policy, and a
group that is deleted and comes back on its next poll keeps `durable`. Only
another `Configure` changes it.

There is no broker-wide environment default. The leader decides how a claim
is held, so an env default would let two leaders of one shard run a group
differently depending on which broker won the election.

### Group entry changes

Two new operations in the `GroupEntry` payload (`queue/entry.rs`):

```text
op 9 configure
  u8   claims: 0 leader, 1 durable
op 10 attempts                                    (creation token, as ops 0 to 4)
  u32  records, then per record ascending: u64 offset, u32 attempts
```

`Configure` carries no creation token and always applies, as a seek does. It
writes the setting into a shard-level map, `settings: BTreeMap<String,
Claims>`, and nothing else. It never creates a group and never touches a
group's token, cursor or claims, so writes in flight from the current tracker
still apply. A group the table does not hold is still new to `seek if_new`
(`queue/raft.rs:1064` `if_new`) when it has a setting, and a hydrate of an absent group
reads its setting from the map. Only names someone configured have an entry,
so the map is bounded by operator action.

`Attempts` is a slim `Claim`: no holder, no visibility. It records attempt
counts for redeliveries only (see "Poll"). The fold keeps them in a new
per-group `attempts: BTreeMap<u64, u32>`, pruned like claims at every
advance, ack, dead letter and seek, and at a finish below the cursor.

Neither `Claim` nor `Attempts` creates a group: on a group the table does
not hold, the fold ignores them. The poll writes the creation `Advance` and
waits for it before either. Both keep a count only for a record still in
play, meaning at or above the cursor and not acked, or redriven
(`GroupState::in_play`).

The table moves to version 4: per group, the `attempts` map after the
claims, and after the groups the `settings` map in name order. No released build writes group entries (they are 0.8
only, and 0.8 starts fresh with no upgrade from 0.7), so the change drops
versions 1 to 3 decoding along with it.

`Claim` (op 7) stays, and is written only for `durable` groups and by the
hand-over below.

### Poll

For a `leader` group:

1. Read index and apply wait, as today. This is what stops a deposed leader
   that does not know it from serving a group.
2. The tracker hands out, owed records first, as today.
3. A record at its attempt bound is dead-lettered first: `DeadLetter`, then
   the `Advance` over it, both durable, before the poll answers. Unchanged.
4. On a new incarnation's first hand-out, the creation `Advance`. Unchanged.
5. If any record goes out at attempt 2 or more, one `Attempts` entry for
   those records, applied before the answer. First deliveries write nothing.
6. Answer.

A hydrate makes a record with a seeded count owed rather than new, so its
next hand-out checks the attempt bound. The tracker never takes a counted
record for a new one either: one the poll just gave up on stays given up on.
Before this, a restored `durable` claim at its bound that lapsed on a new
leader was handed out once more.

A healthy group writes nothing per poll. A group that is retrying pays a
commit only on the polls that carry retries, so the cost tracks failures, not
traffic.

For a `durable` group the poll is today's.

### Extend

`leader`: the tracker moves the lease, nothing is written. The answer still
waits for the read index, so an extension answered by a deposed leader is
answered only while it led. `durable`: today's one-record `Claim`.

### Ack, nack, dead letter, redrive, discard, seek, delete

Unchanged in both modes, with two exceptions below. An ack writes the `Advance` it closes, or an `Ack`
when it is above a gap (and `FinishRedrive` for a redriven record), and
answers once applied, so an acknowledged ack is never handed out again. An
ack of a listed dead letter is refused with `GroupClaimLapsed`, so a redrive
never hands out a record the consumer was told is settled (#3595). It cannot
drop the letter instead: an ack names only the offset, and discarding takes
`group.manage`. Nacks stay leader
memory. A dead letter is written before the advance over it. Seek and delete are durable and void
every claim, leader-held or durable.

**A refused settle is rolled back.** The settle path changes the tracker
before it proposes (`tracker.ack`, `take_redriven` in `propose_settled`).
If the proposal is refused while this member still leads, the tracker
gets back what the settle changed: the record's claim and count, the
position and run, and the redrive mark. The model treats a refused settle
as if the ack never ran, so the rollback restores the tracker exactly to
its state before the ack: the record's in-flight claim, its place in the redelivery queue, its
attempt count, its mark in `acked_ahead`, the `committed` position with the
skipped run above it, and its `redriven` entry. The ack fails retryable, and the
retry proposes the same entries. Keeping the settled tracker would answer
a retry with nothing durable: for a redriven record below the cursor the
retry has nothing left to write (no redrive to finish, no advance, and no
`Ack` below the cursor), so it is answered OK and the next leader hands
the record out again. Forgetting the tracker, as `propose_held` does on
`main`, would also be safe for the ack, but it drops every other claim the
tracker holds in `leader` mode and hands them out again in the same term,
which is what keeping the tracker is for. The rollback only has to undo
one record's settle, and it runs under the slot lock, so nothing else
changed the tracker in between. A `may_commit` error is different: the
engine closes the term before it returns, so the tracker ends with the term.
`RollbackSettle` in the model; `FelixRaftGroupsAckRefusedSettled` fails
`AckedStaysSettled` without it.

**A stale ack does not finish a redrive.** An ack of a redriven record
that has not been handed out since the redrive is refused as
`group_claim_lapsed` and writes nothing (`queue/raft.rs:725` `delivered_since_redrive`). It comes from a consumer
that held the record before it was dead-lettered, and taking it would write
`FinishRedrive` and end the redrive with no delivery. "Handed out since"
means this tracker counted a hand-out above the count it was rebuilt with,
and did not take it back (`queue/tracker.rs:509` `delivered_since_redrive`);
a dead letter and a redrive both clear the count. A claim or count restored
from the table does not count: a poll can give up waiting for its `Claim`
after appending it, unclaim the record and answer the consumer with an
error, and the entry still commits, so the next leader restores a claim
nobody was told of (#3653). If the previous leader did deliver the record,
refusing that consumer's ack costs one more delivery once the claim lapses,
which at-least-once allows. Memory groups run the same reader, so they
refuse it too (`queue/raft.rs:725` `delivered_since_redrive`).
`RefuseStaleRedrive` in the model; `FelixRaftGroupsStaleAckFinishesRedrive`
fails `RedriveDelivered` without it. `CountOwnDeliveries` covers restored
claims: the model has a poll give up after its entry is appended, and
`FelixRaftGroupsRestoredClaimDelivers` fails `RedriveDelivered` without it.

A seek on a `leader` group also drops the `attempts` map, as it drops claims.

### Configure

`Configure` runs under the group's slot lock and holds it until the entry
applies, so no poll interleaves and none is answered under a setting a
change of leader could still drop.

Switching to `durable` first writes the tracker's standing claims and one
`Attempts` entry with the count of every record it delivered and no longer
holds, then the `Configure`. A `durable` leader writes nothing at a
hand-over, so a count kept only in a `leader` tracker's memory would
otherwise be lost at the next planned transfer, and that record would go
out as attempt 1 again (found by the spec, `FelixRaftGroupsSwitchClaimsOnly`). A `Claim` entry has one holder and one `visibility_ms`
(`queue/raft.rs:563` `visibility_ms`), so the flush writes one entry per holder at the
longest remaining visibility among that holder's claims, rounded up to the
millisecond. Rounding up only holds a record longer after a failover, never
shorter, and a restore gives every claim its full visibility from takeover
anyway. A failover after the answer finds every claim in the table.

Switching to `leader` writes the `Configure` alone. Claims already in the
table stay until the cursor passes them, and every later leader restores
them, with their attempt counts (see "Leader change"). That only delays a
redelivery and keeps the counts.

### Leader change, failover and moves

A new leader hydrates the tracker from the table, as today:

- the cursor, dead letters above it settled, redriven records owed;
- every table claim, in both modes, restored for its full visibility from
  now on connection 0, as today (`queue/raft.rs:1809` `restore_claim`). In a `durable` group
  that is every claim answered. In a `leader` group it is what a hand-over
  or a switch from `durable` left there;
- each record's attempt count is the larger of its table claim's `attempts`
  and its `attempts` entry, so neither a mode switch nor a hand-over can
  lower it. Its next delivery reports one more;
- in a `leader` group, everything else at or above the cursor that is not
  settled is owed in offset order;
- `inherit_below(log tail)`, as today, so a late ack or nack of a record the
  old leader handed out is taken rather than refused. An ack settles it even
  if it has since gone to another consumer; the second ack is a duplicate,
  which is already accepted.

A record first delivered under the old leader and not yet retried has no
`Attempts` entry, so the new leader delivers it as attempt 1 again. Only a
first delivery goes unrecorded, so the bound is exact: a record is delivered
at most `FELIX_GROUP_MAX_ATTEMPTS + C` times before it is dead-lettered,
where `C` is the number of unplanned leader changes while its latest
delivery was a first one. In a `durable` group every count is in a claim
entry before the poll answers, so `C` is 0 there. A seek or a redrive starts the count again, as
today. Planned transfers do not count, since the hand-over writes the claim
and the count. A transfer whose hand-over did not finish, and a leader
stepping down because its own writes fail, are unplanned here.

**Planned moves keep their claims.** A leadership transfer (a rebalancing
move, a drain, a rolling restart) is not a crash: the old leader knows its
claims. Every planned transfer the Raft group asks for, from placement or a
membership step, first hands the term over
(`raft/group.rs` `hand_over_and_close`, `queue/raft.rs` `hand_over`):

1. Fence: a per-shard flag that `locked` checks once it holds the slot,
   so it covers slots that already exist and the ones `locked` creates on
   demand. A fenced operation answers a retryable not-leader error.
2. Drain: the leader takes each of the shard's slot locks once. A poll
   or extension that passed `locked` before the flag may still be handing
   out, and this waits for it (`DrainBeforeFlush`). One still waiting on
   its read index or on this leader's applies has handed nothing out, so
   the fence refuses it there and its slot is free at once
   (`unless_fenced`): a slow read index no longer makes the drain skip a
   group.
3. Flush: for each `leader` group whose tracker is current in the term,
   it writes the standing claims (one `Claim` per holder, as in
   "Configure") and one `Attempts` entry for records the tracker delivered
   and no longer holds, such as a claim that lapsed or was nacked before
   the fence (`HandOverAttempts`, #3542). All of it goes in one proposal,
   and the leader waits until it and everything it proposed before it have
   applied. A `durable` group has all of this in the table already.
4. Close: the term is closed (`transfer_starting`, which reports
   `term_ended` and so ends the term's trackers), and only then does the fence
   come down.
5. Transfer: openraft is asked, as before.

The hand-over gets at most half the transfer's time bound (the shortest
election timeout for a membership step, the placement wait for a placed
transfer), so the target has the rest to catch up, the flush included. The
drain gets half of that. A group whose slot is still busy then is skipped,
and every other group's claims are written. If the flush has not applied by
the bound, or is refused, the transfer still goes ahead and the claims not
in the table are redelivered as after a crash. It counts as unplanned for
`C`. A flush whose outcome is unknown steps the leader down, which asks a
successor itself, and the transfer then asks nobody: a term is handed on
once. Either way the fence comes down once the term
is closed, so a later term this member leads serves its groups.

The term closes before openraft is asked, and a closed term serves no group
operation, so nothing is answered between the unfence and the new leader.
That is what `DurableAfterUnfence` requires: no claim handed out after the
fence lapses is held only in memory when the transfer completes. The model
lets a fence lapse while the term still serves and then serves as `durable`.
The code never serves a term after its fence comes down.

**What the hand-over writes.** Per `leader` group, one 12-byte `(offset,
attempts)` pair for each record it delivered and has not settled, in one
`Claim` per holder plus one `Attempts`. The tracker hands out a new record
only while fewer than `FELIX_GROUP_MAX_IN_FLIGHT` of its own hand-outs are in
flight and nothing is owed, so that is at most `FELIX_GROUP_MAX_IN_FLIGHT`
records per group, plus any claims it restored at takeover that are still in
play. Each `Claim` also names its holder. With the default of 10,000 that is
about 120 KB per busy group, written once per transfer.

Leader-held claims then cost nothing on the moves operators make on
purpose. Only crashes, partitions and transfers whose hand-over could not
finish redeliver.

### No double delivery inside one leader term

Within one term a record is handed to a second consumer only after its claim
lapsed, was nacked, or a seek or delete voided it. Today that holds partly
because a re-hydrated tracker in the same term restores claims from the
table. In `leader` mode the tracker's claims exist nowhere else, so **a
tracker that holds a standing leader-held claim must not be dropped while its
term lasts**. Every place on `main` that drops a tracker or forgets it:

| Site | When | Leader-held rule |
|---|---|---|
| `write_held`, `queue/raft.rs:1508` `propose_held` | proposal refused | Unsafe today. A `!may_commit` refusal (`shards/raft/groups.rs:237` `may_commit`) can come while this member still leads. Keep the tracker. A failed hand-out unclaims only what it handed out; a failed settle rolls the settle back (see "Ack, nack, dead letter"). Drop only when the term is over. |
| `write_held`, `queue/raft.rs:1534` `applied_kept` | fold dropped our entry | Safe: only after a seek or delete of the group, which voids its claims, or before the creation committed, when no claim was answered. |
| `seek`, `queue/raft.rs:1580` `write_all` | any write error | Unsafe today, same as `write_held`. On a refusal keep the tracker. On an unsettled write keep it too: the next operation's `ready` waits for the seek's outcome in this term, and `locked` drops the tracker if the seek applied, which voids the claims anyway. That needs the fold change below. |
| `seek`, `queue/raft.rs:1068` `seek` | a delete applied after the seek | Safe: the delete voids the claims. |
| `delete`, `queue/raft.rs:1166` `written` | always, even when the write failed | Unsafe on failure. Forget only once the delete applied; on a refusal or an unsettled write, keep the tracker as for a seek. |
| `locked`, `queue/raft.rs:1628` `locked` | new term, or the registry names another tracker | Safe only with the fold change below: `locked_with` keeps a tracker whose term is the one served and whose token the registry holds (`queue/raft.rs:788` `tracker`), and an applied seek or delete leaves the registry as it was. |
| `ShardGroups::apply`, `queue/table.rs:590` `apply` | a dropped entry carried our token | Safe: the fold-dropped case, seen through `locked`. |
| `ShardGroups::reset`, `raft/machine.rs:177` `reset`, `:1618` `reset` | open, snapshot install | A leader must not reset its live table mid-term. Open precedes leading, and openraft installs a snapshot (a purge snapshot, for a stream) only on a follower, so the trackers a reset forgets are of a term this member no longer leads, even before its deposition is handled. |
| `ShardGroups::end_term`, `queue/table.rs:627` `end_term` | `term_ended`, through `RaftGroups::step_down` | Safe: it forgets the trackers of the deposed term and earlier ones only, so a later term's, from leading again since, stay. An entry the deposed leader proposed can still commit under its successor. Once it applies, the table's token decides the answer (`queue/raft.rs:1553` `kept`), so a write that took effect is answered OK. A lapsed answer would tell the consumer the record comes back, and a settled record never does. A retried ack with nothing to write falls back to the table only after waiting for its term's last entry: if the term moved on before that wait, the first ack's entry may have been cut, and the retry is answered lapsed. |
| `step_down` from `term_ended`, `shards/raft.rs:2818` `step_down` | term over | Safe. |
| `saw_term`, `queue/raft.rs:1873` `saw_term` | trackers of an older term | Safe. |
| `evict_idle`, `queue/raft.rs:1851` `evict_idle` | idle | Safe: keeps any tracker with a standing claim. |

**The fold untracks on seek and delete.** `locked` keeps a tracker while its
term is the one served and the registry holds its token, and the registry is cleared only when the fold
drops an entry carrying that token (`queue/table.rs:590` `apply`). A seek or delete
that applies after an unsettled answer leaves it alone, so a kept tracker
would go on serving from the old cursor, and in `leader` mode nothing it
writes would be checked by the fold. So `ShardGroups::apply` untracks the
group whenever a `Seek` or `Delete` for it applies. The other fix, having
`locked` also require `table.group(g).cre == held.cre`, would wrongly drop
the tracker of a group not yet created, which has no table entry, and would
have to be repeated at every place that trusts the registry. In the fold,
the rule sits where the state changes and covers every reader of the
registry. `seek` re-tracks its new incarnation after its own write applies,
as it does today.

PR 4 made the unsafe rows safe. `propose_held` keeps the tracker on a
refusal; an ack decides its entries before it settles and settles only once
they are proposed, so a refused ack leaves the tracker as it was, while a
dead letter is on disk already and settles regardless. `seek` and `delete`
keep the tracker unless their write applied, and `ShardGroups::apply` untracks
a group when its seek or delete applies. A deposition clears the registry of
that term's trackers (`ShardGroups::end_term`). `evict_idle` also keeps a `leader`
group's tracker while it counts a delivery of an unsettled record, since a
first delivery's count exists only there.

`release` (`queue/raft.rs:1908` `release`) drops only a slot whose tracker is already
gone. The snapshot-build fold at `raft/machine.rs:1065` `reset` resets a private
`ShardGroups`, not the live one. Any new drop site needs the same review, and
the model's `KeepTrackerInTerm` knob covers all three unsafe rows.

The comment at `shards/raft.rs:2818-2821` `step_down` says which claims a
successor holds in each setting.

Across terms there is no such promise in `leader` mode. In `durable` mode a
record whose claim was answered is not handed to another consumer until the
claim lapses, in any term, because the next leader restores it.

### Dead letters across failover

`DeadLetter` and the `Advance` over it are written before any poll answers,
so a dead letter is never lost and never redelivered. A dead letter whose
advance did not commit before the leader changed is settled on hydrate
(`queue/raft.rs:1454` `dead`), unchanged. With `Attempts` entries a record that has been
retried keeps its count, so the bound is `FELIX_GROUP_MAX_ATTEMPTS + C` as
stated in "Leader change". The undercount affects only a record's first
delivery.

## Client-visible semantics

For a `leader` group on a Raft shard, after a leader change:

- Records claimed and not acknowledged are delivered again, possibly while
  their old holder still works on them.
- A record's `attempts` can be one lower than the deliveries it has had.
- `reclaim` returns nothing; extensions of old claims answer
  `group_claim_lapsed`.
- Acknowledged advances, dead letters, redrives and seeks are kept.
- A planned leadership transfer keeps claims and attempt counts. Group
  operations on the shard are refused as not-leader while it hands over,
  for at most the transfer's time bound.

A `durable` group behaves as every Raft group does today.

Within one leader's term both modes are the same: one holder per record while
its claim stands.

Poll latency for a `leader` group drops by one commit: one quorum append, an
fsync per copy under `on_commit`, and the apply wait.

## Wire and API

A new request, `group_configure { stream, shard, group, claims }`, answered
with the setting now in force. Like `group_delete` it names one shard; setting
every shard of a stream is one request per shard, which the Rust client's
`group_configure_stream` and `felixctl group configure` without `--shard` do.
It needs the same permission as
`group_seek`. It is part of the 0.8 baseline feature set
([#3362](https://github.com/GetFelix/felix/issues/3362)), so every 0.8 broker
serves it and there is no feature bit to negotiate. `group_describe` answers
`claims` too.

The default for a new group is negotiated: `FEATURE_LEADER_CLAIMS` (`0x200` in
the extended word) is offered by a client whose new groups should be `leader`,
and advertised by a broker that gives them that. The Rust client offers it, and
so do the bindings built on it. It stays out of the baseline so that a client
without it is still let in and keeps `durable` groups (see "The setting").

`felixctl group configure --claims durable|leader`, and the call in the Rust
client. The Python, TypeScript, C# and C clients follow in their own PRs.

New group ops are refused by a member that does not know them, which stops
that member: its apply fails the entry as invalid
(`felix-replication/src/raft/machine.rs:1386` `GroupEntry::decode`). Raft groups shipped only in 0.8 previews, so the new ops join the 0.8
baseline feature set (#3362) and get no fleet bit of their own. A cluster
mixing a 0.8 build with a `main` build from before these ops is not
supported, as for the rest of the baseline.

## Spec, simulation and history checks

**`FelixRaftGroups.tla`** gains claims. Today it abstracts them away and
assumes a claim is always acked or dead-lettered, which is why the durable
claim rule is unchecked. Added state: the tracker's standing claims, a
history of hand-outs as (record, term, claim id), a `Lapse` step that ends a
claim nondeterministically, `claim(o)` and `attempts(o)` entries, and a
`ClaimsDurable` constant for the group's setting.

New properties:

- `OneHolderPerTerm`: no record is handed out twice in one term while the
  first hand-out's claim stands.
- `DurableExclusive` (with `ClaimsDurable`): no record is handed out while an
  answered claim on it stands, in any term.
- `AttemptsKept`: a retried record's attempt count, as a new leader seeds
  it from the larger of its claim and its `attempts` entry, never goes down
  across terms or a mode switch. A seek or a redrive resets it and is
  excluded.
- `DeliveriesBounded`: since its last seek or redrive, a record is delivered
  at most `MaxAttempts + C` times, where `C` counts the unplanned leader
  changes while the committed table lacked the count of its latest
  delivery. Under `leader` that is a first delivery; under `durable` it
  never happens, so a durable hydrate that loses a count fails it.
- `RedriveDelivered`: an ack finishes a redrive only if a poll answered the
  record since the redrive.
- `NoSkip` stays as it is and must still hold: an answered ack's advance is
  never lost.

New knobs, each expected to fail: `KeepTrackerInTerm = FALSE` (a refused or
unsettled proposal from a poll, an extension, a seek or a delete drops the
tracker while the term lasts; `OneHolderPerTerm` fails),
`UntrackOnSeek = FALSE` with `KeepTrackerInTerm` (a seek or delete answered
unsettled applies later in the term while the tracker is kept, and the fold
leaves the registry alone; `NoSkip` or `OneHolderPerTerm` fails as the
tracker serves from the old cursor), `DurableAfterUnfence = FALSE` (a
transfer completes after the fence lapsed and its claims were held in
memory; `DeliveriesBounded` fails),
`SeedAttemptsFromClaims = FALSE` (a `leader` hydrate ignores table claims;
`AttemptsKept` fails after a switch from `durable`),
`ClaimBeforeAnswer = FALSE` with `ClaimsDurable` (`DurableExclusive` fails),
`DrainBeforeFlush = FALSE` (the leader flushes claims right after setting
the fence flag, without taking each slot lock, so a poll that passed
`locked` before the flag hands out a claim the flush missed;
`DeliveriesBounded` fails once the transfer completes),
`RollbackSettle = FALSE` (a refused ack leaves the record settled in the
tracker; the retry is answered with nothing written and
`AckedStaysSettled` fails at the next leader), `SeedFirstDeliveries =
FALSE` (a hydrate ignores a claim's count of 1; `DeliveriesBounded` fails
for a `durable` group), `RefuseStaleRedrive = FALSE` (a stale ack
finishes a redrive; `RedriveDelivered` fails), `CountOwnDeliveries =
FALSE` (a claim restored from a poll that gave up counts as a delivery
since the redrive; `RedriveDelivered` fails), and
`HandOverAttempts = FALSE` (the hand-over writes the standing claims only, so
a record whose claim lapsed before the fence goes out as attempt 1 again;
`DeliveriesBounded` fails, config `FelixRaftGroupsHandOver`, #3542). A
retried ack is modelled wherever refusals are. These run in Actions, not
locally.

**`FelixRaftSessions.tla`** names "a poll's claim" as a group commit. In
`leader` mode a poll is a read, covered by `FelixRaftReads`' read. The model
comment and `FelixRaftSessionsGroup.cfg` change so a poll is a read and only
acks, dead letters and durable claims are commits.

**`felix-sim`** runs no consumer groups. Add a group workload (poll, ack,
nack, extend) beside the publish workload, with the nemesis killing and
partitioning leaders, in both modes.

**The history checker** gets group rules, with a workload in
`felix-cluster/src/history/workload.rs`:

- G1, no loss: after a drain every acknowledged publish was delivered to the
  group, dead-lettered, or skipped by retention.
- G2, no regress: a record is not delivered again after its ack and every
  lower record's ack were answered, unless a seek or redrive came between.
- G3, one holder per term: two deliveries of one offset with overlapping
  claim windows carry different terms. The term comes from the broker, never
  from the nemesis timeline: a `group_poll` answer carries the term it was
  served in as an optional `term` field, which clients ignore and the
  history records with each delivery.
- G4 (`durable` groups only): no two deliveries of one offset have
  overlapping claim windows, allowing for the leader's clock slack.

## Interaction with #3359

#3359 makes a Raft entry a record batch with its own base offset and count,
so group entries stop using up stream offsets. Three consequences here:

- The poll still skips group records (`queue/raft.rs:480` `is_data`), but past
  the offset-rule marker they take no offset, so they add nothing to
  `skipped_before` (#3359).
- The new ops change the `GroupEntry` payload, not the segment format. If
  #3359 moves group entries out of segment records, the payload moves with
  them unchanged. Whichever lands second rebases on the other's layout block
  in `docs/storage-format.md`.
- With claims gone from the common case, the group entries left are one per
  ack that advances, so #3359's per-entry cost argument applies to acks.
  Batching advances is a possible follow-up, not part of this design.

## PR sequence

1. **Spec.** `FelixRaftGroups.tla` with claims, lapse, the setting, the new
   properties and failing knobs; `FelixRaftSessions.tla` comment and config.
   TLC in Actions. No code.
2. **Format.** `Configure` and `Attempts` ops, table version 4,
   round-trip and fold tests. Every group still writes
   claims, so no behaviour changes. Tests include the snapshot-build fold
   (`raft/machine.rs:965` `build_snapshot`): a snapshot built over `Configure` and `Attempts`
   entries decodes with the same `settings` and `attempts`. Docs:
   `storage-format.md` "Group records", `per-shard-raft.md` "Consumer
   groups".
3. **Wire and clients.** `group_configure` in the 0.8 baseline, `claims` on
   `group_describe`, felixctl, the Rust client. Until PR 4 every group still
   writes claims, so `durable` is what every group already gets and `leader`
   is accepted and recorded. Docs: `protocol.md` request,
   `reference/felixctl.md`, `clients/rust/groups-and-commits.md`. Then a KBL
   issue to configure its group `durable`, and the `built-on-felix/agents.md`
   line that says so. KBL's group is `durable` before the default flips.
4. **Leader-held claims, the default.** The poll and extend rules above, `Attempts` for
   retries, hydrate restoring attempts, the tracker kept on a refused proposal
   while the term lasts with a refused settle rolled back, a stale ack of a
   redriven record refused, a switch to `durable` that writes the standing
   leader-held claims and counts before its `Configure`, and the registry
   cleared on deposition. Unit tests in
   `queue/raft/tests.rs`: a leader-held claim is redelivered after a change of
   leader; attempts survive a change of leader; a refused proposal mid-term
   does not hand a standing claim out twice; a refused ack of a redriven
   record is not answered OK on retry (revert-checked); a stale ack of a
   redriven record is refused and the record delivered again (revert-checked). The existing
   durable-claim unit and cluster tests run on a group configured `durable`.
   A new cluster test for leader-held redelivery. Docs: `protocol.md`,
   `features/queues.md`, `architecture/semantics.md`, changelog fragment.
5. **History checker and sim.** The group workload and G1 to G4. Can run in
   parallel with 4.
6. **Hand-over on planned transfer.** Fence, drain, write claims and counts,
   close the term, transfer. Cluster test: a leadership transfer keeps a
   leader-held claim. In 0.8.

## Risks

- **The in-term drop.** The one way this design can break a guarantee it
  keeps is a tracker dropped mid-term while it holds claims. The drop
  sites above are the whole list on main today; any new one needs the same
  review. `OneHolderPerTerm` and G3 are the checks.
- **Concurrent processing after a crash.** Users who read "a record is held
  by one consumer at a time" as an absolute will be surprised. The queues
  page has to say plainly that it holds within one leader, and point at
  `durable`.
- **Attempts undercount.** Small and bounded, but a consumer that treats
  `attempts == 1` as "never seen" can be wrong after a failover. Documented.
- **Switching to `durable` under load.** The flush of standing claims is one
  entry per holder and is bounded by `FELIX_GROUP_MAX_IN_FLIGHT`.
- **Hand-over fence.** A flush that hangs holds the shard's group
  operations for its duration. The fence is bounded by the transfer's time
  bound; past it the transfer goes ahead and the unwritten claims are
  redelivered.
- **Mixed builds.** New op codes stop a member that predates them. Fine for
  a fresh 0.8 fleet; a rolling upgrade across the commit that adds them is
  not supported, as for the rest of the baseline.

## Not in scope

- **Lease reads for polls.** After this change a poll still pays a read-index
  round. openraft's `ReadPolicy::LeaseRead` would remove it at the cost of a
  clock assumption on the leader. Separate issue; the history checker rules
  above would catch a lease that is too long.
- **Batching advances.** One entry per advancing ack is unchanged.
- **Pruning settings.** The `settings` map grows by one entry per group name
  ever configured, with no bound but operator action. A delete keeps the
  setting on purpose, so a `durable` group deleted and polled again does not
  fall back to leader-held claims. A follow-up could drop the entry when a
  configure sets the default, which reads the same.

## Decisions

1. Claims are leader-held by default, with a per-group `durable` setting.
   KBL uses `durable`.
2. `Attempts` entries are written on redelivery, so across failover a record
   is delivered at most `FELIX_GROUP_MAX_ATTEMPTS + C` times before it is
   dead-lettered, `C` being the unplanned leader changes while its latest
   delivery was a first one (`DeliveriesBounded`).
3. The new group entries and `group_configure` join the 0.8 baseline feature
   set (#3362). No new fleet bit.
4. The `durable` setting (wire and felixctl, PR 3) lands before the default
   flips (PR 4).
5. The planned-transfer claim hand-over is in 0.8.
