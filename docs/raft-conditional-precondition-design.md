# Refusing a conditional publish before it is appended: design

Status: decided, not built. Tracks
[#3498](https://github.com/GetFelix/felix/issues/3498). Checked against
`ad0f52ff3` and the pinned openraft 0.10.2.

Decided: a conditional write on a Raft shard (`publish_if`, a `commit` with
`expected_offset`, a client's `trim_before`) is handed to openraft with
`WriteOption::expect_last_log_id` set to the log id that must be the leader's
last entry for the write to land at its expected offset. openraft compares that
under its own append, so a write that would miss is refused with nothing
appended, and no blank entry, offset, fsync or replication round is spent on
it. The append-time blank stays as a backstop that should never fire.

## What the code does today

A conditional write carries the offset its first record must land at:
`Command::expected`
(`crates/server/felix-replication/src/raft/types.rs:192` `expected`). Each
record of a batch of several also carries its place in the batch
(`crates/server/felix-replication/src/raft/types.rs:227` `cond`), which the
log stores as a `CondPiece` mark
(`crates/server/felix-replication/src/raft/codec.rs:163` `CondPiece`).

**Where the condition is checked.** Only where the leader's log appends the
entry, at its final place. The Raft log codec asks `blank_at`
(`crates/server/felix-storage/src/raft_log/codec.rs:143` `blank_at`), which
compares the entry's base offset with `expected` plus the record's place
(`crates/server/felix-replication/src/raft/types.rs:298` `blank_at`). Off
its offset, the entry is stored as a blank instead of the record. Followers
copy what the leader stored. Apply checks the same rule again in case a
command ever reaches it unstored
(`crates/server/felix-replication/src/raft/machine.rs:1373` `holds_record_at`).
Nothing is checked at propose time: the propose task hands the batch to
openraft with only `WriteOption::expect_leader`
(`crates/server/felix-replication/src/raft/propose.rs:1096` `WriteOption::expect_leader`).

The broker learns the outcome from where the batch landed. Once it is
committed, `finish` compares the first offset with `expected` and answers
`offset_mismatch` with the offset after the blank
(`crates/server/felix-broker/src/broker/publish/proposed.rs:845` `missed`,
`:906` `mismatch`). A conditional answer always waits for the commit, at
every ack level
(`crates/server/felix-broker/src/broker/publish/proposed.rs:262` `answer_early`).

**What a refusal costs.** One Raft entry per record, stored as a blank and
fsynced like any other; one offset per record, which readers skip as
`skipped_before`; a replication round to a majority; and the publisher waits
for that commit before it hears "no". Under contention, where several
writers race for the same tail, most conditional writes are refusals, so
this is most of the work.

**Why it is decided at the append.** The leader cannot predict the index an
entry will get: another publisher's entry, a membership entry or a new
leader's blank can land between the guess and the append.
`FelixRaftCondLeaderDecides.cfg` shows the guess keeping a record off its
offset (`docs/formal/README.md`, the `FelixRaftCond` rows). Any replacement
has to make its check at the append, with no gap.

A head trim already has a cheap pre-check against the broker's own tail
(`crates/server/felix-broker/src/broker/trim/proposed.rs:80` `tail`), but it
is racy and only filters obvious misses; the append decides.

## What openraft 0.10.2 offers

Read from the pinned source in the cargo registry
(`openraft-0.10.2/src/raft/message/write_option.rs`,
`src/core/raft_core.rs`, `src/raft/message/precondition.rs`).

**The check.** `WriteOption::expect_last_log_id(id)` (write_option.rs,
line 86) sets a precondition that the leader's last log id equals `id`
exactly. RaftCore handles a client write in this order (raft_core.rs,
lines 1973 to 1996 and 761 to 798):

1. If `expected_leader` is set and the committed leader id is different,
   every entry of the write is answered `ForwardToLeader`. Felix already
   sets this to the term the batch was admitted at.
2. If this node is not a leader with a valid lease, `ForwardToLeader`.
3. If the last log id is not `id`, every entry is answered
   `ClientWriteError::PreconditionFailed(LastLogIdMismatch { expected,
   actual })` and nothing is appended.
4. Otherwise the entries are appended at consecutive indexes.

All four steps run on RaftCore's single task with no await between them, so
nothing can be appended between the comparison and the append.

**What "last log id" means.** `state.last_log_id()`, which the leader moves
when it assigns ids, before the log I/O runs
(`src/engine/handler/leader_handler/mod.rs`, lines 99 to 101). So it counts
entries appended but not yet flushed or committed: exactly the index the
next write gets.

**Merging.** RaftCore merges consecutive client writes into one append, but
never one that carries an expected last log id (write_option.rs, line 186).
The comparison therefore always runs right before the write's own entries.
The precondition covers the whole write: if it fails, every entry of the
`write_many` call is refused.

**Leader change.** A write sent to a member that no longer leads the term
fails at step 1 or 2 with nothing appended. An entry that was appended and
is then lost in a leader change is answered `LogEntryDiscarded`, as today.
Raft never moves an entry to another index: it stays where it was appended
or is cut.

**A new leader's last entry is always its own.** A leader appends a blank in
its own term as it is established (`src/engine/handler/vote_handler/mod.rs`,
line 225), before it takes any write. So on a writable leader in term `T`,
the last entry is in term `T`, and "the last log id is `(T, i)`" is the same
statement as "the last index is `i`".

## The mapping from offsets to log ids

While an offset is its entry's index, as it is today and through
[#3359](https://github.com/GetFelix/felix/issues/3359)'s adapter step, a
write expecting offset `X`, admitted at term `T`, lands at `X` exactly when
the leader's last index is `X - 1`. The propose task sends it with:

```text
WriteOption::expect_leader(T).with_last_log_id(LogId(T, X - 1))
```

The term alone names the entry's leader because Felix declares openraft's
`leader_id_std`, whose committed leader id is just the term
(`crates/server/felix-replication/src/raft/types.rs:687` `leader_id_std`);
under `leader_id_adv` it would carry the leader's node id too.

By the previous section this is not an approximation: the precondition holds
if and only if the write would land at `X`. It cannot refuse a write that
would have landed at its offset, and it cannot admit one that would not.
The term is always known: every served route admits a conditional write at a
term (`services/felix-broker-service/src/shards/engine.rs:71` `raft_term`).
A write expecting `X = 0` has no `X - 1` to name, and a writable leader's
log is never empty (it holds at least its blank), so it is refused without
proposing, with the leader's tail.

Once offsets part from indexes (a re-form's gap, a snapshot's carried end,
an empty entry after the offset-rule marker taking no offset), `X - 1` is
no longer the entry before `X`. The propose task then finds it through the
leader's log (`crates/server/felix-replication/src/raft/propose.rs:1101` `expected_last`): when the
log's next offset is `X`, the expected id is the log's last entry. Past the
log's end it counts one offset for each entry openraft holds that the log
does not yet, which holds for the single-record entries a leader writes; a
wrong count only refuses the write, and the storage backstop still blanks a
record at the wrong offset. Below the log's end nothing can match.

A batch of `n` records is one `write_many` call whose first entry needs last
index `X - 1`. All `n` land at `X .. X + n - 1` or none is appended.

## Several proposals in flight

**The propose queue.** One task per group hands every stream write to
openraft in queue order, and drains several queued batches into one
`write_many` call (`crates/server/felix-replication/src/raft/propose.rs:817` `drain`,
`:688` `run`). It does not wait for one call to be answered before
the next; openraft takes calls in the order they are sent. Because RaftCore
compares at its own append, a conditional write sees every write the task
sent before it, answered or not. This is the same order the blank rule sees
today.

**A conditional write is drained alone.** The precondition decides the whole
call, so it must not share one. `drain` stops before a conditional proposal
and the task sends it as its own call, then resumes draining. Merged after a
plain batch, the comparison would be made before the plain batch's entries
and keep the record one index past its offset; merged before one, a
mismatch would refuse the plain batch too. The first is a safety bug the
backstop would catch; the second is a needless `NotAppended` for an
unrelated publisher. Both get a test and the first a broken model.

**Two writes expecting the same offset.** Each is its own call with the same
precondition. RaftCore handles them one after the other: the first matches
and appends at `X`, which moves the last log id, so the second fails with
`actual = (T, X)`. Exactly one lands.

**The commit hold and the replay ring.** A refused write never had an
offset, and the existing paths would treat it wrongly in two places, so both
change:

- `settled` sends only `NotAppended` to `ProposalFailed::refused`
  (`crates/server/felix-replication/src/raft/deliver.rs:835` `NotAppended`).
  An `OffsetMismatch` with no written end would fall to `unwritten` and be
  answered after its turn, behind earlier batches. It gets its own arm next
  to `NotAppended`, so it is answered before its turn
  (`crates/server/felix-broker/src/broker/publish/proposed.rs:829` `refuse`).
- `finish` holds every failed batch as a gap
  (`crates/server/felix-broker/src/broker/publish/proposed.rs:908` `gap`),
  and releasing a gap restarts the replay ring
  (`crates/server/felix-broker/src/broker/publish/completion.rs:736` `restart_ring`,
  `crates/server/felix-broker/src/stream/state.rs:330` `clear`). A gap is
  for an unknown outcome. Today a mismatch is held as a blank, which keeps
  the ring
  (`crates/server/felix-broker/src/stream/committed.rs:460` `blank`). Held
  as a gap, every refused `publish_if` among writers racing for one tail
  would empty the ring and send every resuming reader to the log.

So a known refusal gets a held kind of its own, `HeldBatch::refused`: it
holds no record and no offset, its release does nothing (the ring stays and
the stream's next offset does not move), and `finish` picks it for a failed
batch whose error is a known refusal with no written end. It still takes its
turn, so the settle order is unchanged, but it was answered before the turn
and nothing waits on it. Group commit and fsync batching see one less entry.

**What isolating costs.** A conditional write never shares a `write_many`
call, so where most writes are conditional each one is its own RaftCore
message, its own leader append and its own segment write, where today
several queued batches share one. The fsync is still shared: the Raft log's
flush task takes every append queued while a flush runs and answers them
all from one flush of the newest
(`crates/server/felix-storage/src/raft_log/flush_queue.rs:134` `recv_many`,
and `crates/server/felix-storage/src/disk_log/sync.rs`, "Group commit").
The per-call and per-append work is the cost; whether the refusals saved
outweigh it is not known until it is measured. No perf cell publishes
conditionally today (`felix-loadgen` has no conditional mode), so PR 2 adds
one and reports a paired A/B before claiming anything.

**Telling the outcomes apart.** Today an openraft error other than
`ForwardToLeader` is read as a discarded entry, an unknown outcome
(`crates/server/felix-replication/src/raft/propose.rs:1377` `DISCARDED`).
`PreconditionFailed` gets its own arm before that one and becomes a known
refusal. The client then sees three distinct answers, all already on the
wire:

| What happened | Engine error | Client sees | Safe to resend as is |
| --- | --- | --- | --- |
| last log id not `(T, X - 1)` | `OffsetMismatch { tail }` | `publish_refused`, `offset_mismatch` with `tail` | no: re-read, then write at `tail` |
| not leading `T`, or lease lapsed | `NotAppended` | `shard_unavailable` / `not_ready` | yes |
| refused, but `actual` did not commit before the deadline | `NotAppended` | `shard_unavailable` | yes |
| appended, then lost or timed out | `LeadershipLost`, `TimedOut` | `unacknowledged` | no: read at `X` to learn |

**When the refusal is answered.** `actual` can be an uncommitted entry that a
later leader cuts. Answered at once, the client would be told "the tail is
not `X`" on the strength of an entry that never commits, which today's
answer, given after the commit, never says. The design answers
`offset_mismatch` only once this member has committed up to `actual.index`
in term `T`, with `tail = actual.index + 1`. If it stops leading `T` first,
the answer is `NotAppended`, which is still true: nothing was written. The
refused publisher waits for the entries ahead of it to commit, as it does
today, but for no entry of its own.

The wait can also end in neither outcome: a leader cut off from its
majority keeps term `T` and never commits `actual`. The publish's deadline
(`answer_within`,
`crates/server/felix-replication/src/raft/deliver.rs:236` `answer_within`)
would then answer `TimedOut`, which the client reads as "maybe appended",
and that is false for a write RaftCore refused. So the engine marks the
batch refused the moment RaftCore refuses it, and a deadline that fires
while the batch is marked answers `NotAppended` instead of `TimedOut`. A
refusal is therefore always answered with a known outcome: `offset_mismatch`
or `NotAppended`, both of which say nothing was written, and never
"unknown".

```mermaid
sequenceDiagram
    participant A as Writer A
    participant B as Writer B
    participant P as Propose task
    participant R as RaftCore (leader, term 4)
    A->>P: publish_if at 12
    B->>P: publish_if at 12
    P->>R: write A, expect last (4, 11)
    P->>R: write B, expect last (4, 11)
    Note over R: last is (4, 11): append A at 12
    Note over R: last is (4, 12): refuse B, nothing appended
    R-->>P: B: LastLogIdMismatch, actual (4, 12)
    Note over P: wait until 12 is committed in term 4
    P-->>B: offset_mismatch, tail 13
    R-->>P: A: committed at 12
    P-->>A: publish_ok at 12
```

## Once offsets leave indexes (#3359)

`docs/raft-batch-entries-design.md` separates offsets from indexes. Through
its step 3 (the adapter) every entry still advances the offset by at least
one, so offset equals index and the mapping above is exact. The adapter moves
"a conditional's comparison" to offset-typed calls; with this design that
comparison is one function, the offset-to-expected-log-id mapping, so the
adapter changes one call site.

From step 4, entries with no record (blanks, membership, group writes, trims,
refused conditionals) take no offset. "Next offset is `X`" then no longer
pins one log id: any such entry appended after the last data entry moves the
last log id and leaves the next offset at `X`. A log-id precondition becomes
stricter than the condition and refuses some writes that would have landed.
It can still never admit one that misses, because from step 4 every member
decides a conditional from its own derived base offset (#3359, "Every member
decides a conditional batch from its own derived base"). That decision
replaces `blank_at` as the authority, and the precondition is a filter in
front of it.

The step-4 mapping:

1. Expect `L`, the leader's last log id as its log last wrote it, if that
   entry's next offset is `X`. If the log's written tail is already past `X`,
   refuse without proposing.
2. On `LastLogIdMismatch { actual }`, wait until the leader's own log has
   written `actual` (leader-local, no quorum), and read its next offset `Y`
   from the derived bases. If `Y` is not `X`, refuse with `tail = Y` (after
   the commit wait above). If `Y` is `X`, only entries with no offset came
   in between: send again expecting `actual`.
3. After two such resends, send with no log-id precondition and let the
   derived-base decision settle it at the cost of one count-0 entry.

Each resend needs a fresh count-0 entry to land in a gap of microseconds, so
the bound is rarely reached. The bound keeps a stream with heavy consumer
group traffic from starving a conditional writer.

**A batch is kept as one run.** Once a missed piece takes no offset, the
per-piece offset check alone can keep part of a batch: a first piece that
misses by one takes nothing, so the second sits at `expected + 1` and would
be kept. So a piece past the first is kept only when the entry right below
it is the kept piece before it in the same batch; once one piece misses,
the rest miss too (`Command::misses_its_run`, the codec's `blank_at`). Below
the offset-rule marker this changes no outcome, because a missed piece
takes an offset there and no later piece of its batch can land on its own.
TLA: `FelixRaftCond` with `PieceRule = "run"`. Test:
`raft::tests::offset_rule::a_conditional_batch_past_the_marker_is_kept_as_one_run`.

**What is built.** Mapping step 1: `propose::expected_last` reads the
leader's log, so the precondition compares the offset the log ends at,
never an index derived from the offset. Steps 2 and 3 (resending past
count-0 entries) are not built: after the marker a conditional that races a
blank is refused with `offset_mismatch` and the writer retries.

**Order.** This design should land before #3359's adapter. It touches no
bytes on disk, the adapter is still unbuilt (only its models are on main),
and it removes the "a refused publish takes an offset" behaviour that step 4
would otherwise carry through the adapter. The step-4 mapping belongs in
step 4's PR, which already changes how a conditional is decided.

## Safety

**Can a `publish_ok` go out for a condition that did not hold?** No. A kept
record still has to commit, and `finish` still compares the committed first
offset with `expected` before it answers ok
(`crates/server/felix-broker/src/broker/publish/proposed.rs:845` `missed`).
That check does not change. Behind it, the leader's append keeps `blank_at`,
so even a precondition that matched wrongly would store a blank, not a
record off its offset. Three independent checks would have to fail.

**Can an acknowledged record be lost or duplicated?** No new way. The
precondition only stops a write before it is appended; it changes nothing
about what is appended, flushed, replicated or committed, so every ack level
and fsync mode keeps its current guarantee. A refused write was never in any
log, and a batch is never proposed twice
(`crates/server/felix-replication/src/raft/propose.rs:468` `split`), so it cannot
surface later under another leader.

**Leader change mid-proposal.** Sent to a member that has lost term `T`, the
write fails `expect_leader` with nothing appended: `NotAppended`, retry.
Appended and then cut, it is answered unknown, as today. Appended and kept,
it is at `X` on every member, because Raft never moves an entry.

**Client retry after an unknown outcome.** A conditional write cannot be an
idempotent producer's (`crates/server/felix-replication/src/raft/propose.rs:473` `producer`
refuses the shape), so there is no producer table to consult. A client that
resends the same `publish_if` at `X` after an unknown outcome is refused if
the first landed, so the record is never written twice. The client reads at
`X` to learn which happened, as `docs/protocol.md` already tells it to.

**What weakens.** Nothing in what is written. The one semantic change is
what a refusal costs the log: nothing instead of a blank. A client that
computed its next expected offset from an `offset_mismatch` tail keeps
working, since the tail it is given is still the next offset.

## The TLA model

`docs/formal/FelixRaftCond.tla` covers conditional publishes. It has two
rules today: every member decides at the entry's index (the code), and the
leader decides from a guess (`LeaderDecides`, a broken twin). Add a third:

- **Action `AppendIf(i)`**: the head of leader `i`'s queue is client `c`'s
  conditional batch. If `Len(log[i]) = Expected[c] - 1` and
  `LastTerm(i) = term[i]`, append its pieces at once, kept. Otherwise drop
  it from the queue, append nothing, and record `refusedAt[c] = Len(log[i])`.
  Plain entries, membership entries and new leaders' blanks interleave as
  now. The queue models Felix's propose queue; the check models RaftCore's.
- **Answer for a refusal**: "mismatch" only once `commit[i] >= refusedAt[c]`
  with `i` still leading the term it refused in.
- **Invariant `RefusedNeverAppended`**: a refused client has no entry in any
  member's log, at any time.
- **Invariant `MismatchCommitted`**: a "mismatch" answer implies that the
  refusing member's commit index had reached `refusedAt[c]` while it still
  led the term it refused in. The answer records the answering member's
  commit index and term when it is given (`answer[c].commit`,
  `answer[c].term`, beside `refusedTerm[c]`), so the invariant reads
  `answer[c].r = "mismatch" => answer[c].commit >= refusedAt[c] /\
  answer[c].term = refusedTerm[c]`.

The existing `CondKeptAtExpected`, `OneKeptPerOffset`, `MembersAgree` and
`AnswersHold` must still pass with the new rule and with the backstop off.
Two broken twins:

- `FelixRaftCondPreconditionMerged.cfg`: the precondition is checked before
  a plain entry merged ahead of the conditional one. Violates
  `CondKeptAtExpected` with the backstop off.
- `FelixRaftCondPreconditionEarlyAnswer.cfg`: "mismatch" is answered at the
  refusal. Violates `MismatchCommitted` in a few steps, with no leader
  change: the leader appends a plain entry at `Expected[c]` (`TakePlain`),
  `c` is refused before that entry commits, so `refusedAt[c] = Expected[c]`
  while `commit[i] < Expected[c]`, and the early answer records
  `answer[c].commit < refusedAt[c]`. PR 1 confirms it with TLC.

`FelixRaftCondBatch` gets the same rule for batches. Its cut rules
(`WholeBatchesOnly`, `ReadsStable`) are unchanged: a leader change can still
commit a prefix of a kept batch.

## Wire and client

No wire change. A refusal is `publish_refused` with `offset_mismatch` and
`tail`, the frame every client already handles, mapped from
`CommitError::OffsetMismatch`
(`crates/server/felix-replication/src/engine.rs:45` `OffsetMismatch`,
`services/felix-broker-service/src/serving/commit_ops.rs:159` `OffsetMismatch`).
No fleet setting is needed: the precondition is the leader's own business,
and what reaches disk and followers is a plain record, as before.

What a client can observe: on a Raft shard a refused `publish_if` or
conditional `commit` no longer consumes offsets, so the
`tail` after a refusal is lower by the batch's record count than it would be
today. `docs/protocol.md` ("PublishIf" and the conditional `commit`) and
`docs/per-shard-raft.md` ("Conditional publishes") drop the "consumes one
offset per record" sentences.

## Pull request sequence

1. **Model.** `AppendIf`, the refusal answer, `RefusedNeverAppended`,
   `MismatchCommitted`, the two broken twins, and a `FelixRaftCondBatch`
   config with the rule, run in Actions, with rows in `docs/formal/README.md`.
2. **Code**, in `felix-replication` with a broker-side test:
   - `drain` isolates a conditional proposal; `write` takes the expected
     last log id; `write_outcome` maps `LastLogIdMismatch` to a known
     refusal; the refused path waits for the commit of `actual`.
   - `blank_at` stays. A blank stored by it for a precondition-guarded entry
     logs an error and counts it in a metric that tests assert is zero.
   - A conditional mode in `felix-loadgen` and a conditional-heavy cell
     (several writers racing for one shard's tail, RF 3), with a paired A/B
     against main on the same runner: throughput, p99 and fsyncs per
     acknowledged write.
   - Docs: `docs/per-shard-raft.md`, `docs/protocol.md`, a changelog
     fragment.
3. **Step 4 of #3359** carries the offset mapping and its resend rule.

Tests, each written first and seen failing without the change:

- `a_refused_conditional_publish_appends_nothing`: the leader's last index
  is unchanged and no blank is stored; fails today, where a blank is.
- `of_two_conditional_publishes_naming_one_offset_one_lands_and_one_appends_nothing`.
- `a_plain_batch_queued_behind_a_conditional_one_is_not_refused_with_it`:
  fails with the precondition but without the drain change.
- `a_conditional_publish_queued_behind_a_plain_batch_still_lands_at_its_offset`:
  fails with the precondition but without the drain change, backstop off.
- `a_membership_entry_before_a_conditional_publish_refuses_it_without_a_blank`.
- `a_conditional_publish_at_a_lost_term_is_not_appended`: answered
  `NotAppended`, not `OffsetMismatch`.
- `a_mismatch_waits_for_the_entry_that_caused_it_to_commit`: with the
  followers paused, no answer; after a leader change that cuts it,
  `NotAppended`.
- `a_refused_conditional_publish_holds_up_no_later_publish`, in
  `felix-broker`.
- `a_refused_conditional_publish_keeps_the_replay_ring`, in `felix-broker`:
  after a refusal, a reader resuming below the tail is served from the ring,
  not the log. Fails if the refusal is held as a gap.
- `a_refused_publish_whose_tail_never_commits_is_answered_not_appended`:
  with the followers cut off so `actual` never commits, the answer at the
  deadline is `NotAppended`, never `TimedOut`.

Tests that change: those that blank an entry through the propose path
(`a_conditional_publish_off_its_offset_is_a_blank_on_every_member`,
`a_blanked_batch_of_three_is_skipped_by_the_next_record`) drive the blank
with a raw `client_write` instead, so they keep covering the backstop and
the readers that skip blanks.

**What gets deleted.** Little, and on purpose. `CondPiece` stays: it guards
a batch against a leader change that commits only its prefix, which has
nothing to do with the condition, and it goes with #3359's step 8 once a
batch is one entry. `blank_at` and the apply-time recheck stay as the
backstop until #3359's step 4 replaces them with the derived-base decision.
What goes are the documented costs: a refused conditional write takes no
offset, entry, fsync or round.

## Alternatives

- **Keep the blank (today).** Correct, and pays an entry, an offset and a
  quorum round per refusal. This design keeps it as the backstop.
- **A broker-side tail check before proposing**, as a head trim does. Free,
  but its view of the tail lags the leader's appends, so it refuses correct
  writes and admits stale ones, and the append must still decide. Useful at
  most as a filter, and the precondition is a better one.
- **Decide in the propose task from a predicted index.**
  `FelixRaftCondLeaderDecides.cfg` breaks it with a membership entry.
- **Wait for earlier writes to apply, then expect the applied last log id**
  (the pattern in openraft's own docs). Correct, but every conditional write
  waits a full commit before it is even proposed.
- **Only #3359's derived-base decision.** After step 4 a refusal takes no
  offset, but still an entry, an fsync and a round, and the answer waits for
  the commit.

## Decisions

1. **A mismatch is answered after `actual` commits.** A mismatch is then
   never caused by an entry that is later cut, as today on Raft; answering
   at once would save a round but could report a tail that never commits.
2. **`blank_at` stays until #3359 step 4**, with a counter that must stay
   zero. It costs one comparison per append and keeps a second check behind
   the precondition.
3. **This lands before #3359's adapter.** It touches no bytes on disk and
   leaves the adapter one conversion to make (see "Order").
4. **After step 4, two resends, then the derived-base decision.** It keeps
   heavy consumer group traffic from starving a conditional writer; the
   bound is revisited with a count of how often a count-0 entry intervenes.
5. **Answering a kept conditional publish early on a `Leader` stream is not
   in this change.** It needs its own model check and measurement; tracked
   in [#3517](https://github.com/GetFelix/felix/issues/3517).
