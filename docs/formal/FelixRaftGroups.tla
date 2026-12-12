--------------------------- MODULE FelixRaftGroups ---------------------------
(***************************************************************************)
(* A consumer group's state on a Raft stream shard.                        *)
(*                                                                         *)
(* Group writes are entries in the stream's own Raft log, and every member *)
(* folds the committed ones, in order, into the same group table: the      *)
(* cursor, the dead letters, the redriven records and the acks above a    *)
(* gap. The leader serves the group from an in-memory tracker of claims    *)
(* hydrated from that table. One group, records 1..N; the other groups of  *)
(* the shard appear only through their deletes, since the delete           *)
(* watermark is shard-wide.                                                *)
(*                                                                         *)
(* `log` is every committed entry; `tail` is the leader's uncommitted      *)
(* entries. A change of leader commits a prefix of the tail and drops the  *)
(* rest. `pend` is what the leader's trackers have decided to propose and  *)
(* not yet appended: an acknowledgement updates the tracker first and      *)
(* proposes after, so a proposal can land after a seek or a delete that    *)
(* was placed later. A change of leader drops `pend`, since a proposal is  *)
(* bound to the term it was routed in.                                     *)
(*                                                                         *)
(* Entries:                                                                *)
(*                                                                         *)
(*   advance(to)  -- the tracker closed a run; the cursor moves to `to`    *)
(*   ack(o)       -- `o` was acknowledged above a gap                      *)
(*   dead(o)      -- `o` ran out of attempts and is a dead letter          *)
(*   redrive(o)   -- a dead letter is put back; it is owed again           *)
(*   finish(o)    -- a redriven record was acknowledged                    *)
(*   seek(to)     -- the cursor is set, backwards or forwards              *)
(*   delete       -- the group and its dead letters are gone               *)
(*   fdelete      -- another group of the shard is deleted                 *)
(*   claim(cs)    -- records held, with their attempt counts               *)
(*   attempts(cs) -- attempt counts of records delivered again             *)
(*   configure(d) -- the group's claims setting: durable or leader         *)
(*                                                                         *)
(* A live group has a creation token `cre`: the term and index of the     *)
(* seek that created or last reset it, or, for a group created by its     *)
(* first acknowledgement or dead letter, the term its tracker was made in  *)
(* and the index it hydrated at (a tracker cannot know the index its first *)
(* entry will land at). The term keeps a seek dropped at a change of       *)
(* leader apart from a later seek placed at the same index. Every          *)
(* tracker-driven entry carries the `cre` of the group its tracker serves. *)
(* The shard keeps `lastDel`, the index of its latest delete of any group, *)
(* and keeps nothing per deleted name. Apply drops an entry whose `cre`    *)
(* differs from the live group's, or that names an absent group with a     *)
(* `cre` below `lastDel`. Within that, the cursor only moves forward. A    *)
(* delete of another group therefore leaves a live group's tracker alone.  *)
(*                                                                         *)
(* A group with nothing committed whose tracker hydrated before another    *)
(* group's delete has its entries dropped by that watermark. When the      *)
(* leader applies a dropped entry carrying its own tracker's `cre`, it     *)
(* drops the tracker (keeping only whether it handed anything out), and    *)
(* the next poll hydrates a fresh one from the table, past the delete.     *)
(* What the dropped entries settled is delivered again.                    *)
(*                                                                         *)
(* The leader decides from its applied table, never from its own entries   *)
(* in flight. So a hydrate, a redrive and a seek wait until the leader has *)
(* applied its own last proposed entry; after a change of leader that also *)
(* covers everything committed before the term.                            *)
(*                                                                         *)
(* A seek with if_new moves only a group that does not exist. The leader   *)
(* decides that under the shard lock from the table and its tracker: a     *)
(* group with nothing committed but records handed out exists.             *)
(*                                                                         *)
(* An acknowledgement is answered once every entry it proposed, and every *)
(* entry the leader decided before it, has committed and applied: the      *)
(* advance it closed, the finish of a redriven record, or the ack of a     *)
(* record above a gap. A new leader's tracker takes the table's acks       *)
(* above the cursor as settled, as it does its dead letters there.         *)
(*                                                                         *)
(* Claims (with `Claims`, docs/group-claims-design.md). A hand-out is a    *)
(* claim with a visibility lease. The group's setting says how it is held. *)
(* `leader`: the claim is the tracker's memory; only a redelivery writes, *)
(* an attempts entry for its count. `durable`: every hand-out writes a     *)
(* claim entry. Either way the poll is answered once its entries and the   *)
(* incarnation's creation advance have applied. A new leader restores     *)
(* every table claim for a full lease from its takeover and seeds each     *)
(* record's count from the table. A claim lapses; a record at its attempt  *)
(* bound is dead-lettered instead of handed out. A planned transfer fences *)
(* the group, waits for the polls in flight, writes the standing claims    *)
(* and the counts of records it delivered and no longer holds (#3542), and *)
(* asks for the transfer; if the term outlives an election timeout it      *)
(* unfences and serves as `durable`. A switch to `durable` first writes    *)
(* the same claims and counts, and a switch holds the group's slot until   *)
(* its configure applies. A refused proposal keeps the tracker and gives   *)
(* back the attempt; a refused ack undoes its settle; a seek or a delete   *)
(* answered unsettled keeps the tracker too, and apply drops it when the   *)
(* seek or delete lands. A delivered record can be acked while unsettled,  *)
(* late or not, but a redriven one only once this tracker handed it out   *)
(* since the redrive: a claim a new leader restores may be from a poll     *)
(* that gave up after its entry was appended, so nobody was told.          *)
(* A claim or a count never creates a group, and is kept only while its    *)
(* record is in play, as the code's fold does.                             *)
(*                                                                         *)
(* `held` is what consumers were told: per record, its claims in the order *)
(* their leases started. Every lease is equally long and runs from the     *)
(* leader's hand-out, so a record's claims lapse in that order, and a      *)
(* restored claim starts at the takeover. The tracker holds a record while *)
(* a claim of this term on it stands. A seek or a delete voids claims     *)
(* when it applies.                                                        *)
(*                                                                         *)
(* What is checked:                                                        *)
(*                                                                         *)
(*   NoSkip           -- every record between where the group started (or *)
(*                       was last seeked to) and its cursor is a dead      *)
(*                       letter, redriven, or was acknowledged to a        *)
(*                       tracker of this incarnation of the group.         *)
(*   RedrivenOwed     -- the leader's tracker owes, holds or is finishing  *)
(*                       every redriven record in the table, so a redrive  *)
(*                       is delivered again.                               *)
(*   IfNewKeepsServed -- an if_new seek is never placed while the group    *)
(*                       has handed out records in this term.              *)
(*   TrackerHeard     -- no committed entry carrying the leader's current  *)
(*                       tracker's `cre` was dropped, so a tracker never   *)
(*                       serves on after the table threw its writes away   *)
(*                       (with NoSkip, the model shows only that a dropped *)
(*                       dead letter's record is never passed over).       *)
(*   AckedStaysSettled -- no record whose acknowledgement was answered is  *)
(*                       handed out again by a tracker of the same         *)
(*                       incarnation of the group, in any term.            *)
(*   OneHolderPerTerm -- no record is answered to two consumers in one     *)
(*                       term while both claims stand, in either setting.  *)
(*   DurableExclusive -- no record is handed out while a claim on it that  *)
(*                       was answered under `durable` stands, in any term. *)
(*   AttemptsKept     -- a record whose latest delivery was a retry is     *)
(*                       counted at least that high by the leader's        *)
(*                       tracker of the same incarnation, across terms and *)
(*                       switches.                                         *)
(*   DeliveriesBounded -- since its last seek, redrive or settle, a record *)
(*                       is delivered at most MaxAttempts + C times, C     *)
(*                       being the unplanned changes of leader while the   *)
(*                       committed table lacked its latest count: under    *)
(*                       `leader` only a first delivery, under `durable`   *)
(*                       never.                                            *)
(*   RedriveDelivered -- no ack finishes a redrive unless the record was   *)
(*                       delivered since the redrive: a poll answered it.  *)
(* NeverSecondRound is a witness, violated once a redriven record's next  *)
(* round writes its count, so a configuration shows it reaches that.      *)
(*                                                                         *)
(* Each knob removes one rule:                                             *)
(*                                                                         *)
(*   CreationCheck = FALSE      -- apply ignores `cre`: a late advance     *)
(*                                 from before a seek or a delete still    *)
(*                                 moves or recreates the group.           *)
(*   DeleteWatermark = FALSE    -- an entry naming an absent group is      *)
(*                                 never dropped, so a late advance        *)
(*                                 recreates a deleted group.              *)
(*   StaleByHyd = TRUE          -- the earlier rule instead: apply drops   *)
(*                                 any entry whose tracker hydrated before *)
(*                                 the group's last seek or the shard's    *)
(*                                 last delete, so deleting another group  *)
(*                                 silences a live group's tracker.        *)
(*   RefreshOnDrop = FALSE      -- the leader keeps a tracker whose        *)
(*                                 entries apply drops, so a group with    *)
(*                                 nothing committed is silenced for the   *)
(*                                 rest of the term.                       *)
(*   IfNewChecksTracker = FALSE -- if_new looks at the table only.         *)
(*   TermBoundTrackers = FALSE  -- a member keeps its tracker across terms *)
(*                                 and serves from it when it leads again. *)
(*   HydrateFromApplied = FALSE -- the leader's table is whatever prefix   *)
(*                                 of the committed log it has applied,    *)
(*                                 not all of it.                          *)
(*   WaitOwnProposals = FALSE   -- hydrate and user operations do not wait *)
(*                                 for the leader's own entries in flight. *)
(*   DeadBeforeAdvance = FALSE  -- a dead letter is proposed like an       *)
(*                                 advance, in any order with it.          *)
(*   KeepRedriven = FALSE       -- a redrive deletes the dead letter and   *)
(*                                 the record is owed only in memory.      *)
(*   DurableAckAhead = FALSE    -- an ack above a gap is kept in the       *)
(*                                 leader's tracker only and answered at   *)
(*                                 once, so the next leader hands it out   *)
(*                                 again.                                  *)
(*   KeepTrackerInTerm = FALSE  -- a refused proposal, or a seek or delete *)
(*                                 answered unsettled, drops the tracker   *)
(*                                 while the term lasts.                   *)
(*   UntrackOnSeek = FALSE      -- a seek or delete that lands after an    *)
(*                                 unsettled answer leaves the tracker     *)
(*                                 serving from the old incarnation.       *)
(*   ClaimBeforeAnswer = FALSE  -- a `durable` poll is answered before its *)
(*                                 claim entry applies.                    *)
(*   SeedAttemptsFromClaims = FALSE -- a `leader` hydrate takes counts     *)
(*                                 from attempts entries only, not from    *)
(*                                 the claims a `durable` time left.       *)
(*   DrainBeforeFlush = FALSE   -- the hand-over writes the claims without *)
(*                                 waiting for the polls in flight.        *)
(*   DurableAfterUnfence = FALSE -- after the fence times out the leader   *)
(*                                 serves as `leader` again.               *)
(*   HandOverAttempts = FALSE   -- the hand-over writes the standing       *)
(*                                 claims only, not the counts of records  *)
(*                                 it delivered and no longer holds.       *)
(*   SwitchAttempts = FALSE     -- a switch to `durable` likewise writes   *)
(*                                 the standing claims only.               *)
(*   RollbackSettle = FALSE     -- a refused ack leaves the tracker        *)
(*                                 settled with nothing durable.           *)
(*   SeedFirstDeliveries = FALSE -- a hydrate ignores a claim's count of  *)
(*                                 1, so a durable first delivery is lost. *)
(*   RefuseStaleRedrive = FALSE -- an ack of a redriven record that was    *)
(*                                 not delivered since its redrive         *)
(*                                 finishes it.                            *)
(*   CountOwnDeliveries = FALSE -- a redriven record counts as delivered   *)
(*                                 when the tracker holds a claim or a     *)
(*                                 count for it, even one restored from    *)
(*                                 the table that no consumer was told of. *)
(*   AckRefusesDead = FALSE     -- an ack of a listed dead letter is       *)
(*                                 answered OK with nothing written, so a  *)
(*                                 redrive hands it out again.             *)
(*                                                                         *)
(* Abstracted: elections and replication (a change of leader is one step), *)
(* the group marks' place in the stream's offsets (skipping them proposes  *)
(* nothing, so they do not appear here; that skipping never proposes, and  *)
(* the bound on re-skipping, are tested in code), discard, snapshots and   *)
(* purge. Without `Claims` a claim is acknowledged or dead-lettered and    *)
(* never lapses, and attempt counts are left out. With it, extensions,     *)
(* nacks and reclaim are left out: a nack ends a claim early like a lapse, *)
(* and an extension restarts a lease without changing whose it is. Every   *)
(* member holds the committed log, so any member can lead.                 *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Members,
    N,               \* records 1..N
    SeekTo,          \* where a seek may move the cursor
    MaxChanges,      \* changes of leader, planned or not
    MaxLog,          \* entries written, committed or not
    UserOps,         \* which of redrive, seek, delete, fdelete run
    Claims,          \* claims lapse, carry counts and follow the setting
    ClaimsDurable,   \* the group's setting at the start
    MaxAttempts,     \* deliveries before a record is dead-lettered
    MaxRefusals,     \* refused proposals and unsettled seeks or deletes
    MaxAckRetries,   \* acks a tracker takes again after taking them once
    MaxSwitches,     \* changes of the setting
    MaxTransfers,    \* planned leadership transfers
    CreationCheck,
    DeleteWatermark,
    IfNewChecksTracker,
    TermBoundTrackers,
    HydrateFromApplied,
    WaitOwnProposals,
    StaleByHyd,
    RefreshOnDrop,
    DeadBeforeAdvance,
    KeepRedriven,
    DurableAckAhead,
    KeepTrackerInTerm,
    UntrackOnSeek,
    ClaimBeforeAnswer,
    SeedAttemptsFromClaims,
    DrainBeforeFlush,
    DurableAfterUnfence,
    HandOverAttempts,
    SwitchAttempts,
    RollbackSettle,
    SeedFirstDeliveries,
    RefuseStaleRedrive,
    AckRefusesDead,
    CountOwnDeliveries,
    MaxGiveUps       \* polls that give up after appending their entries

ASSUME
    /\ N \in Nat /\ N > 0 /\ MaxChanges \in Nat /\ MaxLog \in Nat
    /\ SeekTo \subseteq 1..(N + 1)
    /\ UserOps \subseteq {"redrive", "seek", "delete", "fdelete"}
    /\ CreationCheck \in BOOLEAN /\ DeleteWatermark \in BOOLEAN
    /\ IfNewChecksTracker \in BOOLEAN /\ TermBoundTrackers \in BOOLEAN
    /\ HydrateFromApplied \in BOOLEAN /\ KeepRedriven \in BOOLEAN
    /\ WaitOwnProposals \in BOOLEAN /\ StaleByHyd \in BOOLEAN
    /\ DeadBeforeAdvance \in BOOLEAN /\ RefreshOnDrop \in BOOLEAN
    /\ DurableAckAhead \in BOOLEAN
    /\ Claims \in BOOLEAN /\ ClaimsDurable \in BOOLEAN
    /\ MaxAttempts \in Nat /\ MaxAttempts > 0
    /\ MaxRefusals \in Nat /\ MaxSwitches \in Nat /\ MaxTransfers \in Nat
    /\ MaxAckRetries \in Nat
    /\ KeepTrackerInTerm \in BOOLEAN /\ UntrackOnSeek \in BOOLEAN
    /\ ClaimBeforeAnswer \in BOOLEAN /\ SeedAttemptsFromClaims \in BOOLEAN
    /\ DrainBeforeFlush \in BOOLEAN /\ DurableAfterUnfence \in BOOLEAN
    /\ HandOverAttempts \in BOOLEAN /\ SwitchAttempts \in BOOLEAN
    /\ RollbackSettle \in BOOLEAN /\ SeedFirstDeliveries \in BOOLEAN
    /\ RefuseStaleRedrive \in BOOLEAN /\ AckRefusesDead \in BOOLEAN
    /\ CountOwnDeliveries \in BOOLEAN /\ MaxGiveUps \in Nat
    \* The setting, refusals, switches and transfers exist only with claims.
    /\ ~Claims => (~ClaimsDurable /\ MaxRefusals = 0 /\ MaxSwitches = 0
                   /\ MaxTransfers = 0 /\ MaxGiveUps = 0)

VARIABLES
    log,       \* every committed entry, in order
    tail,      \* the leader's uncommitted entries
    pend,      \* entries the leader's trackers decided on, not yet appended
    leader,
    trk,       \* per member: its tracker, or None
    acks,      \* history: per record, the hyds of the trackers that took its
               \* acknowledgement; a change of leader forgets those past the
               \* committed log, since their index is reused
    served,    \* history: the highest hyd of a tracker that handed out a record
               \* in this term, -1 if none
    badIfNew,  \* history: an if_new seek was placed over a group that had served
    changes,
    waiting,   \* acknowledgements not yet answered, with the entries they wait on
    answered,  \* history: [o, cre] of every acknowledgement answered
    reissued,  \* history: a record was handed out again after its answered ack
    held,      \* history: per record, its standing claims in lease order
    polls,     \* hand-outs not yet answered, with the entries they wait on
    seen,      \* history: per record, deliveries, latest attempt and C
    xfer,      \* the leader's planned transfer: where it is, and whether a
               \* poll that passed the slot lock before the fence may still
               \* hand out
    spent,     \* refusals, switches, transfers, ack retries and give-ups used
    cancelled  \* history: a redrive was finished with no delivery since it

hist == <<waiting, answered, reissued, cancelled>>
claimVars == <<held, polls, seen, xfer, spent>>
vars == <<log, tail, pend, leader, trk, acks, served, badIfNew, changes, hist,
          claimVars>>

Symm == Permutations(Members)

Records == 1..N
Max2(a, b) == IF a >= b THEN a ELSE b
\* No tracker. A tracker dropped for its dropped entries keeps `any`, for if_new.
None == [none |-> TRUE, any |-> FALSE]
NoCre == [term |-> 0, at |-> 0, by |-> "none"]
\* The creation token of a seek or hydrate in this term at index i.
Cre(i, by) == [term |-> changes, at |-> i, by |-> by]

Full == log \o tail
Range(L) == {L[i] : i \in 1..Len(L)}

\* Redrives of `o` so far. A redriven record counts its attempts from 1 again,
\* so its entries carry this to stay distinct from the last round's: the
\* real poll waits for its own proposal's index, not for an equal entry.
\* A poll's entries also carry `g`, the give-ups so far: a poll that gave up
\* takes its attempt back, so the next one writes an equal entry and would
\* be answered by the old one's apply while its own is still to land.
Round(o) == Cardinality({i \in 1..Len(Full) : Full[i].kind = "redrive" /\ Full[i].o = o})

NoCounts == [o \in Records |-> 0]
Fresh == [d |-> 0, l |-> 0, c |-> 0, cre |-> NoCre]
NoXfer == [st |-> "none", late |-> FALSE]

----------------------------------------------------------------------------
\* The group table.

\* `from` is where this incarnation started reading; `gfloor` is the index
\* of its last seek or delete whatever the knobs say, for the checks only.
\* `reset` is the index of the last seek, for the StaleByHyd rule only.
\* `cl` and `at` are each record's count in its standing claim and in its
\* attempts entry, 0 for none. `dur` is the setting, kept by name: a seek or
\* a delete leaves it alone.
T0 == [exists |-> FALSE, cre |-> NoCre, cursor |-> 1, from |-> 1, reset |-> 0,
       lastDel |-> 0, gfloor |-> 0, dead |-> {}, red |-> {}, acked |-> {},
       cl |-> NoCounts, at |-> NoCounts, dur |-> ClaimsDurable]

Stale(T, e) ==
    IF StaleByHyd THEN e.hyd < T.lastDel \/ e.hyd < T.reset
    ELSE /\ CreationCheck
         /\ IF T.exists THEN e.cre # T.cre
            ELSE DeleteWatermark /\ e.cre.at < T.lastDel

\* An entry that names an absent group creates it with the entry's `cre`.
Live(T, e) == [T EXCEPT !.exists = TRUE, !.cre = IF T.exists THEN @ ELSE e.cre]

\* A count is kept while the record is in play, as `GroupState::in_play`:
\* at or above the cursor and not acknowledged there, or redriven.
Kept(T, o, c) == (o >= c /\ o \notin T.acked) \/ o \in T.red
Counts(T, f, cs) ==
    [o \in Records |->
        IF \E x \in cs : x.o = o
        THEN IF Kept(T, o, T.cursor) THEN (CHOOSE x \in cs : x.o = o).a ELSE 0
        ELSE f[o]]
Above(T, f, c) == [o \in Records |-> IF Kept(T, o, c) THEN f[o] ELSE 0]

Step(T, e, i) ==
    CASE e.kind = "seek" ->
            [T EXCEPT !.exists = TRUE, !.cre = e.cre, !.cursor = e.to,
                      !.dead = {o \in @ : o < e.to}, !.acked = {},
                      !.from = e.to, !.reset = i, !.gfloor = i,
                      !.cl = NoCounts, !.at = NoCounts]
      [] e.kind = "delete" ->
            [T0 EXCEPT !.lastDel = i, !.gfloor = i, !.dur = T.dur]
      [] e.kind = "fdelete" -> [T EXCEPT !.lastDel = i]
      [] e.kind = "configure" -> [T EXCEPT !.dur = e.dur]
      [] Stale(T, e) -> T
      [] e.kind = "advance" ->
            [Live(T, e) EXCEPT !.cursor = Max2(T.cursor, e.to),
                               !.cl = Above(T, T.cl, Max2(T.cursor, e.to)),
                               !.at = Above(T, T.at, Max2(T.cursor, e.to))]
      [] e.kind = "ack" ->
            [Live(T, e) EXCEPT !.acked = @ \cup {e.o}, !.cl[e.o] = 0,
                               !.at[e.o] = 0]
      [] e.kind = "dead" ->
            [Live(T, e) EXCEPT !.dead = @ \cup {e.o}, !.red = @ \ {e.o},
                               !.cl[e.o] = 0, !.at[e.o] = 0]
      [] e.kind = "redrive" ->
            IF e.o \in T.dead
            THEN [T EXCEPT !.dead = @ \ {e.o},
                           !.red = IF KeepRedriven THEN @ \cup {e.o} ELSE @]
            ELSE T
      [] e.kind = "finish" ->
            \* Above the cursor the ack or advance written with it settles
            \* the record; a change of leader can cut those and keep this.
            IF e.o < T.cursor
            THEN [T EXCEPT !.red = @ \ {e.o}, !.cl[e.o] = 0, !.at[e.o] = 0]
            ELSE [T EXCEPT !.red = @ \ {e.o}]
      \* A claim or a count never creates a group: the poll writes the
      \* creation advance first.
      [] e.kind = "claim" ->
            IF T.exists THEN [T EXCEPT !.cl = Counts(T, T.cl, e.cs)] ELSE T
      [] e.kind = "attempts" ->
            IF T.exists THEN [T EXCEPT !.at = Counts(T, T.at, e.cs)] ELSE T

RECURSIVE FoldFrom(_, _, _)
FoldFrom(T, L, i) == IF i > Len(L) THEN T ELSE FoldFrom(Step(T, L[i], i), L, i + 1)

Fold(L) == FoldFrom(T0, L, 1)

\* Apply drops `e` (seeks, deletes and settings always apply).
Tracked == {"advance", "ack", "dead", "redrive", "finish", "claim", "attempts"}

Dropped(T, e) == e.kind \in Tracked /\ Stale(T, e)

\* The `cre` of every entry of `L` that apply dropped.
RECURSIVE DroppedFrom(_, _, _, _)
DroppedFrom(T, L, i, S) ==
    IF i > Len(L) THEN S
    ELSE DroppedFrom(Step(T, L[i], i), L, i + 1,
                     IF Dropped(T, L[i]) THEN S \cup {L[i].cre} ELSE S)

\* Every entry of `L` that apply took.
RECURSIVE KeptFrom(_, _, _, _)
KeptFrom(T, L, i, S) ==
    IF i > Len(L) THEN S
    ELSE KeptFrom(Step(T, L[i], i), L, i + 1,
                  IF Dropped(T, L[i]) THEN S ELSE S \cup {L[i]})

Applied == KeptFrom(T0, log, 1, {})

----------------------------------------------------------------------------
\* Trackers.

\* `att` is each record's attempt count, and `base` the count a rebuilt
\* tracker took from the table: only counts above it are its own hand-outs.
\* `made` says the incarnation's
\* creation is written or under way, and `mk` is the entry that does it,
\* which every hand-out waits for.
Tracker(h, cre, pos, owed, made, mk) ==
    [none |-> FALSE, hyd |-> h, cre |-> cre, pos |-> pos, out |-> {},
     done |-> {}, owed |-> owed, any |-> FALSE, att |-> NoCounts,
     base |-> NoCounts, made |-> made, mk |-> mk]

\* The first position at or above `p` that is not in `S`.
RECURSIVE RunEnd(_, _)
RunEnd(p, S) == IF p \in S THEN RunEnd(p + 1, S) ELSE p

\* Close the run over `o` (acknowledged or dead-lettered): the new tracker
\* and the advance it proposes, if any.
Settle(t, o) ==
    IF o < t.pos THEN [t |-> t, adv |-> {}]
    ELSE LET d == t.done \cup {o}
             p == RunEnd(t.pos, d)
         IN [t |-> [t EXCEPT !.done = {x \in d : x >= p}, !.pos = p],
             adv |-> IF p > t.pos
                     THEN {[kind |-> "advance", to |-> p, hyd |-> t.hyd, cre |-> t.cre]}
                     ELSE {}]

Room == Len(log) + Len(tail) < MaxLog

Lead == trk[leader]

\* The leader's tracker forgotten; it keeps whether it handed anything out.
Forgot == [None EXCEPT !.any = Lead.any]

\* What the leader decides from: its applied table. With the rules on, it
\* has applied the whole committed log and has nothing of its own in flight.
Ready == WaitOwnProposals => tail = <<>>
Views == IF HydrateFromApplied THEN {Len(log)} ELSE 0..Len(log)
View(k) == Fold(SubSeq(log, 1, k))

Unsettled(t, o) == o \in t.owed \/ (o >= t.pos /\ o \notin t.done)
Handable(t, o) == o \notin t.out /\ Unsettled(t, o)

\* How the leader holds a claim now. After a fence times out it serves as
\* `durable` until the term ends.
Durable == Fold(log).dur \/ (xfer.st = "lapsed" /\ DurableAfterUnfence)

\* A fenced group answers no poll, except one that passed the slot lock first.
PollOK == xfer.st \in {"none", "lapsed"} \/ xfer.late

\* A poll holds the group's slot until it is answered, and a switch until
\* its configure applies, so no other poll, ack, seek, delete, redrive or
\* switch of the group runs meanwhile.
Busy == \/ \E p \in polls : p.t = changes
        \/ \E i \in 1..Len(tail) : tail[i].kind = "configure"

\* The claim of poll `p` in `held`.
Mine(x, p) == ~x.r /\ ~x.ans /\ x.t = p.t /\ x.a = p.a /\ x.cre = p.cre

Delivered(s, o, a, c) == [s EXCEPT ![o].d = @ + 1, ![o].l = a, ![o].cre = c]

----------------------------------------------------------------------------

Init ==
    /\ log = <<>>
    /\ tail = <<>>
    /\ pend = {}
    /\ leader \in Members
    /\ trk = [m \in Members |-> None]
    /\ acks = [o \in Records |-> {}]
    /\ served = -1
    /\ badIfNew = FALSE
    /\ changes = 0
    /\ waiting = {}
    /\ answered = {}
    /\ reissued = FALSE
    /\ held = [o \in Records |-> <<>>]
    /\ polls = {}
    /\ seen = [o \in Records |-> Fresh]
    /\ xfer = NoXfer
    /\ spent = [ref |-> 0, sw |-> 0, xf |-> 0, rt |-> 0, gu |-> 0]
    /\ cancelled = FALSE

\* A dead letter or an ack at or above the cursor starts settled: a leader
\* change before the advance over it leaves it there. With claims, every
\* table claim on an unsettled record is held again, and each count is the
\* larger of the record's claim and attempts entry.
Rebuilt(k, T) ==
    LET D == {o \in T.dead \cup T.acked : o >= T.cursor}
        p == RunEnd(T.cursor, D)
        live(o) == (o >= p /\ o \notin D) \/ o \in T.red
        claimed(o) == IF ~SeedFirstDeliveries /\ T.cl[o] = 1 THEN 0 ELSE T.cl[o]
        seed(o) == IF T.dur \/ SeedAttemptsFromClaims
                   THEN Max2(claimed(o), T.at[o]) ELSE T.at[o]
        t == Tracker(k, T.cre, p, T.red, TRUE, {})
        att == [o \in Records |-> IF Claims /\ live(o) THEN seed(o) ELSE 0]
    IN [t EXCEPT !.done = {o \in D : o >= p},
                 !.out = IF Claims THEN {o \in Records : T.cl[o] > 0 /\ live(o)}
                         ELSE {},
                 !.att = att, !.base = att]

\* A poll on a group with no tracker. A restored claim's lease starts now.
Hydrate ==
    /\ Lead.none
    /\ Ready
    /\ Claims => (PollOK /\ ~Busy)
    /\ \E k \in Views :
        LET T == View(k) IN
        LET t == IF T.exists THEN Rebuilt(k, T)
                 ELSE Tracker(k, Cre(k, "hydrate"), 1, {}, ~Claims, {})
            back(o) == [t |-> changes, a |-> t.att[o], cre |-> t.cre,
                        ans |-> FALSE, dur |-> FALSE, r |-> TRUE]
        IN /\ trk' = [trk EXCEPT ![leader] = [t EXCEPT !.any = Lead.any]]
           /\ held' = [o \in Records |->
                          IF o \in t.out THEN Append(held[o], back(o)) ELSE held[o]]
    /\ UNCHANGED <<log, tail, pend, leader, acks, served, badIfNew, changes, hist,
                   polls, seen, xfer, spent>>

\* A record goes out. The poll is answered once the incarnation's creation
\* and its own entry have applied: a `durable` claim, or the count of a
\* `leader` redelivery. A record at its bound is dead-lettered instead.
HandOut(o) ==
    LET t == Lead
        a == t.att[o] + 1
        dur == Durable
        c1 == {[o |-> o, a |-> a]}
        own == IF ~Claims THEN {}
               ELSE IF dur
               THEN {[kind |-> "claim", cs |-> c1, n |-> Round(o), g |-> spent.gu, hyd |-> t.hyd,
                      cre |-> t.cre]}
               ELSE IF a >= 2
               THEN {[kind |-> "attempts", cs |-> c1, n |-> Round(o), g |-> spent.gu, hyd |-> t.hyd,
                      cre |-> t.cre]}
               ELSE {}
        cr == [kind |-> "advance", to |-> t.pos, hyd |-> t.hyd, cre |-> t.cre]
        mk == IF t.made THEN t.mk ELSE {cr}
        wait == IF dur /\ ~ClaimBeforeAnswer THEN mk ELSE own \cup mk
        now == wait \subseteq Applied
        el == [t |-> changes, a |-> a, cre |-> t.cre, ans |-> now, dur |-> dur,
               r |-> FALSE]
    IN
    /\ ~t.none
    /\ o \notin t.out
    /\ \/ o \in t.owed
       \/ o >= t.pos /\ o \notin t.done
    /\ Claims => (PollOK /\ ~Busy /\ a <= MaxAttempts)
    /\ trk' = [trk EXCEPT ![leader] =
                  [t EXCEPT !.out = @ \cup {o}, !.any = TRUE,
                            !.att[o] = IF Claims THEN a ELSE 0,
                            !.made = TRUE, !.mk = IF Claims THEN mk ELSE {}]]
    /\ pend' = pend \cup own \cup (mk \ t.mk)
    /\ held' = IF Claims THEN [held EXCEPT ![o] = Append(@, el)] ELSE held
    /\ polls' = IF Claims /\ ~now
                THEN polls \cup {[o |-> o, t |-> changes, a |-> a, cre |-> t.cre,
                                  es |-> wait, own |-> own]}
                ELSE polls
    /\ seen' = IF Claims /\ now THEN Delivered(seen, o, a, t.cre) ELSE seen
    /\ served' = Max2(served, t.hyd)
    /\ reissued' = (reissued \/ \E x \in answered : x.o = o /\ x.cre = t.cre)
    /\ UNCHANGED <<log, tail, leader, acks, badIfNew, changes, waiting, answered,
                   xfer, spent, cancelled>>

\* A poll is answered once what it waits for has applied.
AnswerPoll(p) ==
    LET s == held[p.o] IN
    /\ p \in polls
    /\ p.es \subseteq Applied
    /\ polls' = polls \ {p}
    /\ held' = [held EXCEPT ![p.o] =
                   [i \in 1..Len(s) |-> IF Mine(s[i], p)
                                        THEN [s[i] EXCEPT !.ans = TRUE]
                                        ELSE s[i]]]
    /\ seen' = Delivered(seen, p.o, p.a, p.cre)
    /\ UNCHANGED <<log, tail, pend, leader, trk, acks, served, badIfNew, changes,
                   hist, xfer, spent>>

\* The oldest standing claim on `o` lapses. The tracker lets the record go
\* once no claim of this term on it stands.
Lapse(o) ==
    LET rest == Tail(held[o])
        keep == \E i \in 1..Len(rest) : rest[i].t = changes
    IN
    /\ Claims
    /\ held[o] # <<>>
    /\ held' = [held EXCEPT ![o] = rest]
    /\ trk' = IF Lead.none \/ keep \/ Head(held[o]).t # changes THEN trk
              ELSE [trk EXCEPT ![leader].out = @ \ {o}]
    /\ UNCHANGED <<log, tail, pend, leader, acks, served, badIfNew, changes, hist,
                   polls, seen, xfer, spent>>

\* What an acknowledgement of `o` decides: the tracker after the settle and
\* the entries it proposes. An ack that closes no run, that the table's
\* cursor has not passed and that the table does not already list proposes
\* `ack(o)` of its own. The tracker's
\* position is not enough: a rebuilt tracker settles a dead letter above
\* the cursor with no advance, and its redrive is then below the tracker
\* only. The cursor is read with the leader's own entries applied, as the
\* code waits for them before any operation.
AckPlan(o) ==
    LET t == Lead
        t1 == [t EXCEPT !.out = @ \ {o}, !.owed = @ \ {o}, !.att[o] = 0,
                        !.base[o] = 0]
        s == Settle(t1, o)
        fin == IF o \in t.owed
               THEN {[kind |-> "finish", o |-> o, hyd |-> t.hyd, cre |-> t.cre]}
               ELSE {}
        ahead == IF /\ DurableAckAhead /\ s.adv = {}
                    /\ o >= Fold(Full).cursor /\ o \notin Fold(Full).acked
                 THEN {[kind |-> "ack", o |-> o, hyd |-> t.hyd, cre |-> t.cre]}
                 ELSE {}
    IN [t |-> s.t, es |-> s.adv \cup fin \cup ahead, fin |-> fin]

\* An ack this tracker already took, of a record now settled.
Retried(o) ==
    LET t == Lead IN
    /\ ~Unsettled(t, o) /\ t.hyd \in acks[o]
    /\ AckRefusesDead => o \notin Fold(Full).dead

\* A retry spends one of MaxAckRetries. An ack of a dead letter that
\* AckRefusesDead = FALSE takes is not bounded by it.
SpendRetry(o) ==
    [spent EXCEPT !.rt = IF Retried(o) /\ @ < MaxAckRetries THEN @ + 1 ELSE @]

\* Which acknowledgements the leader takes. Any unsettled record delivered
\* since its last restart, as the code accepts any offset below what was
\* handed out: a late ack after a lapse, or of a previous leader's
\* hand-out. A redriven record not delivered since its redrive is refused
\* (RefuseStaleRedrive): an ack from before the dead letter would finish
\* the redrive with no delivery. Any consumer may send that ack, so it is
\* taken exactly when the code's check passes (SinceRedrive). Where refusals are modelled, an ack this
\* tracker already took can come again, as a client retries a refused one;
\* it settles nothing new and proposes only what the table still lacks.
\* An ack names only the offset, so the code takes an ack of any settled
\* record below the tracker's position as a duplicate. With AckRefusesDead
\* the code refuses an ack of a dead letter and the refusal changes no
\* state, so leaving it out drops only steps where nothing changes. Any
\* other settled record was settled by an ack already answered, so a
\* duplicate adds nothing. The refusal itself is checked by the code tests
\* `an_ack_of_a_dead_letter_is_refused` (queue/raft and queue/reader). The
\* code also takes an ack of an unsettled record no consumer was given;
\* that only settles it early, and is left out. Retries are bounded by
\* MaxAckRetries per run: one already reaches a retry answered before the
\* first ack is durable, and more only repeat that interleaving. Once the
\* table lists the ack, a retry proposes nothing.
\* Whether the tracker counts `o` as delivered since its redrive. With
\* CountOwnDeliveries only a hand-out of its own that was not taken back
\* does; without it, any claim or count, restored ones included.
SinceRedrive(t, o) ==
    IF CountOwnDeliveries THEN t.att[o] > t.base[o]
    ELSE o \in t.out \/ t.att[o] > 0

CanAck(o) ==
    LET t == Lead IN
    /\ ~t.none
    /\ Claims => ~Busy
    /\ \/ Unsettled(t, o) /\ ~(Claims /\ o \in t.owed)
          /\ (o \in t.out \/ seen[o].d > 0)
       \/ Unsettled(t, o) /\ Claims /\ o \in t.owed
          /\ (RefuseStaleRedrive => SinceRedrive(t, o))
       \/ MaxRefusals > 0 /\ spent.rt < MaxAckRetries /\ Retried(o)
       \/ /\ ~AckRefusesDead /\ "redrive" \in UserOps
          /\ ~Unsettled(t, o) /\ o < t.pos /\ o \in Fold(Full).dead

\* The acknowledgement is answered once what it proposed has applied (see
\* Answer), and so has everything the leader decided before it: the code
\* waits for its own last proposal before any operation of the group. With
\* nothing to wait on it is answered at once.
Ack(o) ==
    LET t == Lead
        p == AckPlan(o)
        wait == p.es \cup pend \cup Range(tail)
    IN
    /\ CanAck(o)
    /\ trk' = [trk EXCEPT ![leader] = p.t]
    /\ pend' = pend \cup p.es
    /\ acks' = [acks EXCEPT ![o] = @ \cup {t.hyd}]
    /\ IF wait = {}
       THEN /\ answered' = answered \cup {[o |-> o, cre |-> t.cre]}
            /\ UNCHANGED waiting
       ELSE /\ waiting' = waiting \cup {[o |-> o, cre |-> t.cre, es |-> wait]}
            /\ UNCHANGED answered
    /\ held' = IF Claims THEN [held EXCEPT ![o] = <<>>] ELSE held
    /\ polls' = {x \in polls : x.o # o}
    /\ seen' = IF Claims THEN [seen EXCEPT ![o] = Fresh] ELSE seen
    \* History only: a claim the tracker holds may be one restored from a
    \* poll that gave up, which no consumer was told of.
    /\ cancelled' = (cancelled \/ (Claims /\ p.fin # {} /\ seen[o].d = 0))
    /\ spent' = SpendRetry(o)
    /\ UNCHANGED <<log, tail, leader, served, badIfNew, changes, reissued,
                   xfer>>

\* The ack's proposal is refused while this member still leads: nothing is
\* appended and the ack is not answered. With RollbackSettle the settle is
\* undone, so the state is the one before the ack and only the broken rule
\* needs the step. Without it the tracker stays settled with nothing
\* durable: a retry proposes nothing for a redriven record below the
\* cursor and is answered at once.
RefuseAck(o) ==
    LET t == Lead
        p == AckPlan(o)
    IN
    /\ ~RollbackSettle
    /\ spent.ref < MaxRefusals
    /\ CanAck(o)
    /\ p.es # {}
    /\ trk' = [trk EXCEPT ![leader] = p.t]
    /\ acks' = [acks EXCEPT ![o] = @ \cup {t.hyd}]
    /\ spent' = [SpendRetry(o) EXCEPT !.ref = @ + 1]
    /\ UNCHANGED <<log, tail, pend, leader, served, badIfNew, changes, hist,
                   held, polls, seen, xfer>>

\* Every entry the acknowledgement waits on has committed and applied.
Answer(w) ==
    /\ w \in waiting
    /\ w.es \subseteq Applied
    /\ answered' = answered \cup {[o |-> w.o, cre |-> w.cre]}
    /\ waiting' = waiting \ {w}
    /\ UNCHANGED <<log, tail, pend, leader, trk, acks, served, badIfNew, changes,
                   reissued, cancelled, claimVars>>

\* The dead letter is appended before the run closes, as the code writes it
\* before settling: an advance past it never lands ahead of it. With claims
\* a poll dead-letters a record at its attempt bound instead of handing it
\* out.
DeadLetter(o) ==
    LET t == Lead
        t1 == [t EXCEPT !.out = @ \ {o}, !.owed = @ \ {o}, !.att[o] = 0,
                        !.base[o] = 0]
        s == Settle(t1, o)
        d == [kind |-> "dead", o |-> o, hyd |-> t.hyd, cre |-> t.cre]
    IN
    /\ ~t.none
    /\ \/ o \in t.out /\ (Claims => ~Busy)
       \/ Claims /\ PollOK /\ ~Busy /\ Handable(t, o) /\ t.att[o] >= MaxAttempts
    /\ trk' = [trk EXCEPT ![leader] = s.t]
    /\ IF DeadBeforeAdvance
       THEN /\ Room
            /\ tail' = Append(tail, d)
            /\ pend' = pend \cup s.adv
       ELSE /\ pend' = pend \cup s.adv \cup {d}
            /\ UNCHANGED tail
    /\ held' = IF Claims THEN [held EXCEPT ![o] = <<>>] ELSE held
    /\ polls' = {p \in polls : p.o # o}
    /\ seen' = IF Claims THEN [seen EXCEPT ![o] = Fresh] ELSE seen
    /\ UNCHANGED <<log, leader, acks, served, badIfNew, changes, hist,
                   xfer, spent>>

\* A tracker's decision reaches the log, in any order, except that a claim
\* or a count follows the advance its tracker decided before it: the poll
\* writes the creation advance and waits for it before its own entry.
Propose(e) ==
    /\ e \in pend
    /\ e.kind \in {"claim", "attempts"} =>
           ~\E x \in pend : x.kind = "advance" /\ x.cre = e.cre
    /\ Room
    /\ tail' = Append(tail, e)
    /\ pend' = pend \ {e}
    /\ UNCHANGED <<log, leader, trk, acks, served, badIfNew, changes, hist,
                   claimVars>>

\* A poll's proposal is refused while this member still leads. The poll
\* fails and gives back what it handed out, and the attempt with it: nobody
\* tried the record.
RefusePoll(p) ==
    /\ p \in polls
    /\ spent.ref < MaxRefusals
    /\ p.t = changes
    /\ p.own # {}
    /\ p.own \subseteq pend
    /\ pend' = pend \ p.own
    /\ polls' = polls \ {p}
    /\ held' = [held EXCEPT ![p.o] = SelectSeq(held[p.o], LAMBDA x : ~Mine(x, p))]
    /\ trk' = IF Lead.none \/ Lead.cre # p.cre THEN trk
              ELSE IF KeepTrackerInTerm
              THEN [trk EXCEPT ![leader].out = @ \ {p.o},
                               ![leader].att[p.o] = Max2(@ - 1, 0)]
              ELSE [trk EXCEPT ![leader] = Forgot]
    /\ spent' = [spent EXCEPT !.ref = @ + 1]
    /\ UNCHANGED <<log, tail, leader, acks, served, badIfNew, changes, hist,
                   seen, xfer>>

\* A poll gives up waiting for its entries after appending them. It takes
\* back what it handed out, as a refused one does, and the consumer is told
\* nothing, but the entries can still commit: a `durable` claim then
\* reaches the next leader's table.
GiveUpPoll(p) ==
    /\ p \in polls
    /\ spent.gu < MaxGiveUps
    /\ p.t = changes
    /\ p.own # {}
    /\ p.own \cap pend = {}
    /\ polls' = polls \ {p}
    /\ held' = [held EXCEPT ![p.o] = SelectSeq(held[p.o], LAMBDA x : ~Mine(x, p))]
    /\ trk' = IF Lead.none \/ Lead.cre # p.cre THEN trk
              ELSE [trk EXCEPT ![leader].out = @ \ {p.o},
                               ![leader].att[p.o] = Max2(@ - 1, 0)]
    /\ spent' = [spent EXCEPT !.gu = @ + 1]
    /\ UNCHANGED <<log, tail, pend, leader, acks, served, badIfNew, changes, hist,
                   seen, xfer>>

\* Any other refused proposal (a seek, a delete, an extension). With the
\* rule on it changes nothing, so only the broken rule needs the step.
RefuseOther ==
    /\ ~KeepTrackerInTerm
    /\ spent.ref < MaxRefusals
    /\ ~Lead.none
    /\ trk' = [trk EXCEPT ![leader] = Forgot]
    /\ spent' = [spent EXCEPT !.ref = @ + 1]
    /\ UNCHANGED <<log, tail, pend, leader, acks, served, badIfNew, changes, hist,
                   held, polls, seen, xfer>>

\* User operations, decided and appended under the shard lock.
Redrive(o) ==
    /\ "redrive" \in UserOps
    /\ ~Busy
    /\ Room
    /\ Ready
    /\ \E k \in Views :
        /\ o \in View(k).dead
        /\ tail' = Append(tail, [kind |-> "redrive", o |-> o,
                                  hyd |-> Len(Full) + 1, cre |-> View(k).cre])
    /\ trk' = IF Lead.none THEN trk
              ELSE [trk EXCEPT ![leader].owed = @ \cup {o}, ![leader].att[o] = 0,
                               ![leader].base[o] = 0]
    /\ polls' = {p \in polls : p.o # o}
    /\ seen' = IF Claims THEN [seen EXCEPT ![o] = Fresh] ELSE seen
    /\ UNCHANGED <<log, pend, leader, acks, served, badIfNew, changes, hist,
                   held, xfer, spent>>

\* A seek that is answered: the new incarnation's tracker serves. It is
\* answered once it applies, which is when every other claim is void (see
\* Commit); a change of leader can still cut it before then.
Seek(to, ifNew) ==
    LET t == Lead
        i == Len(Full) + 1
        e == [kind |-> "seek", to |-> to, hyd |-> i, cre |-> Cre(i, "seek")]
    IN
    /\ "seek" \in UserOps
    /\ ~Busy
    /\ Room
    /\ Ready
    /\ \E k \in Views :
        LET T == View(k)
            exists == T.exists \/ (IfNewChecksTracker /\ t.any)
        IN
        /\ ifNew => ~exists
        /\ trk' = [trk EXCEPT ![leader] =
                       Tracker(i, Cre(i, "seek"), to, T.red, TRUE,
                               IF Claims THEN {e} ELSE {})]
    /\ tail' = Append(tail, e)
    /\ badIfNew' = (badIfNew \/
                    (ifNew /\ served >= Fold(Full).gfloor))
    /\ UNCHANGED <<log, pend, leader, acks, served, changes, hist, held, polls,
                   seen, xfer, spent>>

Delete ==
    /\ "delete" \in UserOps
    /\ ~Busy
    /\ Room
    /\ tail' = Append(tail, [kind |-> "delete", hyd |-> Len(Full) + 1])
    /\ trk' = [trk EXCEPT ![leader] = None]
    /\ UNCHANGED <<log, pend, leader, acks, served, badIfNew, changes, hist,
                   claimVars>>

\* A seek or a delete answered unsettled: its entry may still land in this
\* term. The tracker stays until it does (see Commit).
SeekUnsettled(to) ==
    LET i == Len(Full) + 1 IN
    /\ "seek" \in UserOps
    /\ ~Busy
    /\ spent.ref < MaxRefusals
    /\ Room
    /\ Ready
    /\ tail' = Append(tail, [kind |-> "seek", to |-> to, hyd |-> i,
                              cre |-> Cre(i, "seek")])
    /\ trk' = IF KeepTrackerInTerm \/ Lead.none THEN trk
              ELSE [trk EXCEPT ![leader] = Forgot]
    /\ spent' = [spent EXCEPT !.ref = @ + 1]
    /\ UNCHANGED <<log, pend, leader, acks, served, badIfNew, changes, hist,
                   held, polls, seen, xfer>>

DeleteUnsettled ==
    /\ "delete" \in UserOps
    /\ ~Busy
    /\ spent.ref < MaxRefusals
    /\ Room
    /\ tail' = Append(tail, [kind |-> "delete", hyd |-> Len(Full) + 1])
    /\ trk' = IF KeepTrackerInTerm \/ Lead.none THEN trk
              ELSE [trk EXCEPT ![leader] = Forgot]
    /\ spent' = [spent EXCEPT !.ref = @ + 1]
    /\ UNCHANGED <<log, pend, leader, acks, served, badIfNew, changes, hist,
                   held, polls, seen, xfer>>

\* Another group of the shard is deleted.
ForeignDelete ==
    /\ "fdelete" \in UserOps
    /\ Room
    /\ tail' = Append(tail, [kind |-> "fdelete", hyd |-> Len(Full) + 1])
    /\ UNCHANGED <<log, pend, leader, trk, acks, served, badIfNew, changes, hist,
                   claimVars>>

\* The setting changes under the group's slot lock. A switch to `durable`
\* first writes the tracker's standing claims and the counts of records it
\* delivered and no longer holds: a durable leader writes nothing at a
\* hand-over, so a count only in memory would be lost at the next transfer.
Switch ==
    LET t == Lead
        cur == Fold(Full).dur
        cs == IF t.none THEN {} ELSE {[o |-> o, a |-> Max2(t.att[o], 1)] : o \in t.out}
        gone == IF t.none \/ cur \/ ~SwitchAttempts THEN {}
                ELSE {o \in Records : o \notin t.out /\ t.att[o] > 0 /\ Unsettled(t, o)}
        fl == (IF cur \/ cs = {} THEN <<>>
               ELSE <<[kind |-> "claim", cs |-> cs, n |-> 0, g |-> 0, hyd |-> t.hyd, cre |-> t.cre]>>)
              \o (IF gone = {} THEN <<>>
                  ELSE <<[kind |-> "attempts", n |-> 0, g |-> 0,
                          cs |-> {[o |-> o, a |-> t.att[o]] : o \in gone},
                          hyd |-> t.hyd, cre |-> t.cre]>>)
        es == fl \o <<[kind |-> "configure", dur |-> ~cur]>>
    IN
    /\ spent.sw < MaxSwitches
    /\ ~Busy
    /\ Ready
    /\ xfer.st = "none"
    /\ Len(Full) + Len(es) <= MaxLog
    /\ tail' = tail \o es
    /\ spent' = [spent EXCEPT !.sw = @ + 1]
    /\ UNCHANGED <<log, pend, leader, trk, acks, served, badIfNew, changes, hist,
                   held, polls, seen, xfer>>

\* A planned transfer. The fence refuses polls; with the drain, only once
\* every poll that passed the slot lock is done.
Fence ==
    /\ spent.xf < MaxTransfers
    /\ changes < MaxChanges
    /\ xfer.st = "none"
    /\ xfer' = [st |-> "fenced", late |-> ~DrainBeforeFlush]
    /\ spent' = [spent EXCEPT !.xf = @ + 1]
    /\ UNCHANGED <<log, tail, pend, leader, trk, acks, served, badIfNew, changes,
                   hist, held, polls, seen>>

\* Once the polls that passed the slot lock are done, the standing claims
\* are written, one entry for the holder.
Flush ==
    LET t == Lead
        cs == IF t.none \/ Durable THEN {}
              ELSE {[o |-> o, a |-> Max2(t.att[o], 1)] : o \in t.out}
        gone == IF t.none \/ Durable \/ ~HandOverAttempts THEN {}
                ELSE {o \in Records : o \notin t.out /\ t.att[o] > 0 /\ Unsettled(t, o)}
        es == (IF cs = {} THEN <<>>
               ELSE <<[kind |-> "claim", cs |-> cs, n |-> 0, g |-> 0, hyd |-> t.hyd, cre |-> t.cre]>>)
              \o (IF gone = {} THEN <<>>
                  ELSE <<[kind |-> "attempts", n |-> 0, g |-> 0,
                          cs |-> {[o |-> o, a |-> t.att[o]] : o \in gone},
                          hyd |-> t.hyd, cre |-> t.cre]>>)
    IN
    /\ xfer.st = "fenced"
    /\ DrainBeforeFlush => ~Busy
    /\ Len(Full) + Len(es) <= MaxLog
    /\ tail' = tail \o es
    /\ xfer' = [xfer EXCEPT !.st = "flushed"]
    /\ UNCHANGED <<log, pend, leader, trk, acks, served, badIfNew, changes, hist,
                   held, polls, seen, spent>>

\* The claims, and everything the leader decided before them, have
\* applied, and the transfer is asked for.
Ask ==
    /\ xfer.st = "flushed"
    /\ tail = <<>>
    /\ pend = {}
    /\ xfer' = [xfer EXCEPT !.st = "asked"]
    /\ UNCHANGED <<log, tail, pend, leader, trk, acks, served, badIfNew, changes,
                   hist, held, polls, seen, spent>>

\* The term outlives an election timeout: the fence comes down.
Unfence ==
    /\ xfer.st = "asked"
    /\ xfer' = [xfer EXCEPT !.st = "lapsed"]
    /\ UNCHANGED <<log, tail, pend, leader, trk, acks, served, badIfNew, changes,
                   hist, held, polls, seen, spent>>

\* The leader applies what commits. A dropped entry of its own tracker means
\* the table will never take that tracker's writes, so it starts over; a
\* poll waiting on it fails. A seek or a delete voids the claims of every
\* other incarnation, and, from an unsettled answer, the tracker that served
\* one goes.
Commit ==
    LET e == Head(tail)
        T == Fold(log)
        t == Lead
        drop == /\ RefreshOnDrop
                /\ ~t.none
                /\ e.kind \in Tracked
                /\ e.cre = t.cre
                /\ Dropped(T, e)
        voids == Claims /\ e.kind \in {"delete", "seek"}
        Gone(x) == e.kind = "delete" \/ x.cre # e.cre
        untrack == /\ voids /\ UntrackOnSeek /\ ~t.none
                   /\ (e.kind = "delete" \/ e.cre # t.cre)
        failed == IF Claims /\ Dropped(T, e) THEN {p \in polls : e \in p.es} ELSE {}
        voided == IF voids THEN {p \in polls : Gone(p)} ELSE {}
        lost == failed \cup voided
        Ends(o, x) == \E p \in lost : p.o = o /\ Mine(x, p)
        mine == {p.o : p \in {q \in lost : q.t = changes /\ ~t.none /\ q.cre = t.cre}}
    IN
    /\ tail # <<>>
    /\ log' = Append(log, e)
    /\ tail' = Tail(tail)
    /\ trk' = IF drop \/ untrack
              THEN [trk EXCEPT ![leader] = IF e.kind = "delete" THEN None ELSE Forgot]
              ELSE IF mine = {} THEN trk
              ELSE [trk EXCEPT ![leader].out = @ \ mine]
    /\ polls' = polls \ lost
    /\ held' = IF ~Claims THEN held
               ELSE [o \in Records |->
                        SelectSeq(held[o], LAMBDA x : ~(voids /\ Gone(x)) /\ ~Ends(o, x))]
    /\ seen' = IF voids THEN [o \in Records |-> Fresh] ELSE seen
    /\ UNCHANGED <<pend, leader, acks, served, badIfNew, changes, hist, xfer, spent>>

\* A change of leader commits a prefix of the tail. Polls whose entries did
\* not all apply fail. A planned one is a transfer, and does not count
\* towards C.
NewTerm(m, planned) ==
    /\ changes < MaxChanges
    /\ \E k \in 0..Len(tail) :
        LET L == log \o SubSeq(tail, 1, k)
            P == Range(SubSeq(tail, 1, k))
            kept == KeptFrom(T0, L, 1, {})
            dels == \E e \in P : e.kind = "delete"
            sks == {e.cre : e \in {x \in P : x.kind = "seek"}}
            void(x) == dels \/ (sks # {} /\ x.cre \notin sks)
            live == {p \in polls : p.es \subseteq kept /\ ~void(p)}
            lost == polls \ live
            restart == dels \/ sks # {}
        IN
        /\ log' = L
        /\ tail' = <<>>
        /\ acks' = [o \in Records |-> {h \in acks[o] : h <= Len(log) + k}]
        \* What the old leader dropped never commits.
        /\ waiting' = {w \in waiting : w.es \subseteq Range(L)}
        /\ polls' = live
        /\ held' = IF ~Claims THEN held
                   ELSE [o \in Records |->
                            SelectSeq(held[o], LAMBDA x :
                                ~void(x) /\ ~\E p \in lost : p.o = o /\ Mine(x, p))]
        \* Counts restart at a delete or a seek. A delivery still being
        \* answered counts as the latest one. C grows only when the table
        \* the next leader starts from lacks the latest count, so it stays
        \* 0 for a durable group.
        /\ seen' = IF ~Claims THEN seen
                   ELSE LET T == Fold(L) IN
                        [o \in Records |->
                            LET b == IF restart THEN Fresh ELSE seen[o]
                                S == {b.l} \cup {p.a : p \in {q \in live : q.o = o}}
                                lat == CHOOSE x \in S : \A y \in S : y <= x
                            IN IF ~planned /\ lat > Max2(T.cl[o], T.at[o])
                               THEN [b EXCEPT !.c = @ + 1]
                               ELSE b]
    /\ pend' = {}
    /\ leader' = m
    /\ trk' = IF TermBoundTrackers THEN [x \in Members |-> None] ELSE trk
    /\ changes' = changes + 1
    /\ served' = -1
    /\ xfer' = NoXfer
    /\ UNCHANGED <<badIfNew, answered, reissued, spent, cancelled>>

ChangeLeader(m) == NewTerm(m, FALSE)

\* The asked-for transfer completes, before or after the fence timed out.
Transfer(m) ==
    /\ xfer.st \in {"asked", "lapsed"}
    /\ NewTerm(m, TRUE)

Next ==
    \/ Hydrate
    \/ \E o \in Records :
           \/ HandOut(o) \/ Ack(o) \/ RefuseAck(o) \/ DeadLetter(o)
           \/ Redrive(o) \/ Lapse(o)
    \/ \E e \in pend : Propose(e)
    \/ \E w \in waiting : Answer(w)
    \/ \E p \in polls : AnswerPoll(p) \/ RefusePoll(p) \/ GiveUpPoll(p)
    \/ RefuseOther
    \/ \E to \in SeekTo, ifNew \in BOOLEAN : Seek(to, ifNew)
    \/ \E to \in SeekTo : SeekUnsettled(to)
    \/ Delete
    \/ DeleteUnsettled
    \/ ForeignDelete
    \/ Switch
    \/ Fence \/ Flush \/ Ask \/ Unfence
    \/ Commit
    \/ \E m \in Members : ChangeLeader(m) \/ Transfer(m)

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------

NoSkip ==
    LET T == Fold(log) IN
    T.exists =>
        \A o \in T.from..(T.cursor - 1) :
            \/ o \in T.dead \cup T.red
            \/ \E h \in acks[o] : h >= T.gfloor

RedrivenOwed ==
    LET t == Lead IN
    ~t.none =>
        Fold(Full).red \subseteq
            t.owed \cup t.out \cup {e.o : e \in {x \in pend : x.kind = "finish"}}

IfNewKeepsServed == ~badIfNew

TrackerHeard ==
    ~Lead.none => Lead.cre \notin DroppedFrom(T0, log, 1, {})

AckedStaysSettled == ~reissued

\* Two standing claims on `o`, both answered to consumers, the first started
\* no later than the second.
Both(o, i, j) ==
    /\ i < j
    /\ held[o][i].ans /\ ~held[o][i].r
    /\ held[o][j].ans /\ ~held[o][j].r

OneHolderPerTerm ==
    \A o \in Records : \A i, j \in 1..Len(held[o]) :
        Both(o, i, j) => held[o][i].t # held[o][j].t

DurableExclusive ==
    \A o \in Records : \A i, j \in 1..Len(held[o]) :
        Both(o, i, j) => ~held[o][i].dur

AttemptsKept ==
    ~Lead.none =>
        \A o \in Records :
            (seen[o].l >= 2 /\ seen[o].cre = Lead.cre /\ Unsettled(Lead, o))
                => Lead.att[o] >= seen[o].l

\* Witness: a redriven record's next round writes its count.
NeverSecondRound ==
    \A i \in 1..Len(log) : log[i].kind \in {"claim", "attempts"} => log[i].n = 0

DeliveriesBounded ==
    \A o \in Records : seen[o].d <= MaxAttempts + seen[o].c

RedriveDelivered == ~cancelled

=============================================================================
