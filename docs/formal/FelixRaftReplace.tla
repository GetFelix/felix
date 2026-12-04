-------------------------- MODULE FelixRaftReplace --------------------------
(***************************************************************************)
(* Moving an in-memory stream shard: one shard, a group per placement, and *)
(* the two fences that keep two groups from serving it at once, as         *)
(* docs/memory-groups-design.md ("The fence", "Moving a live owner's       *)
(* shard") decides them and #3526's fix builds them, now served by the     *)
(* Raft engine's memory groups (`shards/raft/memory.rs`, the group's       *)
(* admission and answer checks in `felix-replication`,                     *)
(* `placement/in_memory.rs` and `place_released`).                         *)
(*                                                                         *)
(* A group here is a broker serving the shard at a generation. Each broker *)
(* runs at most one, so groups are told apart by broker and generation.    *)
(*                                                                         *)
(* The control plane keeps one assignment, rewritten at the next           *)
(* generation on every change (`hist`, generation = index). Placement      *)
(* (`in_memory_step`) keeps a live owner, places a down owner's shard on   *)
(* any live broker at once, and releases an owner that is up but may not   *)
(* keep it (draining, internal, out of region, or an operator's move): the *)
(* same leader, `Draining`, with a successor. A release waits while its    *)
(* owner is up and its successor live; a successor that is no longer live  *)
(* is replaced by another live broker, the owner itself included, which    *)
(* then simply serves again.                                               *)
(*                                                                         *)
(* A broker reads the assignments in order but may skip versions, and      *)
(* applies one in a pass (`EngineMemory::apply`). A pass that closes the   *)
(* group shuts its gate at once (no write enters), waits for the writes in *)
(* it until they are done or a deadline passes, abandons any still         *)
(* unanswered, and only then finishes. The group refuses every answer      *)
(* once its close began, which abandons sooner than the model needs. Each  *)
(* step is its own action with no fairness, so a close can take any        *)
(* number of steps. A finished pass whose assignment is a release of this  *)
(* broker, with nothing open, lists the release's generation (`released`), *)
(* and every heartbeat carries the list.                                   *)
(*                                                                         *)
(* On a heartbeat from a broker that is up, the control plane renews it    *)
(* and names the successor when the assignment is still that release at    *)
(* that generation and the successor is live (`place_released`). The write *)
(* is conditional on the generation and the placement token in the code;   *)
(* here a control-plane step is one atomic read and write of the store.    *)
(*                                                                         *)
(* The broker lease is FelixRaftLease's clock model: real time moves in    *)
(* ticks, each clock gains between `RateLo` and `RateHi` units a tick, and *)
(* every age is kept on the clock it is read on, capped at `Old`. The      *)
(* broker's lease runs from the send of its newest accepted heartbeat, on  *)
(* its own clock, for `Lease` (already net of the margin). The control     *)
(* plane declares a broker down once `DownAfter` passes on its own clock   *)
(* since the last heartbeat it accepted. The ASSUME below is the margin:   *)
(* the broker's lease lapses before the control plane can declare it down. *)
(* Heartbeats and their answers can be lost, delayed and reordered.        *)
(*                                                                         *)
(* A suspended broker takes no step. Felix's lease clock counts suspended  *)
(* time (`cluster/lease/clock.rs`), so its clock keeps running; with       *)
(* `ClockStopsInSuspend` it stops, as a clock that misses suspend would.   *)
(*                                                                         *)
(* A heartbeat from a broker declared down is refused, and the broker      *)
(* surrenders its lease (`LeaseState::surrender`). It may register again.  *)
(* Its renewals then count only once it has applied the assignments that   *)
(* were current when the first of them arrived (`routes_current`, after    *)
(* `EngineMemory::apply` in the feed pass). The heartbeat loop reads       *)
(* only the answer to its current request, so an answer older than a       *)
(* refusal is dropped with it.                                             *)
(*                                                                         *)
(* A write is admitted through the gate at the generation it is open at,   *)
(* with the lease read on the clock (the memory group's admission check;   *)
(* the claim's recheck is folded in), and answered later. The answer check *)
(* refuses a write that a close abandoned (`AnswerAbandon`, the group's    *)
(* answer check), and with `AnswerLease` one whose broker's lease has      *)
(* lapsed, as the design puts the lease check at the answer.               *)
(*                                                                         *)
(* Where this differs from the design, it follows the code: a closed       *)
(* release is reported by its generation, not by a feed checkpoint and a   *)
(* list of shards still admitting, and the successor is placed only while  *)
(* the assignment is still that release. The code's answer check does not  *)
(* read the lease; FelixRaftReplaceAnswerNoLease.cfg is the code as it is. *)
(*                                                                         *)
(* Not modelled: readers and their handoff, process restarts (and two      *)
(* processes with one node id, #2911), a reply already past its answer     *)
(* check when the close lands (accepted in the design), more than one      *)
(* control-plane instance, and which broker placement chooses (any live    *)
(* one).                                                                   *)
(*                                                                         *)
(* Knobs, each removing one rule:                                          *)
(*   WaitForReport = FALSE  -- a live owner's shard is placed on another   *)
(*                             broker in one write, as before #3526.       *)
(*   ReadsLease = FALSE     -- admission ignores the lease (with           *)
(*                             AnswerLease = FALSE, the group ignores it). *)
(*   AnswerAbandon = FALSE  -- no answer check for a close.                *)
(*   AnswerLease = FALSE    -- the answer check does not read the lease.   *)
(*   ClockStopsInSuspend    -- the lease clock stops in a suspend.         *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Brokers,                 \* node ids
    First,                   \* the first owner
    MaxGen,                  \* assignment writes, counting the first
    MaxWrites,               \* writes admitted, in all
    MaxMoves,                \* drains and operator moves
    MaxRejoins,              \* registrations after being declared down
    MaxSuspends,
    MaxMsgs,                 \* heartbeats and answers in flight at once
    RateLo, RateHi,          \* what a clock gains per tick
    Lease,                   \* the broker's lease, net of the margin
    DownAfter,               \* the control plane's expiry
    WaitForReport, ReadsLease, AnswerAbandon, AnswerLease, ClockStopsInSuspend

ASSUME First \in Brokers
ASSUME MaxGen >= 1
ASSUME 1 <= RateLo /\ RateLo <= RateHi
\* The margin: the lease lapses before the control plane can declare the
\* broker down, however the two clocks drift within the rates.
ASSUME Lease * RateHi <= DownAfter * RateLo

VARIABLES
    \* Control plane.
    hist,            \* assignments, oldest first; generation = index
    life,            \* "live", "draining" or "down"
    cpAge,           \* time since the last accepted heartbeat, on its clock
    moves, rejoins,
    \* Broker lease.
    leaseAge,        \* time since the newest accepted heartbeat was sent
    unconfirmed,     \* surrendered: renewals wait for the routes
    confirmAt,       \* the assignment the routes must reach, 0 unset
    suspended, suspends,
    \* Broker shard.
    applied,         \* newest assignment a finished pass applied
    openGen,         \* the generation the gate is open at, 0 shut
    pass,            \* a pass that is closing the group
    abandonedBelow,  \* writes admitted below this are not answered
    released,        \* the release generation the heartbeat reports, 0 none
    inflight,        \* generations of writes admitted and not answered
    writes,
    msgs,
    \* History.
    top,             \* the highest generation a write was admitted at
    risen,           \* every admission was at or above `top`
    answered,        \* <<broker, generation>> of every write answered
    movedAt          \* the generation a report placed a successor at

cpVars == <<hist, life, cpAge, moves, rejoins>>
leaseVars == <<leaseAge, unconfirmed, confirmAt, suspended, suspends>>
shardVars == <<applied, openGen, pass, abandonedBelow, released>>
writeVars == <<inflight, writes>>
histVars == <<top, risen, answered, movedAt>>
vars == <<cpVars, leaseVars, shardVars, writeVars, msgs, histVars>>

Old == IF Lease > DownAfter THEN Lease ELSE DownAfter
Grow(a, d) == IF a + d > Old THEN Old ELSE a + d
Min(x, y) == IF x < y THEN x ELSE y
Max(x, y) == IF x > y THEN x ELSE y

Gen == Len(hist)
Cur == hist[Gen]
Plain(c) == [leader |-> c, release |-> FALSE, succ |-> c]
Release(o, c) == [leader |-> o, release |-> TRUE, succ |-> c]
NoPass == [idx |-> 0, closing |-> 0, reopen |-> 0, phase |-> "none"]

Live(b) == life[b] = "live"
\* `is_serving`: up, whether or not it may keep the shard.
Up(b) == life[b] \in {"live", "draining"}

LeaseValid(b) == leaseAge[b] < Lease /\ ~unconfirmed[b]

\* The answer check for a write admitted at `g`.
Passes(b, g) ==
    /\ AnswerAbandon => g >= abandonedBelow[b]
    /\ AnswerLease => LeaseValid(b)

\* What a group could do now, whether or not it gets to: suspended, or out
\* of writes to admit, it still counts.
CanAdmit(b) == openGen[b] # 0 /\ (ReadsLease => LeaseValid(b))
CanAnswer(b) == \E g \in inflight[b] : Passes(b, g)
Serving(b) == CanAdmit(b) \/ CanAnswer(b)

Init ==
    /\ hist = <<Plain(First)>>
    /\ life = [b \in Brokers |-> "live"]
    /\ cpAge = [b \in Brokers |-> 0]
    /\ moves = 0
    /\ rejoins = 0
    /\ leaseAge = [b \in Brokers |-> 0]
    /\ unconfirmed = [b \in Brokers |-> FALSE]
    /\ confirmAt = [b \in Brokers |-> 0]
    /\ suspended = [b \in Brokers |-> FALSE]
    /\ suspends = 0
    /\ applied = [b \in Brokers |-> 1]
    /\ openGen = [b \in Brokers |-> IF b = First THEN 1 ELSE 0]
    /\ pass = [b \in Brokers |-> NoPass]
    /\ abandonedBelow = [b \in Brokers |-> 0]
    /\ released = [b \in Brokers |-> 0]
    /\ inflight = [b \in Brokers |-> {}]
    /\ writes = 0
    /\ msgs = {}
    /\ top = 0
    /\ risen = TRUE
    /\ answered = {}
    /\ movedAt = 0

(***************************************************************************)
(* Time.                                                                   *)
(***************************************************************************)

\* Every age grows by the gain of the clock it is read on: a broker's lease
\* and every message about it on the broker's, `cpAge` on the control
\* plane's.
Tick ==
    \E d \in [Brokers -> RateLo..RateHi], dc \in RateLo..RateHi :
        LET gain(b) == IF suspended[b] /\ ClockStopsInSuspend THEN 0 ELSE d[b]
        IN /\ leaseAge' = [b \in Brokers |-> Grow(leaseAge[b], gain(b))]
           /\ cpAge' = [b \in Brokers |-> Grow(cpAge[b], dc)]
           /\ msgs' = {(IF m.kind = "reject" THEN m
                           ELSE [m EXCEPT !.age = Grow(@, gain(m.b))]) : m \in msgs}
           /\ UNCHANGED <<hist, life, moves, rejoins, unconfirmed, confirmAt, suspended,
                          suspends, shardVars, writeVars, histVars>>

Suspend(b) ==
    /\ suspends < MaxSuspends /\ ~suspended[b]
    /\ suspended' = [suspended EXCEPT ![b] = TRUE]
    /\ suspends' = suspends + 1
    /\ UNCHANGED <<cpVars, leaseAge, unconfirmed, confirmAt, shardVars, writeVars, msgs,
                   histVars>>

Wake(b) ==
    /\ suspended[b]
    /\ suspended' = [suspended EXCEPT ![b] = FALSE]
    /\ UNCHANGED <<cpVars, leaseAge, unconfirmed, confirmAt, suspends, shardVars,
                   writeVars, msgs, histVars>>

(***************************************************************************)
(* The control plane.                                                      *)
(***************************************************************************)

Write(rec) ==
    /\ Gen < MaxGen
    /\ hist' = Append(hist, rec)

\* `in_memory_step`. A live owner keeps the shard, and a release waits while
\* its owner is up and its successor live.
Place ==
    /\ \/ /\ Cur.release /\ Up(Cur.leader) /\ ~Live(Cur.succ)
          /\ \E c \in Brokers :
                /\ Live(c)
                /\ Write(IF c = Cur.leader THEN Plain(c) ELSE Release(Cur.leader, c))
       \/ /\ ~Cur.release /\ life[Cur.leader] = "draining"
          /\ \E c \in Brokers \ {Cur.leader} :
                /\ Live(c)
                /\ Write(IF WaitForReport THEN Release(Cur.leader, c) ELSE Plain(c))
       \/ /\ ~Up(Cur.leader)
          /\ \E c \in Brokers : Live(c) /\ Write(Plain(c))
    /\ UNCHANGED <<life, cpAge, moves, rejoins, leaseVars, shardVars, writeVars, msgs,
                   histVars>>

\* A drain. An internal label and a region change read the same here.
Drain(b) ==
    /\ moves < MaxMoves /\ Live(b)
    /\ life' = [life EXCEPT ![b] = "draining"]
    /\ moves' = moves + 1
    /\ UNCHANGED <<hist, cpAge, rejoins, leaseVars, shardVars, writeVars, msgs, histVars>>

Undrain(b) ==
    /\ life[b] = "draining"
    /\ life' = [life EXCEPT ![b] = "live"]
    /\ UNCHANGED <<hist, cpAge, moves, rejoins, leaseVars, shardVars, writeVars, msgs,
                   histVars>>

\* `in_memory_move`: an operator moves a live owner's shard to `c`.
OperatorMove(c) ==
    /\ moves < MaxMoves
    /\ ~Cur.release /\ Live(Cur.leader) /\ Live(c) /\ c # Cur.leader
    /\ Write(IF WaitForReport THEN Release(Cur.leader, c) ELSE Plain(c))
    /\ moves' = moves + 1
    /\ UNCHANGED <<life, cpAge, rejoins, leaseVars, shardVars, writeVars, msgs, histVars>>

DeclareDown(b) ==
    /\ Up(b) /\ cpAge[b] >= DownAfter
    /\ life' = [life EXCEPT ![b] = "down"]
    /\ UNCHANGED <<hist, cpAge, moves, rejoins, leaseVars, shardVars, writeVars, msgs,
                   histVars>>

\* `place_released`: the heartbeat reports the current release closed.
Reports(m) ==
    /\ m.gen # 0 /\ m.gen = Gen
    /\ Cur.release /\ Cur.leader = m.b
    /\ Live(Cur.succ)
    /\ Gen < MaxGen

\* A heartbeat from a broker that is up renews it, and names the successor
\* of a release it reports closed. One from a broker declared down is
\* refused.
ReceiveBeat(m) ==
    /\ m.kind = "beat"
    /\ IF Up(m.b)
       THEN /\ cpAge' = [cpAge EXCEPT ![m.b] = 0]
            /\ IF Reports(m)
               THEN /\ hist' = Append(hist, Plain(Cur.succ))
                    /\ movedAt' = Gen + 1
               ELSE UNCHANGED <<hist, movedAt>>
            /\ msgs' = (msgs \ {m}) \cup {[kind |-> "ok", b |-> m.b, age |-> m.age, gen |-> 0]}
       ELSE /\ msgs' = (msgs \ {m}) \cup {[kind |-> "reject", b |-> m.b, age |-> 0, gen |-> 0]}
            /\ UNCHANGED <<hist, cpAge, movedAt>>
    /\ UNCHANGED <<life, moves, rejoins, leaseVars, shardVars, writeVars, top, risen,
                   answered>>

\* A broker declared down registers again.
ReceiveRegister(m) ==
    /\ m.kind = "reg"
    /\ IF life[m.b] = "down" /\ rejoins < MaxRejoins
       THEN /\ life' = [life EXCEPT ![m.b] = "live"]
            /\ rejoins' = rejoins + 1
            /\ cpAge' = [cpAge EXCEPT ![m.b] = 0]
            /\ msgs' = (msgs \ {m}) \cup {[kind |-> "ok", b |-> m.b, age |-> m.age, gen |-> 0]}
       ELSE /\ msgs' = msgs \ {m}
            /\ UNCHANGED <<life, rejoins, cpAge>>
    /\ UNCHANGED <<hist, moves, leaseVars, shardVars, writeVars, histVars>>

(***************************************************************************)
(* A broker: heartbeats and its lease.                                     *)
(***************************************************************************)

Send(m) ==
    /\ Cardinality(msgs) < MaxMsgs
    /\ m \notin msgs
    /\ msgs' = msgs \cup {m}

\* Every heartbeat lists the release this broker has closed, if any.
Beat(b) ==
    /\ ~suspended[b]
    /\ Send([kind |-> "beat", b |-> b, age |-> 0, gen |-> released[b]])
    /\ UNCHANGED <<cpVars, leaseVars, shardVars, writeVars, histVars>>

Register(b) ==
    /\ ~suspended[b] /\ unconfirmed[b]
    /\ Send([kind |-> "reg", b |-> b, age |-> 0, gen |-> 0])
    /\ UNCHANGED <<cpVars, leaseVars, shardVars, writeVars, histVars>>

\* `renew_at`: anchored at the send, and never moved back. After a
\* surrender the first renewal fixes the routes it waits for: assignments
\* fetched by a request that starts after it, so the current ones.
ReceiveOk(m) ==
    /\ m.kind = "ok" /\ ~suspended[m.b]
    /\ leaseAge' = [leaseAge EXCEPT ![m.b] = Min(@, m.age)]
    /\ confirmAt' = IF unconfirmed[m.b] /\ confirmAt[m.b] = 0
                    THEN [confirmAt EXCEPT ![m.b] = Gen]
                    ELSE confirmAt
    /\ msgs' = msgs \ {m}
    /\ UNCHANGED <<cpVars, unconfirmed, suspended, suspends, shardVars, writeVars,
                   histVars>>

\* `surrender`. The heartbeat loop sends one request at a time and takes
\* only its answer, so an answer to an earlier heartbeat is never read
\* after the refusal: it goes with it.
ReceiveReject(m) ==
    /\ m.kind = "reject" /\ ~suspended[m.b]
    /\ leaseAge' = [leaseAge EXCEPT ![m.b] = Old]
    /\ unconfirmed' = [unconfirmed EXCEPT ![m.b] = TRUE]
    /\ confirmAt' = [confirmAt EXCEPT ![m.b] = 0]
    /\ msgs' = {x \in msgs \ {m} : ~(x.kind = "ok" /\ x.b = m.b)}
    /\ UNCHANGED <<cpVars, suspended, suspends, shardVars, writeVars, histVars>>

Lose(m) ==
    /\ msgs' = msgs \ {m}
    /\ UNCHANGED <<cpVars, leaseVars, shardVars, writeVars, histVars>>

\* `routes_current`, after the feed pass has applied them.
ConfirmRoutes(b) ==
    /\ ~suspended[b] /\ unconfirmed[b]
    /\ confirmAt[b] # 0 /\ applied[b] >= confirmAt[b] /\ pass[b] = NoPass
    /\ unconfirmed' = [unconfirmed EXCEPT ![b] = FALSE]
    /\ confirmAt' = [confirmAt EXCEPT ![b] = 0]
    /\ UNCHANGED <<cpVars, leaseAge, suspended, suspends, shardVars, writeVars, msgs,
                   histVars>>

(***************************************************************************)
(* A broker: the feed pass that opens and closes the group.                *)
(***************************************************************************)

\* A pass over assignment `j` is done: a release of this broker with
\* nothing open here is listed for the heartbeat.
Finish(b, j, open) ==
    /\ applied' = [applied EXCEPT ![b] = j]
    /\ released' = [released EXCEPT ![b] =
                      IF hist[j].release /\ hist[j].leader = b /\ open = 0 THEN j ELSE 0]

\* `EngineMemory::apply`, for assignment `j`, any newer than the last.
StartPass(b, j) ==
    /\ ~suspended[b] /\ pass[b] = NoPass
    /\ j \in (applied[b] + 1)..Gen
    /\ LET a == hist[j]
           serves == a.leader = b /\ ~a.release
           cur == openGen[b]
       IN \/ \* `continues_to`, or a fresh open: nothing to close.
             /\ serves /\ (cur = 0 \/ j = cur + 1)
             /\ openGen' = [openGen EXCEPT ![b] = j]
             /\ Finish(b, j, j)
             /\ UNCHANGED <<pass, abandonedBelow>>
          \/ \* Shut now; the rest of the close is its own steps.
             /\ cur # 0 /\ ~(serves /\ j = cur + 1)
             /\ openGen' = [openGen EXCEPT ![b] = 0]
             /\ pass' = [pass EXCEPT ![b] = [idx |-> j, closing |-> cur,
                                             reopen |-> IF serves THEN j ELSE 0,
                                             phase |-> "shut"]]
             /\ UNCHANGED <<applied, released, abandonedBelow>>
          \/ /\ ~serves /\ cur = 0
             /\ Finish(b, j, 0)
             /\ UNCHANGED <<openGen, pass, abandonedBelow>>
    /\ UNCHANGED <<cpVars, leaseVars, writeVars, msgs, histVars>>

\* The wait for writes in flight ended, by quiescence or `QUIESCE_BOUND`:
\* those still unanswered are abandoned.
Abandon(b) ==
    /\ ~suspended[b] /\ pass[b].phase = "shut"
    /\ abandonedBelow' = [abandonedBelow EXCEPT ![b] = Max(@, pass[b].closing + 1)]
    /\ pass' = [pass EXCEPT ![b].phase = "abandoned"]
    /\ UNCHANGED <<cpVars, leaseVars, applied, openGen, released, writeVars, msgs,
                   histVars>>

\* The close is done; a key reopened at a new generation opens now.
FinishPass(b) ==
    /\ ~suspended[b] /\ pass[b].phase = "abandoned"
    /\ openGen' = [openGen EXCEPT ![b] = pass[b].reopen]
    /\ Finish(b, pass[b].idx, pass[b].reopen)
    /\ pass' = [pass EXCEPT ![b] = NoPass]
    /\ UNCHANGED <<cpVars, leaseVars, abandonedBelow, writeVars, msgs, histVars>>

(***************************************************************************)
(* A broker: writes.                                                       *)
(***************************************************************************)

\* The memory group's admission: the gate's generation, and the lease on
\* the clock.
Admit(b) ==
    /\ ~suspended[b] /\ writes < MaxWrites
    /\ CanAdmit(b)
    /\ inflight' = [inflight EXCEPT ![b] = @ \cup {openGen[b]}]
    /\ writes' = writes + 1
    /\ risen' = (risen /\ openGen[b] >= top)
    /\ top' = Max(top, openGen[b])
    /\ UNCHANGED <<cpVars, leaseVars, shardVars, msgs, answered, movedAt>>

\* The memory group's answer check, then the reply. A refused write is
\* answered with the
\* refusal, which is not an answer to the write.
Answer(b, g) ==
    /\ ~suspended[b]
    /\ inflight' = [inflight EXCEPT ![b] = @ \ {g}]
    /\ answered' = IF Passes(b, g) THEN answered \cup {<<b, g>>} ELSE answered
    /\ UNCHANGED <<cpVars, leaseVars, shardVars, writes, msgs, top, risen, movedAt>>

Next ==
    \/ Tick
    \/ Place
    \/ \E b \in Brokers :
          \/ Drain(b) \/ Undrain(b) \/ OperatorMove(b) \/ DeclareDown(b)
          \/ Suspend(b) \/ Wake(b)
          \/ Beat(b) \/ Register(b) \/ ConfirmRoutes(b)
          \/ \E j \in 1..MaxGen : StartPass(b, j)
          \/ Abandon(b) \/ FinishPass(b)
          \/ Admit(b)
          \/ \E g \in inflight[b] : Answer(b, g)
    \/ \E m \in msgs :
          \/ ReceiveBeat(m) \/ ReceiveRegister(m) \/ ReceiveOk(m) \/ ReceiveReject(m)
          \/ Lose(m)

Spec == Init /\ [][Next]_vars

(***************************************************************************)
(* Properties.                                                             *)
(***************************************************************************)

Gens == 0..MaxGen
Ages == 0..Old
Assignment == [leader : Brokers, release : BOOLEAN, succ : Brokers]
Msg == [kind : {"beat", "reg", "ok", "reject"}, b : Brokers, age : Ages, gen : Gens]

TypeOK ==
    /\ hist \in Seq(Assignment) /\ Len(hist) \in 1..MaxGen
    /\ life \in [Brokers -> {"live", "draining", "down"}]
    /\ cpAge \in [Brokers -> Ages]
    /\ moves \in 0..MaxMoves
    /\ rejoins \in 0..MaxRejoins
    /\ leaseAge \in [Brokers -> Ages]
    /\ unconfirmed \in [Brokers -> BOOLEAN]
    /\ confirmAt \in [Brokers -> Gens]
    /\ suspended \in [Brokers -> BOOLEAN]
    /\ suspends \in 0..MaxSuspends
    /\ applied \in [Brokers -> 1..MaxGen]
    /\ openGen \in [Brokers -> Gens]
    /\ pass \in [Brokers -> [idx : Gens, closing : Gens, reopen : Gens,
                             phase : {"none", "shut", "abandoned"}]]
    /\ abandonedBelow \in [Brokers -> 0..(MaxGen + 1)]
    /\ released \in [Brokers -> Gens]
    /\ inflight \in [Brokers -> SUBSET (1..MaxGen)]
    /\ writes \in 0..MaxWrites
    /\ msgs \subseteq Msg /\ Cardinality(msgs) <= MaxMsgs
    /\ top \in Gens /\ risen \in BOOLEAN
    /\ answered \subseteq (Brokers \X (1..MaxGen))
    /\ movedAt \in Gens

\* At no state do two groups of the shard both admit or answer a write.
AtMostOneAdmitting ==
    \A x, y \in Brokers : x # y => ~(Serving(x) /\ Serving(y))

\* Every group admits at a generation above every earlier group's. Taken at
\* admission, not at the open: a broker whose lease has lapsed can still
\* open an older assignment from its feed, and admits nothing there.
GenerationsRise == risen

\* Witness: the first owner answered a write, then a report placed the
\* successor, which answered one too.
NeverMoves ==
    ~(/\ movedAt # 0
      /\ <<First, 1>> \in answered
      /\ \E x \in answered : x[2] = movedAt)

=============================================================================
