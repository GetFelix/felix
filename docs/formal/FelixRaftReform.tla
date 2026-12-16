--------------------------- MODULE FelixRaftReform ---------------------------
(***************************************************************************)
(* Re-forming a Raft group by the operator's command, as                   *)
(* docs/per-shard-raft.md decides it ("Re-forming a group", "Shards with   *)
(* one replica", Questions 10 and 13).                                     *)
(*                                                                         *)
(* A group id carries a group epoch that starts at 0. A member id is a     *)
(* broker and a copy id. A copy whose disk was lost or restored rotates:   *)
(* it has a new id that never voted, and keeps what is left of its log as  *)
(* plain records. A group that lost a majority of its voters that way      *)
(* cannot elect. Nothing repairs it automatically. An operator runs one    *)
(* command, and the model has it as these steps:                           *)
(*                                                                         *)
(*   Plan       -- the dry run. It lists every broker the control plane    *)
(*                 has placed for the group in its epoch, removed ones     *)
(*                 included, and reads each copy that is not declared      *)
(*                 dead: copy id, last log id, newest membership. It       *)
(*                 refuses while a listed copy leads, or while a copy      *)
(*                 names a voter that is neither listed nor declared dead. *)
(*                 It changes nothing.                                     *)
(*   Stop       -- apply. A listed copy stops its member behind a durable  *)
(*                 marker, unless a listed copy leads by now.              *)
(*   Reform     -- apply. Every listed copy that is not dead is stopped    *)
(*                 and is read again, and what it holds now must be what   *)
(*                 the plan showed. Then the control plane writes the next *)
(*                 epoch by compare-and-swap: the base is the highest last *)
(*                 log id read, padded with a gap up to the offset floor,  *)
(*                 and the voters are the copies that hold the base. When  *)
(*                 no copy read holds the floor's log id, the base is the  *)
(*                 longest log a copy can vouch for, and padded: a copy's  *)
(*                 whole log if its last log id has the floor's epoch and  *)
(*                 term, else its log up to the commit index it saved.     *)
(*   StartEpoch -- members start at the new epoch from the base. Messages  *)
(*                 carry the epoch.                                        *)
(*                                                                         *)
(* No answer of a copy is stored between runs. A plan holds what the       *)
(* operator saw, and Reform uses only what it reads after the stop.        *)
(*                                                                         *)
(* The control plane places a broker before the leader sends it anything,  *)
(* and a move's target before the leader proposes the change (Place). A    *)
(* broker stays placed until the leader reports the change that removes it *)
(* as committed (Unplace). The control plane also keeps every broker it    *)
(* placed in the epoch, and Unplace does not remove one from that record:  *)
(* a removed voter's disk can hold the newest acknowledged records. The    *)
(* leader reports its commit offset, and the control plane keeps the       *)
(* highest as the floor (ReportFloor). The floor is a log id: the index    *)
(* and the epoch and term of the entry there. Every copy keeps its commit  *)
(* index on disk. It can lag the leader's, never pass it, and a restart    *)
(* keeps it. A copy refuses an append that would cut its log below it.     *)
(*                                                                         *)
(* Why the floor needs the term (issue 2402): the copy left after two      *)
(* disks are lost can hold an entry of an older term that never committed, *)
(* at an offset a later leader acknowledged with another record. Its log   *)
(* reaches the floor's index without holding the floor's entry. Such a log *)
(* is cut to the commit index a copy saved, since everything up to it is   *)
(* committed. If any copy read holds the floor's entry, the highest copy   *)
(* does too, and it agrees with every committed entry up to the floor.     *)
(*                                                                         *)
(* A saved commit index can lag, so cutting every log there would lose     *)
(* records a copy still holds. A log that ends below the floor's index in  *)
(* an entry of the floor's epoch and term is kept whole: one leader wrote  *)
(* both entries into one log, so by log matching the copy's log is a       *)
(* prefix of the log the floor's entry committed in.                       *)
(*                                                                         *)
(* A restored copy of a shard with one replica starts by itself            *)
(* (SelfStart): it is the only placed broker, so no other disk can hold a  *)
(* newer record.                                                           *)
(*                                                                         *)
(* With Alone, a standalone broker's group of one re-forms itself after a  *)
(* relaxed crash: a power cut rotates the copy as a restore (a new storage *)
(* id) and its saved commit can lag what it synced, since it is written at *)
(* most once a second. "whole" vouches for each copy's whole log, as no    *)
(* other disk can hold a newer record; "commit" keeps the usual rule, cut  *)
(* to the saved commit, and loses synced records (KeptLossBound).          *)
(* The plan, the stop, the epoch write and the start are separate steps,   *)
(* so a second power cut can fall between any two of them or after a       *)
(* finished re-form. A cut after the write and before the start rotates    *)
(* the copy the epoch named: here it starts as a learner and the group     *)
(* re-forms once more. The broker instead replaces its unstarted plan      *)
(* under the same epoch. Both read the same kept copies and start above    *)
(* the same reservations, and nothing was served under the unstarted one.  *)
(*                                                                         *)
(* Membership inside an epoch changes through a joint configuration, and a *)
(* member uses the newest membership in its log, committed or not.         *)
(*                                                                         *)
(* With Purges, a copy with kept copies can snapshot its committed prefix  *)
(* (Snapshot) and purge its log up to the snapshot (Purge, issue 2689).    *)
(* The snapshot's metadata holds the newest membership at or below the     *)
(* snapshot's last index, which can be above the purge point. The re-form  *)
(* reads the memberships above the purge point from the log and that one   *)
(* from the snapshot (ReadCfgIdx, raft_copy/report.rs epoch_memberships).  *)
(* A purge hides the older ones. With OrdersLost the control plane can     *)
(* lose its list of ordered targets (LoseOrdered), and the re-form then    *)
(* has only the seed and what the copies it read hold.                     *)
(*                                                                         *)
(* With Abandon, an operator gives the log up when every copy is gone      *)
(* ("Abandoning a lost group"). In one store step, refused unless every    *)
(* broker placed in the epoch or named by the assignment is declared dead, *)
(* the control plane writes the next epoch with an empty base and no       *)
(* source copy, on one live broker. Its first index is above the floor,    *)
(* above every earlier epoch's first index and on the restore time line.   *)
(* A broker declared dead can come back with its copy as it was            *)
(* (Comeback). Two broker guards go with it: only a blank copy that is the *)
(* new epoch's one voter starts it, at the first index and never from      *)
(* index 0, and a copy behind an abandoned epoch does not open, so it      *)
(* takes no step.                                                          *)
(*                                                                         *)
(* Checked:                                                                *)
(*                                                                         *)
(*   AckedSurvive       -- an acknowledged record is in the base of every  *)
(*                         later epoch and in the log of every later       *)
(*                         leader, unless it is a documented loss: at the  *)
(*                         re-form no disk held it any more, not counting  *)
(*                         the disks of brokers declared dead, or no copy  *)
(*                         held the floor's entry and no disk that held    *)
(*                         the record could vouch for it. Lost disks and   *)
(*                         dead brokers are the two ways to get there.     *)
(*                         With Kept a loss is any record no copy read     *)
(*                         vouched for; KeptLossBound bounds that.         *)
(*   KeptLossBound      -- with Kept, in an unmarked group where no vote   *)
(*                         that a majority reached is above every entry    *)
(*                         read, no record a read copy holds below its     *)
(*                         epoch's cap is lost.                            *)
(*   StateMachineSafety -- no index is committed with two different        *)
(*                         entries, in one epoch or across epochs, except  *)
(*                         over a documented loss.                         *)
(*   OneLeaderPerTerm   -- no term of an epoch elects two brokers.         *)
(*   NothingLost        -- no documented loss at all. Holds when no disk   *)
(*                         is lost and no broker is declared dead.         *)
(*   OffsetNeverReused  -- StateMachineSafety without the exception: no    *)
(*                         offset is given out with two records. A gap is  *)
(*                         not a record.                                   *)
(*   ElectedGroupLeftAlone -- no copy is stopped while a broker leads its  *)
(*                         epoch: apply skips a group that elected after   *)
(*                         the plan.                                       *)
(*   LossNeedsLostDisk  -- a re-form loses a record only if no disk held   *)
(*                         it. Holds with one term: there a copy can vouch *)
(*                         for everything it holds.                        *)
(*   BootIsRecorded     -- the first voters a member has for its epoch are *)
(*                         the ones the control plane recorded for it.     *)
(*   PlacedIsRecorded   -- every broker a membership of the current epoch  *)
(*                         names is in the control plane's record of the   *)
(*                         brokers placed in the epoch.                    *)
(*   AbandonedNotLed    -- no live broker leads an epoch behind an         *)
(*                         abandoned one: with OneLeaderPerTerm, the shard *)
(*                         has one leader.                                 *)
(*   LossReported       -- the jump in offsets at an epoch's start is      *)
(*                         reported whole: offsets from the base's next    *)
(*                         offset to the floor as lost in re-form, the     *)
(*                         rest as skipped by re-form. Every acknowledged  *)
(*                         record the base lost below the floor is in the  *)
(*                         lost part, and nothing above the floor is.      *)
(*   ReservedCovers     -- every offset a copy counted toward a commit is  *)
(*                         below a reservation that copy synced, so no     *)
(*                         re-form gives it out again. An action property. *)
(*                                                                         *)
(* Each knob removes one rule:                                             *)
(*                                                                         *)
(*   ReformBeforeAll    -- the command goes on while a placed broker has   *)
(*                         not answered and is not declared dead.          *)
(*   EpochNotChecked    -- a member takes an append from another epoch.    *)
(*   ReportNotPromise   -- copies are read without being stopped.          *)
(*   PlanNotRechecked   -- apply uses the list and the answers of the      *)
(*                         plan, and does not read the copies again.       *)
(*   RotatedNotWaited   -- a rotated copy is not read.                     *)
(*   RetireNotDurable   -- a restart forgets the stop marker.              *)
(*   VoteByBroker       -- a vote counts as read when any copy of its      *)
(*                         broker was read, as if keyed by broker (#2671). *)
(*   BaseNotHighest     -- the base is any copy's log.                     *)
(*   NoCas              -- the command does not compare the epoch.         *)
(*   SoloPlacedTwo      -- a restored copy starts by itself although a     *)
(*                         second broker is placed.                        *)
(*   StopNotRechecked   -- apply stops a copy although a listed copy       *)
(*                         leads.                                          *)
(*   PlacedForgotten    -- the list is the brokers placed now: a broker    *)
(*                         drops off once the change that removes it       *)
(*                         commits.                                        *)
(*   FloorIndexOnly     -- the floor is an offset with no term, and a base *)
(*                         is never cut (issue 2402).                      *)
(*   CutToCommit        -- a cut base ends at the saved commit index even  *)
(*                         on a copy whose last log id has the floor's     *)
(*                         epoch and term.                                 *)
(*                                                                         *)
(*   Abandon            -- "off", or "on" for the design. Each other value *)
(*                         removes one rule: "outside" checks the dead set *)
(*                         in a step before the write, "floor" puts the    *)
(*                         first index just above the floor, "zero" has    *)
(*                         the blank copy form from index 0, and "open"    *)
(*                         lets a copy behind the abandoned epoch open.    *)
(*                                                                         *)
(* Five more are set by override in a cfg, so the other cfgs stay as they  *)
(* are:                                                                    *)
(*                                                                         *)
(*   Campaigns      -- FALSE, or CampaignsOn: a voter can stand for        *)
(*                     election and lose, keeping the vote it gave itself  *)
(*                     (Campaign).                                         *)
(*   LoneVoteCounts -- FALSE, or LoneVoteCountsOn: removes a rule. Every   *)
(*                     vote read counts toward T, not only one a majority  *)
(*                     of some voter set reached (#3351).                  *)
(*   Purges         -- FALSE, or PurgesOn: a copy can snapshot and purge   *)
(*                     its log below the snapshot (Snapshot, Purge).       *)
(*   OrdersLost     -- FALSE, or OrdersLostOn: the control plane marks the *)
(*                     epoch's ordered targets lost (LoseOrdered), as an   *)
(*                     import or the list's cap does. vouch.rs then marks  *)
(*                     the plan (voter_sets), and is_alone reads no        *)
(*                     ordered target.                                     *)
(*   EarlierBound   -- FALSE, or EarlierBoundOn: an epoch's first index is *)
(*                     at or above every earlier epoch's, as the code      *)
(*                     holds it (raft_copy/vouch.rs, plan_reform_as; the   *)
(*                     control plane's start_reformed_epoch). Without it a *)
(*                     copy rotated below an earlier base starts the group *)
(*                     by itself under an index that epoch served (#3410). *)
(*                     With Batch the bound is on unless EarlierNotBound.  *)
(*                                                                         *)
(* Batch entries (docs/raft-batch-entries-design.md) are set by override   *)
(* too. Without them every entry takes one offset and the offset is the    *)
(* index, as the code does today:                                          *)
(*                                                                         *)
(*   Batch           -- FALSE, or BatchOn: a record entry holds 1 to       *)
(*                      MaxBatch records, a new leader appends a blank     *)
(*                      entry, and blank, membership and gap entries take  *)
(*                      no offset. An entry's offset is derived from the   *)
(*                      log: where the entry before it ends. The floor and *)
(*                      every reservation carry an offset beside the       *)
(*                      index, and an epoch starts at a first index and a  *)
(*                      first offset, each the highest of its own bounds.  *)
(*                      A jump in offsets the index padding does not carry *)
(*                      is one more gap entry that takes the jump, where   *)
(*                      the frame stamps it on the epoch's first entry.    *)
(*   MaxBatch        -- 1, or MaxBatchTwo.                                 *)
(*   OffsetBounds    -- "offsets" is the design. Each other value removes  *)
(*                      a rule: "index" keeps reservations in indexes and  *)
(*                      starts the epoch's offsets at its first index, as  *)
(*                      step 4 of the design does; "base" starts them at   *)
(*                      the base's next offset, as a member that derives   *)
(*                      the start from its base instead of the epoch       *)
(*                      record would.                                      *)
(*   LostNotReported -- removes a rule: the whole jump is reported as      *)
(*                      skipped by re-form, none of it as lost.            *)
(*   EarlierNotBound -- removes a rule: an epoch's first index and first   *)
(*                      offset are not held above every earlier epoch's.   *)
(*   Switch          -- FALSE, or SwitchOn, with Batch and MaxBatch 1: the *)
(*                      offset switch. A leader may propose the marker;    *)
(*                      above it an entry with no record takes no offset.  *)
(*                      A gap keeps one offset per index. GapZero removes  *)
(*                      that rule: the gap follows the marker's rule.      *)
(*   OffsetsGate     -- FALSE, or OffsetsGateOn, with Switch: the fleet    *)
(*                      finalized raft_reform_offsets. A re-form of more   *)
(*                      than one broker starts its epoch at the highest of *)
(*                      the offset bounds raft_copy/vouch.rs reads: the    *)
(*                      floor's next offset, every reservation's, every    *)
(*                      earlier first offset and every copy read's next    *)
(*                      offset, as its survey reports it. Its gap takes no *)
(*                      offset, and one more gap entry takes the jump to   *)
(*                      the first offset, as above. A group of one pads as *)
(*                      before.                                            *)
(*                      GateNoReserve removes a rule: the reservations are *)
(*                      not among the bounds.                              *)
(*   AloneOffsets    -- FALSE, or Yes, with OffsetsGate: a group of one    *)
(*                      plans its first offset from the offset bounds too, *)
(*                      as it must once an entry holds several records.    *)
(*                      Without it a group of one pads one offset per gap  *)
(*                      index, which is safe only while MaxBatch is 1.     *)
(*   ReserveStep     -- 0, or ReserveStepOne: a raise of raft-reserved     *)
(*                      goes that far past the write, and only a write the *)
(*                      reservation does not cover raises it, in index or  *)
(*                      in offset (raft_log/reserved.rs STEP). 0 reserves  *)
(*                      exactly what was written.                          *)
(*   ReserveFromIndex -- removes a rule, with ReserveStep: the raise takes *)
(*                      its offset bound from the index, index + STEP, and *)
(*                      is skipped once the index is covered, as           *)
(*                      Reservation::through_index does. An entry of more  *)
(*                      records than the step outruns it.                  *)
(*                                                                         *)
(* Three constants are not knobs:                                          *)
(*                                                                         *)
(*   WaitPlaced -- TRUE: the command lists the placed brokers. FALSE: it   *)
(*                 lists the voters in the control plane's own record of   *)
(*                 the membership, which leaves out a move's target and a  *)
(*                 learner (issue 2311).                                   *)
(*   Floor      -- "trailing" is the design: the floor is the last commit  *)
(*                 offset a leader reported. "exact" has every commit      *)
(*                 reported at once, which the design does not do.         *)
(*                 "none" has no floor (issue 2305).                       *)
(*   DeadRuns   -- FALSE: a broker declared dead is gone. TRUE: the        *)
(*                 declaration is wrong and the broker keeps running in    *)
(*                 the old epoch.                                          *)
(*                                                                         *)
(* Abstracted: storage is a log and a rotation that cuts it to any prefix  *)
(* (FelixRaft.tla has the fsync rules; a power cut does not rotate). An    *)
(* election is one step over a quorum. An append is one step between two   *)
(* brokers, plus a bounded set of in-flight appends that can arrive late   *)
(* and more than once. A leader commits only entries of its own term, can  *)
(* step down at any step, and does not propose its own removal. It sends   *)
(* to the brokers its newest membership names and to placed brokers no     *)
(* membership of the epoch has named, which are learners. The command      *)
(* reads whole logs where the design reads last log ids. The read after    *)
(* the stop and the write of the base are one step, so a disk lost between *)
(* the two is not modelled. A removed copy keeps its directory: its        *)
(* deletion is in FelixRaftPlacement.tla. How a copy stopped by an apply   *)
(* that did not finish comes back is not decided (issue 2403); here it     *)
(* rotates. An unreachable broker is one that takes no step, and the scope *)
(* of the command is one group.                                            *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Brokers,
    InitBrokers,        \* brokers of the first voter set, all placed
    None,
    MaxEpoch,
    MaxTerm,
    MaxWrites,
    MaxChangeSteps,     \* 0, 2 for one move, or 4 for a move and the move back
    ChangeOut,          \* broker the change removes
    ChangeIn,           \* broker the change adds
    MaxPlace,           \* brokers the control plane places after the start
    MaxRotations,
    MaxRejoins,
    MaxRestarts,
    MaxMsgs,
    MaxPlans,
    MaxDead,
    DeadRuns,
    WaitPlaced,
    Floor,
    ReformBeforeAll,
    EpochNotChecked,
    ReportNotPromise,
    PlanNotRechecked,
    RotatedNotWaited,
    RetireNotDurable,
    VoteByBroker,
    BaseNotHighest,
    NoCas,
    SoloPlacedTwo,
    StopNotRechecked,
    PlacedForgotten,
    FloorIndexOnly,
    CutToCommit,
    Kept,               \* rotations keep every copy whole, and the re-form reads them all
    Alone,              \* "off", "whole" or "commit": a group of one re-forms itself
    Reserve,            \* "every", "leader" or "none": who reserves before its write counts
    MaxCuts,
    MaxReturns,
    Abandon             \* "off", "on", or a knob: "outside", "floor", "zero", "open"

VARIABLES
    ep,         \* group epoch of the broker's member
    cid,        \* copy id
    term,       \* highest term voted in or heard of, per epoch
    role,
    log,
    commit,     \* commit index, saved on each copy's disk
    match,      \* a leader's record of what each voter acknowledged
    retired,    \* the stop marker for the member's epoch
    boot,       \* first voters of the member's epoch, as the control plane recorded them
    msgs,       \* appends in flight
    cpEpoch,
    cpMem,      \* the control plane's own record of the membership
    ordered,    \* targets the control plane ordered, by epoch, recorded before the leader is asked
    placed,     \* brokers the control plane has placed for the group
    everPlaced, \* brokers the control plane has placed in the epoch, removed ones too
    dead,       \* brokers declared dead
    cpFloor,    \* log id of the highest commit the control plane has stored
    plans,      \* dry runs: epoch, and what each copy read held
    forms,      \* epochs written: epoch, base, voters, whether the base was cut
    acked,      \* history: entries committed, by epoch, term and index
    lost,       \* history: documented losses at a re-form (see AckedSurvive)
    elected,    \* history: epoch, term, broker
    writes, steps, places, rotations, rejoins, restarts,
    keptLogs,   \* the copies a broker's rotations kept (Kept)
    synced,     \* how far the current copy's log is on disk (Kept)
    reserve,    \* the index and next offset the current copy reserved, synced (Kept)
    cuts, returns,
    snap        \* the current copy's snapshot: its last index (at) and the purge point (pg) (Purges)

diskVars == <<keptLogs, synced, reserve, cuts, returns, snap>>

vars == <<ep, cid, term, role, log, commit, match, retired, boot, msgs,
          cpEpoch, cpMem, ordered, placed, everPlaced, dead, cpFloor, plans, forms, acked, lost,
          elected, writes, steps, places, rotations, rejoins, restarts, diskVars>>

Mid(b) == <<b, cid[b]>>
Simple(V) == [o |-> V, n |-> V]
Sets(c) == {c.o, c.n}
Voters(c) == c.o \cup c.n
Named(c) == {m[1] : m \in Voters(c)}
InitConfig == Simple({<<b, 0>> : b \in InitBrokers})

\* In `ordered`, the mark that epoch e's list of targets was lost (LoseOrdered).
LostMark == Simple({})
OrderedLost(e) == [e |-> e, v |-> LostMark] \in ordered

\* First voters the membership change does not single out are interchangeable.
Symm == Permutations(InitBrokers \ {ChangeOut, ChangeIn})

Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b

IsPrefix(s, t) == Len(s) <= Len(t) /\ \A j \in 1..Len(s) : s[j] = t[j]

CommonPrefix(s, t) ==
    LET m == Min(Len(s), Len(t))
        n == CHOOSE k \in 0..m :
                /\ \A j \in 1..k : s[j] = t[j]
                /\ k = m \/ s[k + 1] # t[k + 1]
    IN SubSeq(s, 1, n)

Has(l, x) == x.i <= Len(l) /\ l[x.i] = x.ent

\* Batch entries, set by override in a cfg (see the header).
Batch == FALSE
BatchOn == TRUE
MaxBatch == 1
MaxBatchTwo == 2
OffsetBounds == "offsets"
OffsetBoundsIndex == "index"
OffsetBoundsBase == "base"
LostNotReported == FALSE
EarlierNotBound == FALSE
\* The offset switch, set by override (see the header). It needs Batch.
Switch == FALSE
SwitchOn == TRUE
GapZero == FALSE
\* The fleet gate for offset bounds, set by override (see the header).
OffsetsGate == FALSE
OffsetsGateOn == TRUE
GateNoReserve == FALSE
\* A group of one plans in offsets too, set by override (see the header).
AloneOffsets == FALSE

\* Snapshot purges and a lost list of ordered targets, set by override in a
\* cfg (see the header).
Purges == FALSE
PurgesOn == TRUE
OrdersLost == FALSE
OrdersLostOn == TRUE
NoSnap == [at |-> 0, pg |-> 0]
Yes == TRUE

\* What an entry that holds no record takes.
ZeroN == IF Batch THEN 0 ELSE 1

\* With Switch, what an entry with no record takes when appended after `l`:
\* one offset below the marker, none after it. The rule comes from
\* the log, so a cut that drops the marker drops the rule.
HasMarker(l) == \E j \in 1..Len(l) : l[j].k = "marker"
NoRecN(l) == IF Switch THEN (IF HasMarker(l) THEN 0 ELSE 1) ELSE ZeroN
\* A gap pads indexes a lost tail may have used, and before or after the
\* marker each took at most one offset. So with Switch every gap index
\* keeps one offset, the code's `+ (first - after.index)`. GapZero lets the
\* gap follow the rule instead, the +0 the design rejected.
GapN(base) == IF Switch /\ ~(GapZero /\ HasMarker(base)) THEN 1 ELSE ZeroN

RECURSIVE SumN(_)
SumN(l) == IF l = <<>> THEN 0 ELSE Head(l).n + SumN(Tail(l))

\* The offset after a log, and the offset of entry i: where the entry
\* before it ends. Without Batch every entry takes one, so it is the index.
NextOffOf(l) == IF Batch THEN 1 + SumN(l) ELSE Len(l) + 1
Off(l, i) == NextOffOf(SubSeq(l, 1, i - 1))

\* A log id: an index, and the epoch and term of the entry there.
LogId(l, i) == [i |-> i, e |-> l[i].e, t |-> l[i].t]
\* The floor adds the next offset after the entry.
FloorAt(l, i) == [i |-> i, e |-> l[i].e, t |-> l[i].t, o |-> NextOffOf(SubSeq(l, 1, i))]
NoFloor == [i |-> 0, e |-> 0, t |-> 0, o |-> 1]
\* A gap a later re-form padded up to the floor stands for the floor's entry:
\* everything up to it is that epoch's base, which is committed.
HoldsFloor(l) ==
    \/ cpFloor.i = 0
    \/ /\ cpFloor.i <= Len(l)
       /\ \/ LogId(l, cpFloor.i) = [i |-> cpFloor.i, e |-> cpFloor.e, t |-> cpFloor.t]
          \/ l[cpFloor.i].k = "gap" /\ l[cpFloor.i].e > cpFloor.e

\* A reservation: an index and the next offset past it. "index" keeps only
\* the index and reads it as an offset.
NoRes == [i |-> 0, o |-> 1]
ResAt(l, i) ==
    [i |-> i, o |-> IF OffsetBounds = "index" THEN i + 1 ELSE NextOffOf(SubSeq(l, 1, i))]
RaiseRes(r, x) == [i |-> Max(r.i, x.i), o |-> Max(r.o, x.o)]

\* The raft-reserved raise a write through entry i of l makes, set by
\* override (see the header). With ReserveStep 0 it reserves exactly what
\* was written. Above 0 a raise happens only when the reservation does not
\* cover the write, and goes ReserveStep past it: past the entry's index
\* and past its end offset. ReserveFromIndex takes the offset bound from
\* the index instead, one offset per entry, and raises only for the index.
ReserveStep == 0
ReserveStepOne == 1
ReserveFromIndex == FALSE
Reserved(r, l, i) ==
    LET x == ResAt(l, i) IN
    IF ReserveStep = 0 THEN RaiseRes(r, x)
    ELSE IF ReserveFromIndex
    THEN IF r.i >= i THEN r
         ELSE RaiseRes(r, [i |-> i + ReserveStep, o |-> i + ReserveStep + 1])
    ELSE IF r.i >= x.i /\ r.o >= x.o THEN r
         ELSE RaiseRes(r, [i |-> x.i + ReserveStep, o |-> x.o + ReserveStep])

LastKey(l) == IF Len(l) = 0 THEN <<0, 0>> ELSE <<l[Len(l)].e, l[Len(l)].t>>
KeyLess(k1, k2) == k1[1] < k2[1] \/ (k1[1] = k2[1] /\ k1[2] < k2[2])

\* Raft's election restriction, on the last log id.
UpToDate(a, b) ==
    \/ KeyLess(LastKey(b), LastKey(a))
    \/ LastKey(a) = LastKey(b) /\ Len(a) >= Len(b)

\* The newest membership entry of this epoch in the log, committed or not.
\* Entries of an earlier epoch are plain records.
CfgIdx(l, e) == {j \in 1..Len(l) : l[j].k = "cfg" /\ l[j].e = e}

ConfigIn(l, e, start) ==
    LET idx == CfgIdx(l, e)
    IN IF idx = {} THEN start
       ELSE l[CHOOSE j \in idx : \A h \in idx : h <= j].v

Config(b) == ConfigIn(log[b], ep[b], boot[b])

LastCfgIndex(b) ==
    LET idx == CfgIdx(log[b], ep[b])
    IN IF idx = {} THEN 0 ELSE CHOOSE j \in idx : \A h \in idx : h <= j

\* Brokers some membership of the member's epoch has named.
EverNamed(b) ==
    Named(boot[b]) \cup UNION {Named(log[b][j].v) : j \in CfgIdx(log[b], ep[b])}

\* Who a leader sends appends to: the brokers its newest membership names,
\* and learners. A removed voter gets nothing more.
SendsTo(l, f) ==
    /\ f \in placed
    /\ f \in Named(Config(l)) \/ f \notin EverNamed(l)

\* Q is a set of brokers whose current copies answered.
Quorum(c, Q) ==
    \A S \in Sets(c) :
        2 * Cardinality({m \in S : m[1] \in Q /\ m = Mid(m[1])}) > Cardinality(S)

\* A leader counts the acknowledgements it recorded, which may be from a
\* copy that has rotated since.
AckQuorum(c, l, Q) ==
    \A S \in Sets(c) :
        2 * Cardinality({m \in S : m[1] \in Q /\ (m[1] = l => m = Mid(l))})
            > Cardinality(S)

Abandoned(f) == "abandon" \in f.why

\* A copy that holds nothing: no entry, no vote, no stop marker.
Blank(b) == log[b] = <<>> /\ term[b] = 0 /\ ~retired[b]

\* A copy whose epoch is behind an abandoned one is never opened. The blank
\* copy the abandoned epoch names as its voter is the one that starts it.
Fenced(b) ==
    /\ Abandon # "open"
    /\ \E f \in forms :
        Abandoned(f) /\ f.e > ep[b] /\ ~(Mid(b) \in f.voters /\ Blank(b))

\* A broker declared dead takes no step, unless the declaration is wrong.
Alive(b) == (DeadRuns \/ b \notin dead) /\ ~Fenced(b)

Init ==
    /\ ep = [b \in Brokers |-> 0]
    /\ cid = [b \in Brokers |-> 0]
    /\ term = [b \in Brokers |-> 0]
    /\ role = [b \in Brokers |-> "follower"]
    /\ log = [b \in Brokers |-> <<>>]
    /\ commit = [b \in Brokers |-> 0]
    /\ match = [b \in Brokers |-> [f \in Brokers |-> 0]]
    /\ retired = [b \in Brokers |-> FALSE]
    /\ boot = [b \in Brokers |-> InitConfig]
    /\ msgs = {}
    /\ cpEpoch = 0
    /\ cpMem = InitConfig
    /\ ordered = {}
    /\ placed = InitBrokers
    /\ everPlaced = InitBrokers
    /\ dead = {}
    /\ cpFloor = NoFloor
    /\ plans = {}
    /\ forms = {}
    /\ acked = {}
    /\ lost = {}
    /\ elected = {}
    /\ writes = 0 /\ steps = 0 /\ places = 0
    /\ rotations = 0 /\ rejoins = 0 /\ restarts = 0
    /\ keptLogs = [b \in Brokers |-> {}]
    /\ synced = [b \in Brokers |-> 0]
    /\ reserve = [b \in Brokers |-> NoRes]
    /\ cuts = 0 /\ returns = 0
    /\ snap = [b \in Brokers |-> NoSnap]

cpVars == <<cpEpoch, cpMem, ordered, placed, everPlaced, dead, cpFloor, plans, forms, lost>>
counters == <<writes, steps, places, rotations, rejoins, restarts>>

--------------------------------------------------------------------------------
\* Raft inside one epoch.

Elect(b, Q) ==
    /\ b \in Q
    /\ term[b] < MaxTerm
    /\ Mid(b) \in Voters(Config(b))
    /\ Quorum(Config(b), Q)
    /\ \A q \in Q :
        /\ Alive(q)
        /\ ep[q] = ep[b]
        /\ ~retired[q]
        /\ term[q] <= term[b]
        /\ UpToDate(log[b], log[q])
    /\ term' = [q \in Brokers |-> IF q \in Q THEN term[b] + 1 ELSE term[q]]
    /\ role' = [q \in Brokers |->
                    IF q = b THEN "leader" ELSE IF q \in Q THEN "follower" ELSE role[q]]
    /\ match' = [match EXCEPT ![b] = [f \in Brokers |-> 0]]
    /\ elected' = elected \cup {[e |-> ep[b], t |-> term[b] + 1, b |-> b]}
    \* With Batch the new leader's blank entry, which takes no offset.
    /\ log' = IF Batch
              THEN [log EXCEPT ![b] = Append(@, [e |-> ep[b], t |-> term[b] + 1, k |-> "blank", v |-> 0,
                                                    n |-> IF Switch THEN NoRecN(@) ELSE 0])]
              ELSE log
    /\ UNCHANGED <<ep, cid, commit, retired, boot, msgs, acked>>
    /\ UNCHANGED <<cpVars, counters>>
    /\ UNCHANGED diskVars

Leads(l) == role[l] = "leader" /\ ~retired[l] /\ Alive(l)

Campaigns == FALSE
CampaignsOn == TRUE

\* A voter stands for election and loses. Its vote for itself in the next
\* term is persisted though no quorum followed, so a vote can sit above
\* every entry with no leader behind it (#3351).
Campaign(b) ==
    /\ Campaigns
    /\ Alive(b)
    /\ ~retired[b]
    /\ role[b] = "follower"
    /\ term[b] < MaxTerm
    /\ Mid(b) \in Voters(Config(b))
    /\ term' = [term EXCEPT ![b] = @ + 1]
    /\ UNCHANGED <<ep, cid, role, log, commit, match, retired, boot, msgs, acked, elected>>
    /\ UNCHANGED <<cpVars, counters>>
    /\ UNCHANGED diskVars

ClientWrite(l) ==
    /\ Leads(l)
    /\ writes < MaxWrites
    /\ writes' = writes + 1
    /\ \E n \in 1..MaxBatch :
        log' = [log EXCEPT ![l] =
                Append(@, [e |-> ep[l], t |-> term[l], k |-> "rec", v |-> writes + 1, n |-> n])]
    /\ UNCHANGED <<ep, cid, term, role, commit, match, retired, boot, msgs, acked, elected>>
    /\ UNCHANGED <<cpVars, steps, places, rotations, rejoins, restarts>>
    /\ UNCHANGED diskVars

\* The offset switch's marker. A leader whose log holds none proposes it;
\* it takes no offset, as no entry with no record does from it on.
ProposeMarker(l) ==
    /\ Switch
    /\ Leads(l)
    /\ ~HasMarker(log[l])
    /\ log' = [log EXCEPT ![l] = Append(@, [e |-> ep[l], t |-> term[l], k |-> "marker", v |-> 0, n |-> 0])]
    /\ UNCHANGED <<ep, cid, term, role, commit, match, retired, boot, msgs, acked, elected>>
    /\ UNCHANGED <<cpVars, counters>>
    /\ UNCHANGED diskVars

\* A move is one joint change: old set, then old and new, then new. The
\* first move takes ChangeOut out for ChangeIn, the second moves back. The
\* next step waits for the previous membership entry to commit. The control
\* plane has recorded the target before the leader proposes. The target has
\* started the leader's epoch: a bound of the model, since changes are only
\* configured in epoch 0.
MoveOut(c) == IF ChangeOut \in Named(Simple(c.o)) THEN ChangeOut ELSE ChangeIn
MoveIn(c) == IF ChangeOut \in Named(Simple(c.o)) THEN ChangeIn ELSE ChangeOut

ProposeChange(l) ==
    /\ Leads(l)
    /\ steps < MaxChangeSteps
    /\ LastCfgIndex(l) <= commit[l]
    /\ LET c == Config(l)
           out == MoveOut(c)
           in == MoveIn(c)
           next == IF c.o = c.n
                   THEN [o |-> c.o, n |-> {m \in c.o : m[1] # out} \cup {Mid(in)}]
                   ELSE Simple(c.n)
       IN /\ l # out
          /\ c.o = c.n =>
                (in \in placed /\ ep[in] = ep[l] /\ Mid(in) \notin c.o)
          /\ ordered' = IF OrderedLost(ep[l]) THEN ordered
                         ELSE ordered \cup {[e |-> ep[l], v |-> next]}
          /\ log' = [log EXCEPT ![l] =
                        Append(@, [e |-> ep[l], t |-> term[l], k |-> "cfg", v |-> next, n |-> NoRecN(@)])]
    /\ steps' = steps + 1
    /\ UNCHANGED <<ep, cid, term, role, commit, match, retired, boot, msgs, acked, elected>>
    /\ UNCHANGED <<cpEpoch, cpMem, placed, everPlaced, dead, cpFloor, plans, forms, lost, writes, places, rotations, rejoins, restarts>>
    /\ UNCHANGED diskVars

\* A write to the current copy. Entries it replaces are off the disk too, and
\* with Reserve = "every" the copy reserves what it wrote before its answer
\* counts. Unsynced: the match a leader records counts what a copy wrote.
Written(f, new) ==
    /\ synced' = IF Kept THEN [synced EXCEPT ![f] = Min(@, Len(CommonPrefix(log[f], new)))]
                 ELSE synced
    /\ reserve' = IF Kept /\ Reserve = "every"
                  THEN [reserve EXCEPT ![f] = Reserved(@, new, Len(new))]
                  ELSE reserve

\* What a follower's log is after an append carrying the sender's log. It
\* never cuts entries that agree with the sender.
Adopt(mine, theirs) == IF IsPrefix(theirs, mine) THEN mine ELSE theirs

\* The log refuses a cut below its saved commit index (BelowCommit), so a
\* copy takes no append that would make that index name another entry.
KeepsCommit(b, new) ==
    new = log[b] \/ Len(CommonPrefix(log[b], new)) >= commit[b]

Replicate(l, f) ==
    /\ l # f
    /\ Leads(l)
    /\ SendsTo(l, f)
    /\ Alive(f)
    /\ ~retired[f]
    /\ ep[f] = ep[l]
    /\ term[f] <= term[l]
    /\ LET new == Adopt(log[f], log[l])
       IN /\ new # log[f] \/ term[f] # term[l] \/ role[f] # "follower"
             \/ match[l][f] # Len(log[l]) \/ commit[f] < commit[l]
          /\ KeepsCommit(f, new)
          /\ log' = [log EXCEPT ![f] = new]
          \* The new log agrees with the leader's up to the leader's commit.
          /\ commit' = [commit EXCEPT ![f] = Max(commit[f], commit[l])]
          /\ match' = [match EXCEPT ![l][f] =
                        IF Mid(f) \in Voters(Config(l)) THEN Len(log[l]) ELSE @]
          /\ Written(f, new)
    /\ term' = [term EXCEPT ![f] = term[l]]
    /\ role' = [role EXCEPT ![f] = "follower"]
    /\ UNCHANGED <<ep, cid, retired, boot, msgs, acked, elected>>
    /\ UNCHANGED <<cpVars, counters, keptLogs, cuts, returns, snap>>

Send(l) ==
    /\ Leads(l)
    /\ Cardinality(msgs) < MaxMsgs
    /\ log[l] # <<>>
    /\ msgs' = msgs \cup {[e |-> ep[l], t |-> term[l], log |-> log[l],
                           to |-> {f \in Brokers \ {l} : SendsTo(l, f)}]}
    /\ UNCHANGED <<ep, cid, term, role, log, commit, match, retired, boot, acked, elected>>
    /\ UNCHANGED <<cpVars, counters>>
    /\ UNCHANGED diskVars

\* A late append. The sender may be gone, so nothing is acknowledged. The
\* message stays and can arrive again.
Receive(f, m) ==
    /\ f \in m.to
    /\ Alive(f)
    /\ ~retired[f]
    /\ EpochNotChecked \/ m.e = ep[f]
    /\ m.t > term[f] \/ (m.t = term[f] /\ role[f] # "leader")
    /\ Adopt(log[f], m.log) # log[f]
    /\ KeepsCommit(f, Adopt(log[f], m.log))
    /\ log' = [log EXCEPT ![f] = Adopt(@, m.log)]
    /\ Written(f, Adopt(log[f], m.log))
    /\ term' = [term EXCEPT ![f] = m.t]
    /\ role' = [role EXCEPT ![f] = "follower"]
    /\ UNCHANGED <<ep, cid, commit, match, retired, boot, msgs, acked, elected>>
    /\ UNCHANGED <<cpVars, counters, keptLogs, cuts, returns, snap>>

Commit(l, i) ==
    /\ Leads(l)
    /\ i > commit[l]
    /\ i <= Len(log[l])
    /\ log[l][i].e = ep[l]
    /\ log[l][i].t = term[l]
    /\ AckQuorum(Config(l), l, {l} \cup {f \in Brokers \ {l} : match[l][f] >= i})
    /\ commit' = [commit EXCEPT ![l] = i]
    /\ acked' = acked \cup
            {[e |-> ep[l], t |-> term[l], i |-> j, o |-> Off(log[l], j), ent |-> log[l][j]] :
                j \in (commit[l] + 1)..i}
    /\ cpFloor' = IF Floor = "exact" /\ i > cpFloor.i THEN FloorAt(log[l], i) ELSE cpFloor
    /\ reserve' = IF Kept /\ Reserve # "none"
                  THEN [reserve EXCEPT ![l] = Reserved(@, log[l], i)] ELSE reserve
    /\ UNCHANGED <<ep, cid, term, role, log, match, retired, boot, msgs, elected>>
    /\ UNCHANGED <<cpEpoch, cpMem, ordered, placed, everPlaced, dead, plans, forms, lost, counters>>
    /\ UNCHANGED <<keptLogs, synced, cuts, returns, snap>>

\* A leader that no longer hears a quorum steps down.
StepDown(l) ==
    /\ Leads(l)
    /\ role' = [role EXCEPT ![l] = "follower"]
    /\ UNCHANGED <<ep, cid, term, log, commit, match, retired, boot, msgs, acked, elected>>
    /\ UNCHANGED <<cpVars, counters>>
    /\ UNCHANGED diskVars

--------------------------------------------------------------------------------
\* Faults.

\* A restart keeps the log, the term and the stop marker.
Restart(b) ==
    /\ Alive(b)
    /\ restarts < MaxRestarts
    /\ restarts' = restarts + 1
    /\ role' = [role EXCEPT ![b] = "follower"]
    /\ retired' = [retired EXCEPT ![b] = IF RetireNotDurable THEN FALSE ELSE @]
    /\ UNCHANGED <<ep, cid, term, log, commit, match, boot, msgs, acked, elected>>
    /\ UNCHANGED <<cpVars, writes, steps, places, rotations, rejoins>>
    /\ UNCHANGED diskVars

\* boot stays: it is not on the disk. The command reads it from the control
\* plane's record of the epoch (BootIsRecorded). The saved commit index is
\* never past the log kept with it. This is the highest it can be; a lower
\* one only cuts a base shorter.
NewCopy(b, kept) ==
    /\ cid' = [cid EXCEPT ![b] = @ + 1]
    /\ log' = [log EXCEPT ![b] = kept]
    /\ term' = [term EXCEPT ![b] = 0]
    /\ role' = [role EXCEPT ![b] = "follower"]
    /\ commit' = [commit EXCEPT ![b] = Min(@, Len(kept))]
    /\ retired' = [retired EXCEPT ![b] = FALSE]
    /\ UNCHANGED <<ep, match, boot, msgs, acked, elected>>

\* What a copy that replaced its disk reserves. The reservation is carried.
\* A disk lost outright takes it along (LostReserve, by override in a cfg):
\* then a broker declared dead and a lost disk can be every copy that
\* counted a record, the documented residual of a trailing floor.
ReplacedReserve(b) == reserve
LostReserve(b) == [reserve EXCEPT ![b] = NoRes]

\* With Kept a rotation renames the whole copy into a kept copy, with the
\* vote it held, why it rotated and its reservation, and the broker starts
\* an empty copy under a new id. A restore can bring back any prefix and an
\* older vote; only a power cut keeps the newest vote.
KeptCopy(b, l, t, by) ==
    [e |-> ep[b], cid |-> cid[b], log |-> l, commit |-> Min(commit[b], Len(l)),
     vote |-> <<ep[b], t>>, by |-> by, res |-> reserve[b],
     sn |-> Min(snap[b].at, Len(l)), pg |-> Min(snap[b].pg, Len(l))]

\* A kept copy whose saved commit is `s`.
KeepCopyAt(b, l, t, by, s) ==
    /\ keptLogs' = [keptLogs EXCEPT ![b] = @ \cup {[KeptCopy(b, l, t, by) EXCEPT !.commit = s]}]
    /\ NewCopy(b, <<>>)
    /\ synced' = [synced EXCEPT ![b] = 0]
    /\ reserve' = [reserve EXCEPT ![b] = NoRes]
    /\ snap' = [snap EXCEPT ![b] = NoSnap]

KeepCopy(b, l, t, by) == KeepCopyAt(b, l, t, by, Min(commit[b], Len(l)))

\* A restore whose kept copy is later reclaimed: a new empty copy and no
\* kept copy of the old id, so the old copy's vote is gone (#2671). The
\* reservation is not: a rotation writes the highest kept reservation into
\* the new copy before its copy file (raft_copy/judge.rs, rotate), and a
\* kept copy whose reservation is above the current copy's is never
\* reclaimed (raft_copy/reclaim.rs, reclaim_kept).
ReplaceDisk(b) ==
    /\ NewCopy(b, <<>>)
    /\ synced' = [synced EXCEPT ![b] = 0]
    /\ reserve' = ReplacedReserve(b)
    /\ snap' = [snap EXCEPT ![b] = NoSnap]
    /\ UNCHANGED keptLogs

\* The shard directory is lost, or restored from an older copy: the copy id
\* rotates and any prefix of the log is left. The stop marker goes with it.
Rotate(b, n) ==
    /\ Alive(b)
    /\ rotations < MaxRotations
    /\ rotations' = rotations + 1
    /\ n \in 0..Len(log[b])
    /\ IF Kept
       THEN \/ \E t \in 0..term[b] : KeepCopy(b, SubSeq(log[b], 1, n), t, "restore")
            \/ n = 0 /\ ReplaceDisk(b)
       ELSE NewCopy(b, SubSeq(log[b], 1, n)) /\ UNCHANGED <<keptLogs, synced, reserve, snap>>
    /\ UNCHANGED <<cpVars, writes, steps, places, rejoins, restarts, cuts, returns>>

\* The current copy's log reaches the disk.
Sync(b) ==
    /\ Kept
    /\ Alive(b)
    /\ synced[b] < Len(log[b])
    /\ synced' = [synced EXCEPT ![b] = Len(log[b])]
    /\ UNCHANGED <<ep, cid, term, role, log, commit, match, retired, boot, msgs, acked, elected>>
    /\ UNCHANGED <<cpVars, counters, keptLogs, reserve, cuts, returns, snap>>

\* A snapshot of the committed prefix, through any index up to the saved
\* commit. Its metadata holds the newest membership at or below it.
Snapshot(b, s) ==
    /\ Purges
    /\ Kept
    /\ Alive(b)
    /\ s \in (snap[b].at + 1)..commit[b]
    /\ snap' = [snap EXCEPT ![b].at = s]
    /\ UNCHANGED <<ep, cid, term, role, log, commit, match, retired, boot, msgs, acked, elected>>
    /\ UNCHANGED <<cpVars, counters, keptLogs, synced, reserve, cuts, returns>>

\* The copy purges its log through any index its snapshot covers. Entries
\* stay in `log`: only the re-form's read of memberships sees the purge
\* (ReadCfgIdx). The code refuses a report of a copy purged past its
\* snapshot, so the model never makes one.
Purge(b, i) ==
    /\ Purges
    /\ Kept
    /\ Alive(b)
    /\ i \in (snap[b].pg + 1)..snap[b].at
    /\ snap' = [snap EXCEPT ![b].pg = i]
    /\ UNCHANGED <<ep, cid, term, role, log, commit, match, retired, boot, msgs, acked, elected>>
    /\ UNCHANGED <<cpVars, counters, keptLogs, synced, reserve, cuts, returns>>

\* The control plane marks the epoch's list of ordered targets lost: an
\* import of an older backup (ExportedState::lose_ordered) or the list's
\* cap (RAFT_ORDERED_CAP). A lost list is never read, and no later target
\* is added to it.
LoseOrdered ==
    /\ OrdersLost
    /\ ~OrderedLost(cpEpoch)
    /\ ordered' = ordered \cup {[e |-> cpEpoch, v |-> LostMark]}
    /\ UNCHANGED <<cpEpoch, cpMem, placed, everPlaced, dead, cpFloor, plans, forms, lost>>
    /\ UNCHANGED <<ep, cid, term, role, log, commit, match, retired, boot, msgs, acked, elected>>
    /\ UNCHANGED <<counters, diskVars>>

\* A power cut on a relaxed broker: the copy loses some of its unsynced
\* tail and rotates (the log is below its mark). It keeps its term and vote.
PowerCutRotate(b, n) ==
    /\ Kept
    /\ Alive(b)
    /\ cuts < MaxCuts
    /\ cuts' = cuts + 1
    /\ n \in synced[b]..Len(log[b])
    /\ IF Alone = "off"
       THEN KeepCopy(b, SubSeq(log[b], 1, n), term[b], "power-cut")
       \* A standalone broker's relaxed crash mints a new storage id, so the
       \* copy rotates as a restore, with a saved commit that can lag.
       ELSE \E s \in 0..Min(commit[b], n) :
                KeepCopyAt(b, SubSeq(log[b], 1, n), term[b], "restore", s)
    /\ UNCHANGED <<cpVars, writes, steps, places, rotations, rejoins, restarts, returns>>

\* A broker declared dead comes back under a new storage id: its current copy
\* rotates as a restore, its kept copies are intact, and it is live again.
\* Its node is no longer in the dead set.
Return(b) ==
    /\ Kept
    /\ b \in dead
    /\ returns < MaxReturns
    /\ returns' = returns + 1
    /\ dead' = dead \ {b}
    /\ KeepCopy(b, log[b], term[b], "restore")
    /\ UNCHANGED <<cpEpoch, cpMem, ordered, placed, everPlaced, cpFloor, plans, forms, lost>>
    /\ UNCHANGED <<writes, steps, places, rotations, rejoins, restarts, cuts>>

\* A copy stopped by an apply that did not finish, in a group that then
\* elected without it, stays stopped in that epoch. It comes back only
\* under a new copy id, as a learner.
RetiredRejoins(b) ==
    /\ Alive(b)
    /\ retired[b]
    /\ rejoins < MaxRejoins
    /\ \E l \in Brokers : Leads(l) /\ ep[l] = ep[b]
    /\ rejoins' = rejoins + 1
    /\ NewCopy(b, log[b])
    /\ UNCHANGED <<cpVars, writes, steps, places, rotations, restarts>>
    /\ UNCHANGED diskVars

--------------------------------------------------------------------------------
\* The control plane's records.

brokerVars == <<ep, cid, term, role, log, commit, match, retired, boot, msgs, acked, elected>>

\* A learner, or the target of a move, is recorded before the leader sends
\* it anything.
Place(b) ==
    /\ b \notin placed
    /\ places < MaxPlace
    /\ places' = places + 1
    /\ placed' = placed \cup {b}
    /\ everPlaced' = everPlaced \cup {b}
    /\ UNCHANGED brokerVars
    /\ UNCHANGED <<cpEpoch, cpMem, ordered, dead, cpFloor, plans, forms, lost>>
    /\ UNCHANGED <<writes, steps, rotations, rejoins, restarts>>
    /\ UNCHANGED diskVars

\* A broker stays placed until the leader reports the membership that
\* removes it as committed. The record of the epoch keeps it.
Unplace(l) ==
    /\ Leads(l)
    /\ ep[l] = cpEpoch
    /\ LastCfgIndex(l) > 0
    /\ LastCfgIndex(l) <= commit[l]
    /\ Config(l).o = Config(l).n
    /\ LET gone == (placed \cap EverNamed(l)) \ Named(Config(l))
       IN /\ gone # {}
          /\ placed' = placed \ gone
    /\ UNCHANGED brokerVars
    /\ UNCHANGED <<cpEpoch, cpMem, ordered, everPlaced, dead, cpFloor, plans, forms, lost, counters>>
    /\ UNCHANGED diskVars

\* The control plane's own record of the voters follows broker reports and
\* can be stale. Only the list that leaves placed brokers out reads it.
CpObserve(b) ==
    /\ ~WaitPlaced
    /\ ep[b] = cpEpoch
    /\ cpMem # Config(b)
    /\ cpMem' = Config(b)
    /\ UNCHANGED brokerVars
    /\ UNCHANGED <<cpEpoch, ordered, placed, everPlaced, dead, cpFloor, plans, forms, lost, counters>>
    /\ UNCHANGED diskVars

\* The leader's report carries the log id of its commit.
ReportFloor(l) ==
    /\ Floor = "trailing"
    /\ Leads(l)
    /\ ep[l] = cpEpoch
    /\ commit[l] > cpFloor.i
    /\ cpFloor' = FloorAt(log[l], commit[l])
    /\ UNCHANGED brokerVars
    /\ UNCHANGED <<cpEpoch, cpMem, ordered, placed, everPlaced, dead, plans, forms, lost, counters>>
    /\ UNCHANGED diskVars

\* An operator's separate, recorded act. It can be wrong.
DeclareDead(b) ==
    /\ b \notin dead
    /\ Cardinality(dead) < MaxDead
    /\ dead' = dead \cup {b}
    /\ role' = [role EXCEPT ![b] = IF DeadRuns THEN @ ELSE "follower"]
    /\ UNCHANGED <<ep, cid, term, log, commit, match, retired, boot, msgs, acked, elected>>
    /\ UNCHANGED <<cpEpoch, cpMem, ordered, placed, everPlaced, cpFloor, plans, forms, lost, counters>>
    /\ UNCHANGED diskVars

--------------------------------------------------------------------------------
\* The command.

\* How much of its log a copy can vouch for as committed when no copy read
\* holds the floor's entry. A log that ends at or below the floor's index in
\* an entry of the floor's epoch and term is a prefix of the log that entry
\* committed in (log matching). Any other log is known only up to the commit
\* index saved with it.
Vouches(b) ==
    IF LastKey(log[b]) = <<cpFloor.e, cpFloor.t>> /\ Len(log[b]) <= cpFloor.i
    THEN Len(log[b]) ELSE commit[b]

\* The brokers placed in the epoch. Leaving out the removed ones loses what a
\* removed voter's disk holds when the copies left are empty (PlacedForgotten).
Placed == IF PlacedForgotten THEN placed ELSE everPlaced

List == IF WaitPlaced THEN Placed ELSE Named(cpMem)

\* What the command reads from one copy.
Fact(b) ==
    [cid |-> cid[b], key |-> LastKey(log[b]), len |-> Len(log[b]), mem |-> Config(b),
     kept |-> keptLogs[b]]

Higher(f, g) == KeyLess(g.key, f.key) \/ (f.key = g.key /\ f.len >= g.len)

\* The member id some membership has for the broker is an earlier copy's.
Rotated(b) ==
    \E m \in Voters(Config(b)) \cup Voters(cpMem) : m[1] = b /\ m[2] < cid[b]

\* The voters a copy names. One with no membership of the epoch names the
\* epoch's first voters. With every placed broker listed this never
\* refuses (PlacedIsRecorded); it guards against a wrong record.
Names(b) == Named(Config(b))

\* The copies the command has to read.
Asked ==
    LET live == List \ dead
    IN IF RotatedNotWaited THEN {b \in live : ~Rotated(b)} ELSE live

Plan(e, S) ==
    /\ e < MaxEpoch
    /\ IF NoCas THEN e <= cpEpoch ELSE e = cpEpoch
    /\ Cardinality(plans) < MaxPlans
    /\ S # {}
    /\ IF ReformBeforeAll THEN S \subseteq Asked
       ELSE IF Kept THEN Asked \subseteq S /\ S \cap dead = {}
       ELSE S = Asked
    /\ \A b \in S : (ep[b] = e \/ (Kept /\ b \notin Asked /\ ep[b] < e)) /\ ~Leads(b)
    /\ \A b \in S : ep[b] = e => Names(b) \subseteq List \cup dead
    /\ [e |-> e, facts |-> [b \in S |-> Fact(b)]] \notin plans
    /\ plans' = plans \cup {[e |-> e, facts |-> [b \in S |-> Fact(b)]]}
    /\ UNCHANGED brokerVars
    /\ UNCHANGED <<cpEpoch, cpMem, ordered, placed, everPlaced, dead, cpFloor, forms, lost, counters>>
    /\ UNCHANGED diskVars

\* The stop is durable before the copy is read again. Apply asks the listed
\* copies for a leader again first, and leaves a group that has one alone.
Stop(b) ==
    /\ ~ReportNotPromise
    /\ Alive(b)
    /\ ~retired[b]
    /\ \E p \in plans : p.e = ep[b] /\ b \in DOMAIN p.facts
    /\ StopNotRechecked \/ \A x \in List \ dead : ~(Leads(x) /\ ep[x] = ep[b])
    /\ retired' = [retired EXCEPT ![b] = TRUE]
    /\ role' = [role EXCEPT ![b] = "follower"]
    /\ UNCHANGED <<ep, cid, term, log, commit, match, boot, msgs, acked, elected>>
    /\ UNCHANGED <<cpVars, counters>>
    /\ UNCHANGED diskVars

Gap(e) == [e |-> e, t |-> 0, k |-> "gap", v |-> 0, n |-> ZeroN]

\* With the gate `g` a gap takes no offset: the epoch's record holds where
\* its offsets start (EpochGap.first_offset).
PadTo(base, n, e, g) ==
    IF n <= Len(base) THEN base
    ELSE base \o [j \in 1..(n - Len(base)) |-> [Gap(e) EXCEPT !.n = IF g THEN 0 ELSE GapN(base)]]

FloorOff == IF Floor = "none" THEN 1 ELSE cpFloor.o

MaxIn(X) == CHOOSE x \in X : \A y \in X : y <= x

\* The base padded to the first index less one, and with Batch to the first
\* offset: the highest of `offs` and the padded base's next offset. With
\* Switch and no gate the padding alone sets the first offset.
StartPadG(base, n, offs, e, g) ==
    LET p == PadTo(base, n, e, g)
        first == CASE OffsetBounds = "index" -> Max(Len(p) + 1, NextOffOf(p))
                   [] OffsetBounds = "base" -> NextOffOf(p)
                   [] OTHER -> MaxIn({NextOffOf(p)} \cup offs)
    IN IF Batch /\ (~Switch \/ g) /\ first > NextOffOf(p)
       THEN Append(p, [Gap(e) EXCEPT !.n = first - NextOffOf(p)])
       ELSE p

StartPad(base, n, offs, e) == StartPadG(base, n, offs, e, FALSE)

EarlierBound == FALSE
EarlierBoundOn == TRUE

\* An epoch starts at or above every earlier epoch's first index, and with
\* Batch its first offset, as raft_copy/vouch.rs does. Without Batch the
\* bound is on only with EarlierBound, so those state spaces stay as they were.
EarlierOn == IF Batch THEN ~EarlierNotBound ELSE EarlierBound
EarlierIndex ==
    IF EarlierOn THEN MaxIn({Len(f.base) : f \in forms} \cup {0}) ELSE 0
EarlierOffs == IF Batch /\ EarlierOn THEN {f.first : f \in forms} ELSE {}

\* Offsets up to the floor are not given out again.
Pad(base, e) ==
    IF Floor = "none" THEN StartPad(base, EarlierIndex, EarlierOffs, e)
    ELSE StartPad(base, Max(cpFloor.i, EarlierIndex), {cpFloor.o} \cup EarlierOffs, e)

\* The split of the jump in offsets at the epoch's start: below lostEnd it
\* is lost in re-form, above it skipped by re-form.
LostEnd(baseNext, first) ==
    IF LostNotReported THEN baseNext ELSE Max(baseNext, Min(FloorOff, first))

\* Without Batch the floor's offset is not kept on the record, so the
\* configurations without it keep their state spaces.
FormFloorOff == IF Batch THEN FloorOff ELSE 0
FormLostEnd(baseNext, first) == IF Batch THEN LostEnd(baseNext, first) ELSE 0

\* why and held are for the checks only: which rules of the vouch decided
\* something, and the acknowledged records KeptLossBound says must survive.
WriteForm(e, base, padded, voters, cut, marked, why, held) ==
    LET f == [e |-> e + 1, base |-> padded, end |-> Len(base), voters |-> voters,
              cut |-> cut, marked |-> marked, why |-> why, held |-> held,
              baseNext |-> NextOffOf(base), first |-> NextOffOf(padded),
              floorOff |-> FormFloorOff,
              lostEnd |-> FormLostEnd(NextOffOf(base), NextOffOf(padded))]
    IN /\ f \notin forms
       /\ forms' = forms \cup {f}
       /\ cpEpoch' = e + 1
       /\ cpMem' = Simple(voters)
       \* Everything at or below the base is served as committed from here.
       /\ acked' = acked \cup
            {[e |-> e + 1, t |-> 0, i |-> j, o |-> Off(base, j), ent |-> base[j]] : j \in 1..Len(base)}

\* The compare-and-swap is the caller's guard on e. A record is a documented
\* loss if no disk holds it, or the base was cut and no disk that holds it
\* can vouch for it.
WriteEpoch(e, base, voters, cut) ==
    /\ WriteForm(e, base, Pad(base, e + 1), voters, cut, FALSE, {}, {})
    /\ lost' = lost \cup
            {x \in acked : /\ x.e <= e
                           /\ \A b \in Brokers \ dead :
                                \/ ~Has(log[b], x)
                                \/ cut /\ x.i > Vouches(b)}

\* No copy read holds the floor's entry. Then even the highest log can hold
\* an uncommitted entry at an offset acknowledged with another record, and
\* only what a copy can vouch for is kept.
Cut(S) ==
    /\ ~FloorIndexOnly
    /\ Floor # "none"
    /\ \A b \in S : ~HoldsFloor(log[b])

Reform(p, pick) ==
    LET e == p.e
        S == DOMAIN p.facts
        F == IF PlanNotRechecked THEN p.facts ELSE [b \in S |-> Fact(b)]
        cut == Cut(S)
        Keep(b) == IF ~cut THEN F[b].len
                   ELSE Min(IF CutToCommit THEN commit[b] ELSE Vouches(b), F[b].len)
        base == SubSeq(log[pick], 1, Keep(pick))
        voters == {<<b, F[b].cid>> : b \in {x \in S : IsPrefix(base, log[x])}}
    IN /\ ~Kept
       /\ e < MaxEpoch
       /\ IF NoCas THEN e <= cpEpoch ELSE e = cpEpoch
       /\ pick \in S
       /\ PlanNotRechecked \/
            /\ ReformBeforeAll \/ S = Asked
            /\ \A b \in S : ep[b] = e /\ Fact(b) = p.facts[b]
       /\ ReportNotPromise \/ \A b \in S : retired[b] /\ ep[b] = e
       /\ Len(log[pick]) >= F[pick].len
       /\ BaseNotHighest \/
            IF cut THEN \A b \in S : Keep(b) <= Keep(pick)
            ELSE \A b \in S : Higher(F[pick], F[b])
       /\ WriteEpoch(e, base, voters, cut)
       \* Every listed copy is a voter or a learner of the new epoch.
       /\ placed' = placed \cup S
       /\ everPlaced' = placed \cup S
       /\ UNCHANGED <<ep, cid, term, role, log, commit, match, retired, boot, msgs>>
       /\ UNCHANGED <<ordered, dead, cpFloor, plans, elected, counters>>
       /\ UNCHANGED diskVars

\* The re-form with Kept: it reads every copy of every broker read, current
\* and kept, and takes the longest prefix one of them vouches for.
Copies(b) ==
    {[e |-> ep[b], cid |-> cid[b], log |-> log[b], commit |-> commit[b],
      vote |-> <<ep[b], term[b]>>, by |-> "current", res |-> reserve[b],
      sn |-> snap[b].at, pg |-> snap[b].pg]}
        \cup keptLogs[b]

MaxKey(K) == CHOOSE k \in K : \A j \in K : ~KeyLess(k, j)
MinOf(X) == CHOOSE x \in X : \A y \in X : x <= y
MaxOf(X) == CHOOSE x \in X : \A y \in X : y <= x

LoneVoteCounts == FALSE
LoneVoteCountsOn == TRUE

\* The membership entries of epoch E the re-form reads from copy c: those
\* above its purge point from the log, and the snapshot's own, the newest
\* at or below the snapshot's last index (raft_copy/report.rs,
\* epoch_memberships).
ReadCfgIdx(c, E) ==
    LET below == {j \in 1..Min(c.sn, Len(c.log)) : c.log[j].k = "cfg"}
        meta == IF below = {} THEN {} ELSE {MaxOf(below)}
    IN {j \in CfgIdx(c.log, E) : j > c.pg} \cup {j \in meta : c.log[j].e = E}

\* A mutant read for a cfg to override ReadCfgIdx with: the log alone,
\* without the snapshot's membership.
ReadCfgIdxLogOnly(c, E) == {j \in CfgIdx(c.log, E) : j > c.pg}

\* Every voter set of E the membership entries of the copies in R hold,
\* purged or not.
HeldSets(E, R) == UNION {UNION {Sets(c.log[j].v) : j \in CfgIdx(c.log, E)} : c \in R}

\* An epoch-e copy agrees with today's log only up to the lowest base end of
\* the epochs after e: above it each later epoch put its gap and entries.
Cap(e, E) ==
    LET ends == {f.end : f \in {g \in forms : e < g.e /\ g.e <= E}}
    IN IF ends = {} THEN MaxWrites + MaxEpoch * 8 ELSE MinOf(ends)

\* The voter sets of epoch E a re-form can know: the seed voters the control
\* plane recorded for E, each target it ordered in E, and both halves of
\* every membership entry of E in a copy read, committed or not. Never the
\* placed brokers: a placed broker need not be a voter.
VoterSets(E, R) ==
    (IF E = 0 THEN {InitConfig.o} ELSE {f.voters : f \in {g \in forms : g.e = E}})
        \cup (IF OrderedLost(E) THEN {} ELSE UNION {Sets(o.v) : o \in {x \in ordered : x.e = E}})
        \cup UNION {UNION {Sets(c.log[j].v) : j \in ReadCfgIdx(c, E)} : c \in R}

\* What a re-form's read records for NeverHidesMembership and
\* NeverPurgeHidesEntry: a voter set a read copy holds that the re-form
\* does not know, and a membership entry a purge hid from the read.
ReadMisses(E, R) ==
    (IF HeldSets(E, R) \subseteq VoterSets(E, R) THEN {} ELSE {"missed"})
        \cup (IF \A c \in R : CfgIdx(c.log, E) \subseteq ReadCfgIdx(c, E) THEN {} ELSE {"hidden"})

\* A member's epoch-E vote is read when the re-form read the copy it gave it
\* from, current or kept by a power cut, and its broker is not dead and has
\* no kept copy of E rotated by a restore, which can hold an older vote than
\* one it gave. Keyed by copy id (#2671): a later copy of the same broker
\* says nothing of an earlier one's vote.
VoteRead(m, E, R) ==
    /\ m[1] \notin dead
    /\ ~\E k \in keptLogs[m[1]] : k.e = E /\ k.by = "restore"
    /\ \E c \in R \cap Copies(m[1]) : c.e = E /\ (VoteByBroker \/ c.cid = m[2]) /\ c.by \in {"current", "power-cut"}

\* Member m of E voted at or above key k, or its vote is not read. Any copy
\* of its broker counts, which can only count more.
VotedFrom(m, k, E, R) ==
    \/ ~VoteRead(m, E, R)
    \/ \E c \in R \cap Copies(m[1]) : ~KeyLess(c.vote, k)

\* A majority of some voter set of E voted at or above k. A term that no
\* majority reached elected nobody, so no entry carries it.
Reached(k, E, R) ==
    \E V \in VoterSets(E, R) : 2 * Cardinality({m \in V : VotedFrom(m, k, E, R)}) > Cardinality(V)

\* T: the highest key of any entry read, of the floor, and of any vote read
\* that a majority reached (all of them with `any`). Only a voter of epoch E
\* raises a term of E, so T is sound when every broker placed in E has its
\* epoch-E vote read. Reached is asked only of a vote above every entry and
\* the floor, as no other vote can raise T; it is the costly part to check.
Top(E, R, any) ==
    LET low == MaxKey({LastKey(c.log) : c \in R} \cup {<<cpFloor.e, cpFloor.t>>})
    IN MaxKey({low} \cup {c.vote : c \in {x \in R : KeyLess(low, x.vote)
                                                 /\ (any \/ Reached(x.vote, E, R))}})

\* The epoch-E mark: the votes not read are a majority of some voter set of
\* E, so an election of E may have taken none the re-form read. A lost list
\* of ordered targets marks it too (vouch.rs, voter_sets).
Marked(E, R) ==
    \/ OrderedLost(E)
    \/ \E V \in VoterSets(E, R) : 2 * Cardinality({m \in V : ~VoteRead(m, E, R)}) > Cardinality(V)

\* A copy vouches for its saved commit, for the floor's index if it holds the
\* floor's entry, and for its whole log if the group is unmarked and its last
\* entry has key T; never past its epoch's cap.
VouchSafe(c) == Max(c.commit, IF cpFloor.i > 0 /\ HoldsFloor(c.log) THEN cpFloor.i ELSE 0)
VouchUncapped(c, T, mk) == Max(VouchSafe(c), IF ~mk /\ LastKey(c.log) = T THEN Len(c.log) ELSE 0)
VouchK(c, E, T, mk) == Min(Cap(c.e, E), VouchUncapped(c, T, mk))

\* What the vouch rule decided at a re-form: "cap" when an epoch's cap
\* lowered a copy, "T" when T kept one copy whole and left another, longer
\* than its safe part, cut to it.
Decided(R, E, T, mk) ==
    {w \in {"cap", "T"} :
        IF w = "cap" THEN \E c \in R : VouchUncapped(c, T, mk) > Cap(c.e, E)
        ELSE /\ ~mk
             /\ \E c \in R : LastKey(c.log) = T /\ Len(c.log) > VouchSafe(c)
             /\ \E c \in R : LastKey(c.log) # T /\ Len(c.log) > VouchSafe(c)}

ReformKept(p, src) ==
    LET e == p.e
        S == DOMAIN p.facts
        R == UNION {Copies(b) : b \in S}
        T == Top(e, R, LoneVoteCounts)
        mk == Marked(e, R)
        \* One broker, placed alone, in every voter set of the epoch.
        one == /\ Alone # "off"
               /\ Cardinality(Placed) = 1 /\ S = Placed /\ dead = {}
               /\ \A Vs \in VoterSets(e, R) : \A m \in Vs : m[1] \in S
        V(c) == IF one /\ Alone = "whole" THEN Min(Cap(c.e, e), Len(c.log)) ELSE VouchK(c, e, T, mk)
        base == SubSeq(src.log, 1, V(src))
        voters == {<<b, cid[b]>> : b \in {x \in S : \E c \in Copies(x) : IsPrefix(base, c.log)}}
        top == Max(Max(Len(base), EarlierIndex),
                   Max(IF Floor = "none" THEN 0 ELSE cpFloor.i, MaxOf({c.res.i : c \in R})))
        \* Unmarked, and no vote a majority reached is above every entry read.
        tEntry == ~mk /\ Top(e, R, FALSE) = MaxKey({LastKey(c.log) : c \in R})
        \* The gate, and what vouch.rs's first_offset adds under it: each
        \* copy's next offset, as the survey reports it. A group of one
        \* keeps the padding unless AloneOffsets.
        gate == OffsetsGate /\ (~one \/ AloneOffsets)
        resOffs == IF gate /\ GateNoReserve THEN {} ELSE {c.res.o : c \in R}
        nexts == IF gate THEN {NextOffOf(c.log) : c \in R} ELSE {}
        held == IF tEntry \/ one
                THEN {x \in acked \ lost : x.e <= e /\ \E c \in R : Has(c.log, x) /\ x.i <= Cap(c.e, e)}
                ELSE {}
    IN /\ Kept
       /\ e < MaxEpoch
       /\ IF NoCas THEN e <= cpEpoch ELSE e = cpEpoch
       /\ src \in R
       /\ ReformBeforeAll \/ Asked \subseteq S
       /\ \A b \in S : ep[b] <= e /\ Fact(b) = p.facts[b]
       /\ ReportNotPromise \/ \A b \in S : ep[b] = e => retired[b]
       /\ \A c \in R : V(c) <= V(src)
       /\ voters # {}
       /\ WriteForm(e, base, StartPadG(base, top, {FloorOff} \cup resOffs \cup EarlierOffs \cup nexts, e + 1, gate),
                     voters, TRUE, mk, Decided(R, e, T, mk) \cup ReadMisses(e, R), held)
       /\ lost' = lost \cup
            {x \in acked : x.e <= e /\ \A c \in R : ~Has(c.log, x) \/ x.i > V(c)}
       \* The next epoch's record leaves out the dead.
       /\ placed' = (placed \ dead) \cup S
       /\ everPlaced' = (placed \ dead) \cup S
       /\ UNCHANGED <<ep, cid, term, role, log, commit, match, retired, boot, msgs>>
       /\ UNCHANGED <<ordered, dead, cpFloor, plans, elected, counters, diskVars>>

\* A shard with one replica whose copy rotated and kept records: it is a
\* re-form of one, without the command. No other broker was placed in the
\* epoch, so no other disk can hold a newer record, and the copy's log is
\* a prefix of the one log the shard had. It is never cut.
SelfStart(b) ==
    /\ ~Kept
    /\ SoloPlacedTwo \/ Placed = {b}
    /\ b \notin dead
    /\ ep[b] = cpEpoch
    /\ cpEpoch < MaxEpoch
    /\ \E m \in Voters(Config(b)) :
        Voters(Config(b)) = {m} /\ m[1] = b /\ m[2] < cid[b]
    /\ Len(log[b]) > 0
    /\ WriteEpoch(cpEpoch, log[b], {Mid(b)}, FALSE)
    /\ everPlaced' = placed
    /\ UNCHANGED <<ep, cid, term, role, log, commit, match, retired, boot, msgs>>
    /\ UNCHANGED <<placed, ordered, dead, cpFloor, plans, elected, counters>>
    /\ UNCHANGED diskVars

--------------------------------------------------------------------------------
\* Abandoning a lost group (services/felix-controlplane-service,
\* model/shard/raft_reform/abandon.rs).

\* The restore time line, as an oracle: above every offset given out so far.
\* The design argues it from the clock, which FelixRaftRestoreRepeated.tla
\* checks. The floor alone is not enough: it trails the commits.
Line ==
    1 + MaxOf({x.i : x \in acked} \cup {Len(log[b]) : b \in Brokers}
                \cup {Len(m.log) : m \in msgs} \cup {0})

\* An epoch's first index is one past its padded base. The code starts on
\* the line and refuses unless it is a full gap above the floor and every
\* earlier first index. The model assumes the control-plane clocks agree,
\* so the line is never behind, and does not check that refusal; the Max
\* only keeps the index above both.
AbandonFirst ==
    IF Abandon = "floor" THEN cpFloor.i + 1
    ELSE Max(Line, Max(cpFloor.i + 1, MaxOf({Len(f.base) + 2 : f \in forms} \cup {0})))

\* The same in offsets, with Batch: above every offset given out so far, the
\* floor and every earlier epoch's first offset.
LineOff ==
    MaxOf({x.o + x.ent.n : x \in acked} \cup {NextOffOf(log[b]) : b \in Brokers}
            \cup {NextOffOf(m.log) : m \in msgs} \cup {1})

AbandonFirstOff ==
    IF Abandon = "floor" THEN FloorOff
    ELSE Max(LineOff, Max(FloorOff, MaxOf({f.first + 1 : f \in forms} \cup {0})))

AbandonBase == StartPad(<<>>, AbandonFirst - 1, {AbandonFirstOff}, cpEpoch + 1)

\* The brokers whose copies an abandon gives up.
Stranded == everPlaced \cup placed

NoCopy == [b \in {} |-> 0]

\* With "outside", the dead set is checked in a step of its own, kept as a
\* plan that reads no copy.
AbandonCheck(e) ==
    /\ Abandon = "outside"
    /\ ~Kept
    /\ e = cpEpoch
    /\ e < MaxEpoch
    /\ Cardinality(plans) < MaxPlans
    /\ Stranded \subseteq dead
    /\ [e |-> e, facts |-> NoCopy] \notin plans
    /\ plans' = plans \cup {[e |-> e, facts |-> NoCopy]}
    /\ UNCHANGED brokerVars
    /\ UNCHANGED <<cpEpoch, cpMem, ordered, placed, everPlaced, dead, cpFloor, forms, lost, counters>>
    /\ UNCHANGED diskVars

\* One compare and swap: the dead check, the empty base and its first index,
\* and the placement on l alone. l's first copy id report seeds the epoch;
\* here that is l's copy now. Every record the group held is a documented
\* loss, unless a stranded broker is not dead at the write.
AbandonEpoch(e, l) ==
    LET f == [e |-> e + 1, base |-> AbandonBase, end |-> 0,
              voters |-> {Mid(l)}, cut |-> FALSE, marked |-> FALSE,
              why |-> {"abandon"}, held |-> {},
              baseNext |-> 1, first |-> NextOffOf(AbandonBase), floorOff |-> FormFloorOff,
              lostEnd |-> FormLostEnd(1, NextOffOf(AbandonBase))]
    IN /\ Abandon # "off"
       /\ ~Kept
       /\ e = cpEpoch
       /\ e < MaxEpoch
       /\ IF Abandon = "outside" THEN [e |-> e, facts |-> NoCopy] \in plans
          ELSE Stranded \subseteq dead
       /\ l \notin dead
       /\ f \notin forms
       /\ forms' = forms \cup {f}
       /\ cpEpoch' = e + 1
       /\ cpMem' = Simple({Mid(l)})
       /\ lost' = lost \cup
            {x \in acked : x.e <= e /\ \A b \in Stranded \ dead : ~Has(log[b], x)}
       /\ placed' = {l}
       /\ everPlaced' = {l}
       \* The floor is kept.
       /\ UNCHANGED brokerVars
       /\ UNCHANGED <<ordered, dead, cpFloor, plans, counters>>
       /\ UNCHANGED diskVars

\* A broker declared dead comes back with its copy as it was: a declaration
\* answers for the disk the operator saw, not for what is restored later.
Comeback(b) ==
    /\ Abandon # "off"
    /\ ~Kept
    /\ b \in dead
    /\ returns < MaxReturns
    /\ returns' = returns + 1
    /\ dead' = dead \ {b}
    /\ UNCHANGED brokerVars
    /\ UNCHANGED <<cpEpoch, cpMem, ordered, placed, everPlaced, cpFloor, plans, forms, lost, counters>>
    /\ UNCHANGED <<keptLogs, synced, reserve, cuts, snap>>

\* A voter held the base, so its log is the base and the gap. Anyone else
\* keeps what agrees with the base and is a learner. A broker declared dead
\* is refused. Only the blank voter starts an abandoned epoch: it is
\* reserved through the first index less one, and its first entry lands at
\* the first index ("zero" forms it from index 0 instead).
StartEpoch(b, f) ==
    /\ f \in forms
    /\ f.e = cpEpoch
    /\ f.e > ep[b]
    /\ b \notin dead
    /\ ~Fenced(b)
    /\ Abandoned(f) => Mid(b) \in f.voters /\ Blank(b)
    /\ LET new == IF Abandoned(f) /\ Abandon = "zero" THEN <<>>
                  ELSE IF Mid(b) \in f.voters THEN f.base ELSE CommonPrefix(log[b], f.base)
       IN /\ log' = [log EXCEPT ![b] = new]
          /\ commit' = [commit EXCEPT ![b] = Len(new)]
    /\ ep' = [ep EXCEPT ![b] = f.e]
    /\ term' = [term EXCEPT ![b] = 0]
    /\ role' = [role EXCEPT ![b] = "follower"]
    /\ retired' = [retired EXCEPT ![b] = FALSE]
    /\ boot' = [boot EXCEPT ![b] = Simple(f.voters)]
    \* The start syncs the copy and reserves up to the epoch's first index.
    /\ synced' = IF Kept THEN [synced EXCEPT ![b] = Len(log'[b])] ELSE synced
    /\ reserve' = IF Kept THEN [reserve EXCEPT ![b] = RaiseRes(@, ResAt(f.base, Len(f.base)))] ELSE reserve
    /\ snap' = [snap EXCEPT ![b] = NoSnap]
    /\ UNCHANGED <<cid, match, msgs, acked, elected>>
    /\ UNCHANGED <<cpVars, counters, keptLogs, cuts, returns>>

Next ==
    \/ \E b \in Brokers : \E Q \in SUBSET Brokers : Elect(b, Q)
    \/ \E b \in Brokers : ClientWrite(b) \/ ProposeChange(b) \/ Send(b) \/ ProposeMarker(b)
    \/ \E l, f \in Brokers : Replicate(l, f)
    \/ \E f \in Brokers : \E m \in msgs : Receive(f, m)
    \/ \E l \in Brokers : \E i \in 1..Len(log[l]) : Commit(l, i)
    \/ \E b \in Brokers : StepDown(b) \/ Restart(b) \/ RetiredRejoins(b) \/ Campaign(b)
    \/ \E b \in Brokers : \E n \in 0..Len(log[b]) : Rotate(b, n) \/ PowerCutRotate(b, n)
    \/ \E b \in Brokers : Sync(b) \/ Return(b)
    \/ \E b \in Brokers : \E i \in 1..Len(log[b]) : Snapshot(b, i) \/ Purge(b, i)
    \/ LoseOrdered
    \/ \E b \in Brokers : Place(b) \/ Unplace(b) \/ CpObserve(b) \/ ReportFloor(b)
    \/ \E b \in Brokers : DeclareDead(b) \/ Stop(b) \/ SelfStart(b)
    \/ \E e \in 0..cpEpoch : \E S \in SUBSET Brokers : Plan(e, S)
    \/ \E p \in plans : \E pick \in Brokers : Reform(p, pick)
    \/ \E p \in plans : \E b \in DOMAIN p.facts : \E c \in Copies(b) : ReformKept(p, c)
    \/ \E b \in Brokers : \E f \in forms : StartEpoch(b, f)
    \/ AbandonCheck(cpEpoch)
    \/ \E l \in Brokers : AbandonEpoch(cpEpoch, l) \/ Comeback(l)

Spec == Init /\ [][Next]_vars

--------------------------------------------------------------------------------
\* Checks.

TypeOK ==
    /\ ep \in [Brokers -> 0..MaxEpoch]
    /\ cid \in [Brokers -> 0..(MaxRotations + MaxRejoins + MaxCuts + MaxReturns)]
    /\ \A b \in Brokers : synced[b] <= Len(log[b])
    /\ \A b \in Brokers : snap[b].pg <= snap[b].at /\ snap[b].at <= commit[b]
    /\ term \in [Brokers -> 0..MaxTerm]
    /\ role \in [Brokers -> {"follower", "leader"}]
    /\ retired \in [Brokers -> BOOLEAN]
    /\ cpEpoch \in 0..MaxEpoch
    /\ placed \subseteq Brokers
    /\ everPlaced \subseteq Brokers
    /\ dead \subseteq Brokers
    /\ cpFloor \in [i : Nat, e : 0..MaxEpoch, t : 0..MaxTerm, o : Nat]
    /\ \A p \in plans : p.e \in 0..MaxEpoch /\ DOMAIN p.facts \subseteq Brokers
    /\ \A b \in Brokers : commit[b] <= Len(log[b])
    /\ lost \subseteq acked

OneLeaderPerTerm ==
    \A x, y \in elected : x.e = y.e /\ x.t = y.t => x.b = y.b

\* An acknowledged record outlives its epoch. The only losses allowed are
\* the ones the design documents: no live disk held it any more, or the
\* base was cut and every live disk that held it had it above what that
\* disk vouches for.
AckedSurvive ==
    \A x \in acked \ lost :
        /\ \A f \in forms : f.e > x.e => Has(f.base, x)
        /\ \A b \in Brokers :
            (role[b] = "leader" /\ KeyLess(<<x.e, x.t>>, <<ep[b], term[b]>>))
                => Has(log[b], x)

IsRecord(x) == x.ent.k # "gap"

StateMachineSafety ==
    \A x, y \in acked :
        (x.i = y.i /\ x.ent # y.ent /\ IsRecord(x) /\ IsRecord(y))
            => (x \in lost \/ y \in lost)

\* The offsets [x.o, x.o + n) an acknowledged entry holds. A gap holds none.
HoldsOffsets(x) == IsRecord(x) /\ x.ent.n > 0
Overlap(x, y) == x.o < y.o + y.ent.n /\ y.o < x.o + x.ent.n

OffsetNeverReused ==
    \A x, y \in acked : (HoldsOffsets(x) /\ HoldsOffsets(y) /\ Overlap(x, y))
        => x.ent = y.ent /\ x.o = y.o

\* The name the offset switch's configs check it under.
NoOffsetReuse == OffsetNeverReused

\* With Switch, an entry with no record takes one offset unless a marker is
\* below it in the same log, and the marker takes none; a gap keeps one per
\* index. Every copy and
\* every epoch's base agree, since each is a function of its own prefix.
RuleIsPrefixFunction ==
    Switch =>
        \A l \in {log[b] : b \in Brokers} \cup {f.base : f \in forms} :
            \A j \in 1..Len(l) :
                CASE l[j].k = "rec" -> l[j].n \in 1..MaxBatch
                  \* Under the gate a gap takes what its epoch's record set.
                  [] l[j].k = "gap" -> \/ l[j].n = GapN(SubSeq(l, 1, j - 1))
                                       \/ OffsetsGate /\ \E f \in forms :
                                            j <= Len(f.base) /\ SubSeq(l, 1, j) = SubSeq(f.base, 1, j)
                  \* The marker counts under the rule it starts.
                  [] l[j].k = "marker" -> l[j].n = 0
                  [] OTHER -> l[j].n = NoRecN(SubSeq(l, 1, j - 1))

\* The jump in offsets at an epoch's start, from its base's next offset to
\* its first offset, is split at lostEnd: lost in re-form below it, skipped
\* by re-form above it. None of it is reported as nothing, only offsets the
\* floor saw committed are reported lost, and every acknowledged record the
\* base lost below the floor is.
LossReported ==
    Batch => \A f \in forms :
        /\ f.baseNext <= f.lostEnd /\ f.lostEnd <= f.first
        /\ f.lostEnd <= Max(f.baseNext, f.floorOff)
        /\ \A x \in acked :
            (/\ x.e < f.e /\ x.t > 0 /\ HoldsOffsets(x) /\ ~Has(f.base, x)
             /\ f.baseNext <= x.o /\ x.o < f.floorOff)
                => x.o + x.ent.n <= f.lostEnd

\* What each copy of b reserved: the current one and every kept one.
ReservedBy(b) == {reserve[b]} \cup {k.res : k \in keptLogs[b]}

\* A commit counts the leader's copy and every voter it recorded a match
\* for. Each of them has reserved past the entries counted, in offsets, by
\* the end of the step, on the copy that counted or on one it rotated to.
ReservedCovers ==
    [][\A l \in Brokers :
        (role[l] = "leader" /\ commit'[l] > commit[l] /\ acked' # acked) =>
            \A b \in {l} \cup {f \in Brokers \ {l} : match[l][f] >= commit'[l]} :
                \E r \in ReservedBy(b)' : r.o >= NextOffOf(SubSeq(log[l], 1, commit'[l]))]_vars

\* An epoch starts above every offset an acknowledged record of an earlier
\* epoch holds, unless its base holds that record. OffsetNeverReused fails
\* only after the epoch writes and commits there; this fails when the epoch
\* is written, so a config can stop at the last re-form (EarlierShape).
StartAboveEarlier ==
    \A f \in forms : \A x \in acked :
        (x.e < f.e /\ HoldsOffsets(x) /\ ~Has(f.base, x)) => x.o + x.ent.n <= f.first

\* With Kept, a copy that started an epoch reserved through its first index
\* and first offset, and a rotation carries that on. A re-form that reads
\* such a copy starts above every earlier epoch without the earlier bound.
StartedReservesFirst ==
    Kept => \A f \in forms : \A b \in Brokers :
        ep[b] = f.e => \E r \in ReservedBy(b) : r.i >= Len(f.base) /\ r.o >= f.first

NothingLost == lost = {}

ElectedGroupLeftAlone ==
    [][\A b \in Brokers : (~retired[b] /\ retired'[b]) =>
            \A l \in Brokers : ~(Leads(l) /\ ep[l] = ep[b])]_vars

\* With Kept, AckedSurvive allows any record the vouch rule left out. This
\* bounds it: in an unmarked group where no vote a majority of some voter set
\* reached is above every entry read, or in a group of one under Alone, no acknowledged record a read
\* copy holds below its epoch's cap is lost.
KeptLossBound ==
    [][\A f \in forms' \ forms : f.held \cap lost' = {}]_vars

\* No record is lost while a disk that is not declared dead holds it.
LossNeedsLostDisk ==
    [][\A x \in lost' \ lost : \A b \in Brokers \ dead : ~Has(log[b], x)]_vars

BootIsRecorded ==
    \A b \in Brokers :
        \/ ep[b] = 0 /\ boot[b] = InitConfig
        \/ \E f \in forms : f.e = ep[b] /\ boot[b] = Simple(f.voters)

PlacedIsRecorded ==
    /\ placed \subseteq everPlaced
    /\ \A b \in Brokers : ep[b] = cpEpoch => EverNamed(b) \subseteq everPlaced

\* Not Leads: that has the fence in it.
AbandonedNotLed ==
    \A b \in Brokers :
        (role[b] = "leader" /\ ~retired[b] /\ (DeadRuns \/ b \notin dead))
            => ~\E f \in forms : Abandoned(f) /\ f.e > ep[b]

\* Witnesses: each is an invariant that must fail.

\* A re-form completes and the new epoch commits a record of its own.
NeverCommitsAfterReform == \A x \in acked : x.e = 0 \/ x.t = 0

\* A copy stopped by an apply rotates and takes an append as a learner.
NeverRetiredRejoins ==
    ~(/\ rejoins > 0
      /\ \E b \in Brokers : \E l \in Brokers \ {b} :
            /\ Leads(l) /\ cid[b] > 0 /\ term[b] = term[l]
            /\ log[b] = log[l] /\ Len(log[b]) > 0)

\* The stale-membership case: the change commits and the group re-forms.
NeverReformsAfterChange ==
    ~(/\ forms # {}
      /\ \E x \in acked : x.e = 0 /\ x.ent.k = "cfg" /\ x.ent.v.o = x.ent.v.n)

\* A group re-forms with one voter, which commits a record by itself.
NeverOneVoterCommits ==
    ~(/\ \E f \in forms : Cardinality(f.voters) = 1
      /\ \E x \in acked : x.e > 0 /\ x.t > 0)

\* A restored single copy starts by itself and commits.
NeverSelfStarts ==
    ~(/\ plans = {}
      /\ \E x \in acked : x.e > 0 /\ x.t > 0)

\* A group re-forms without a broker declared dead and commits.
NeverReformsWithoutDead ==
    ~(/\ dead # {}
      /\ \E x \in acked : x.e > 0 /\ x.t > 0)

\* No copy read holds the floor's entry, and the base is cut.
NeverCuts == \A f \in forms : ~f.cut

\* A base ends below the floor and is padded.
NeverPads == \A f \in forms : \A j \in 1..Len(f.base) : f.base[j].k # "gap"

\* A re-form whose base lost an acknowledged marker: the new epoch starts
\* under the old rule.
NeverLosesMarker ==
    ~\E f \in forms : ~HasMarker(f.base) /\ \E x \in acked : x.ent.k = "marker" /\ x.e < f.e

\* The second re-form pads past its base and the floor by a reservation
\* alone: a copy that counted a record and lost it to a power cut still
\* keeps its offset from being given out again.
NeverPadsByReserve ==
    ~/\ cuts = 2
     /\ \E f \in forms : f.e = 2 /\ Len(f.base) > Max(f.end, cpFloor.i)
     /\ \E b \in Brokers : \E k \in keptLogs[b] :
            /\ k.by = "power-cut" /\ k.res.i > Len(k.log)
            /\ \E x \in acked : x.e = k.e /\ x.t > 0 /\ x.i = k.res.i

\* Under the gate an epoch starts below where one offset per gap index
\* would put it.
NeverStartsBelowPad ==
    \A f \in forms :
        f.first >= f.baseNext + Cardinality({j \in (f.end + 1)..Len(f.base) :
                                                f.base[j].k = "gap" /\ f.base[j].n = 0})

\* The cap of an epoch lowers what a copy of it vouches for.
NeverCaps == \A f \in forms : "cap" \notin f.why

\* T keeps one copy whole and cuts another.
NeverVouchesByT == \A f \in forms : "T" \notin f.why

\* At the second re-form a restored epoch-0 copy and an epoch-0 voter
\* declared dead leave the group unmarked, and an epoch-1 record is in the
\* base: the mark looks only at brokers placed in the epoch being closed.
NeverKeepsAcrossOldRestore ==
    ~\E f \in forms :
        /\ f.e = 2 /\ ~f.marked
        /\ \E b \in Brokers : \E k \in keptLogs[b] : k.e = 0 /\ k.by = "restore"
        /\ dead # {}
        /\ \E j \in 1..Len(f.base) : f.base[j].k = "rec" /\ f.base[j].e = 1

\* A group of one re-forms itself, starts the new epoch, loses that copy to a
\* second relaxed crash, and re-forms again keeping an epoch-1 record. Epoch
\* 2 then commits a record of its own.
NeverReformsAloneTwice ==
    ~/\ \E b \in Brokers : \E k0, k1 \in keptLogs[b] : k0.e = 0 /\ k1.e = 1
     /\ \E f \in forms : f.e = 2 /\ \E j \in 1..Len(f.base) : f.base[j].k = "rec" /\ f.base[j].e = 1
     /\ \E x \in acked : x.e = 2 /\ x.t > 0

\* The copy a self re-form made the voter loses a relaxed crash after the
\* epoch is written and before it starts, and the group re-forms again and
\* commits.
NeverRecoversFromCutBeforeStart ==
    ~/\ \E b \in Brokers : \E f \in forms : \E k \in keptLogs[b] :
            f.e = 1 /\ k.e = 0 /\ <<b, k.cid>> \in f.voters
     /\ \E x \in acked : x.e = 2 /\ x.t > 0

\* An abandoned epoch commits a record of its own.
NeverAbandonCommits ==
    ~\E x \in acked : \E f \in forms : Abandoned(f) /\ x.e = f.e /\ x.t > 0

\* Every voter set that a membership entry in a copy the re-form read holds,
\* purged or not, is one the re-form knew: the seed, an ordered target, or
\* a membership it read.
NeverHidesMembership == \A f \in forms : "missed" \notin f.why

\* A witness: no re-form read a copy whose purge hid one of the epoch's
\* membership entries from it.
NeverPurgeHidesEntry == \A f \in forms : "hidden" \notin f.why

\* A learner that no membership names holds a record.
NeverLearnerHolds ==
    \A b \in Brokers \ InitBrokers : \A j \in 1..Len(log[b]) : log[b][j].k # "rec"

--------------------------------------------------------------------------------
\* The shape of the two re-form configs (ACTION_CONSTRAINT). It cuts only
\* interleavings their scenarios do not need: epoch 0 sees only the command
\* and the faults that leave its empty logs alone, each later epoch takes at
\* most one write, and the plan to close epoch 1 waits until epoch 1
\* committed a record. Records of an older epoch read at a re-form are
\* checked by the one re-form configs.
EpochOneCommitted == \E x \in acked : x.e = 1 /\ x.t > 0

TwoReformsShape ==
    /\ cpEpoch = 0 => UNCHANGED <<term, log, commit, msgs, cuts>>
    /\ writes' # writes => writes < cpEpoch
    /\ (cpEpoch = 1 /\ plans' # plans) => EpochOneCommitted

\* The shape of the OldKept configs: epoch 0 writes and a broker is declared
\* dead in it; epoch 1 elects nobody, and the dead broker returns in it with
\* its epoch-0 copy, which the second re-form reads. The configs give epoch 0
\* two terms: one dead voter of three no longer marks the epoch, so the cap
\* is reached only when a later vote no entry carries leaves the first
\* re-form at the saved commits.
OldKeptShape ==
    /\ writes' # writes => cpEpoch = 0
    /\ dead' \ dead # {} => cpEpoch = 0
    /\ returns' # returns => cpEpoch = 1
    /\ elected' # elected => cpEpoch = 0

\* The shape of the KeptEarlier configs (#3423). Epoch 0 writes and elects;
\* epoch 1 elects nobody, so all it serves is its base. Epoch 0 declares at
\* most one broker dead, before anyone is elected: two dead there can be
\* every copy that counted a record, the documented residual of a trailing
\* floor. Faults that move a reservation (a power cut, a rotation, a
\* return) wait for epoch 1, and nothing runs once the last epoch is
\* written: StartAboveEarlier is decided at that write.
EarlierShape ==
    /\ cpEpoch < MaxEpoch
    /\ writes' # writes => cpEpoch = 0
    /\ elected' # elected => cpEpoch = 0
    /\ (cpEpoch = 0 /\ dead' # dead) => dead = {} /\ elected = {}
    /\ <<cuts', rotations', returns'>> # <<cuts, rotations, returns>> => cpEpoch = 1

\* The KeptEarlier configs stop at depth 22 (CONSTRAINT). Every trace that
\* reaches the second re-form with one write, one return, one rotation and
\* the dead declarations fits in it; the AllDeadNoEarlier violation is at 14.
EarlierDepth == TLCGet("level") <= 22

\* The shape of the KeptPurge configs (issue 2689): a write only before the
\* move; once the move is done the list of ordered targets can be lost
\* (with OrdersLost), before any snapshot; a snapshot only to the saved
\* commit, and only once the list is lost; the faults only after some copy
\* purged. They stop at depth 25 (PurgeDepth), which holds a move, a lost
\* list, a snapshot and a purge on every copy, and a re-form.
PurgeShape ==
    /\ writes' # writes => steps = 0
    /\ (ordered' # ordered /\ steps' = steps) =>
            steps = MaxChangeSteps /\ snap = [b \in Brokers |-> NoSnap]
    /\ snap' # snap =>
            /\ steps = MaxChangeSteps
            /\ OrdersLost => OrderedLost(0)
            /\ \A b \in Brokers : snap'[b].at \in {snap[b].at, commit[b]}
    /\ <<rotations', cuts', dead'>> # <<rotations, cuts, dead>> =>
            \E b \in Brokers : snap[b].pg > 0
PurgeDepth == TLCGet("level") <= 25

\* The small KeptPurge config: no power cut, so nothing reads `synced` and
\* the copies never sync, and a shallower bound.
PurgeShapeSmall ==
    /\ PurgeShape
    /\ (log' = log /\ ep' = ep) => synced' = synced
PurgeDepthSmall == TLCGet("level") <= 21
================================================================================
