--------------------------- MODULE FelixRaftRestore --------------------------
(***************************************************************************)
(* Offsets across a restore from a backup point, as docs/per-shard-raft.md *)
(* decides it ("A restore from a backup point is a re-form").              *)
(*                                                                         *)
(* One shard, one group. Epoch 0 runs and acknowledges records at offsets  *)
(* 1, 2, ... (an offset is a Raft index here). An offset is acknowledged  *)
(* once a majority wrote it or on the lease, which can be before it        *)
(* commits, so the commit trails the acknowledged mark, and the copy's     *)
(* saved commit trails both. Every copy reserves before                    *)
(* it writes: when a write passes its reservation it first raises it to    *)
(* the write's index plus Step (raft-reserved). The control plane keeps    *)
(* the last commit offset a leader reported as its floor.                  *)
(*                                                                         *)
(* The backup, in the guide's order:                                       *)
(*                                                                         *)
(*   TakePoint -- felixctl backup-point reads the leader's acknowledged    *)
(*                mark, at or past its commit.                             *)
(*   CopyDir   -- the operator copies that leader's shard directory while  *)
(*                it runs. The copy holds the point, its saved commit and  *)
(*                the reservation the copy had then.                       *)
(*   Export    -- the control plane is exported, with the floor it had     *)
(*                then. It can come before or after the other two.         *)
(*                                                                         *)
(* Restore replaces the whole cluster with the backup: epoch 0 stops for   *)
(* good, the copied directory is cut back to the point with its saved      *)
(* commit set to the point (raised when below), and the re-form, which     *)
(* vouches for the copy only through its saved commit and refuses a base   *)
(* that does not end at the point, starts epoch 1 at                       *)
(*                                                                         *)
(*   max(point + 1 + Gap, floor + 1, reservation + 1)                      *)
(*                                                                         *)
(* where the floor and the reservation are the restored ones. Gap is the  *)
(* restore offset gap, 2^40 by default (`raft reform plan --offset-gap`);  *)
(* Gap = 0 is a restore with none. The code's point is the point's offset, *)
(* one past its last record, so point + 1 here is that offset. The gap     *)
(* holds only while no more than Gap offsets were acknowledged after the   *)
(* point: MaxAfter bounds it.                                              *)
(* Epoch 1 then gives out offsets from its first index (NewWrite).         *)
(*                                                                         *)
(* The cut's check of the entry below the point against the point's term   *)
(* is not modelled: the copy here never holds another leader's entries.    *)
(*                                                                         *)
(* Checked:                                                                *)
(*                                                                         *)
(*   BackedUpNeverReused -- no offset acknowledged by the time the         *)
(*                         directory was copied is given out again by      *)
(*                         epoch 1. What the design as built claims.       *)
(*   OffsetNeverReused   -- no offset epoch 0 acknowledged, before or      *)
(*                         after the backup, is given out again. Needs the *)
(*                         gap.                                            *)
(*   BaseKept            -- epoch 1 starts above the point.                *)
(*   RestoresAtPoint     -- a restore is refused only when the copy does   *)
(*                         not reach the point.                            *)
(*                                                                         *)
(* Knobs:                                                                  *)
(*                                                                         *)
(*   NoReserve  -- the first index leaves out the restored reservation.    *)
(*   LeaderMoves -- the copied copy can stop leading after the point and   *)
(*                 fall behind, so epoch 0 commits without it.             *)
(*   RaiseOnCut -- the cut raises a saved commit below the point. FALSE    *)
(*                 only lowers one above it.                               *)
(*                                                                         *)
(* Abstracted: the other copies of epoch 0 are only the commits they make  *)
(* without the copied one. A restored follower copy is removed, so it      *)
(* carries nothing. The re-form's plan, stop and vouch rules are           *)
(* FelixRaftReform.tla's.                                                  *)
(*                                                                         *)
(* The offset switch (Switch, an override, FALSE by default): epoch 0's    *)
(* log holds blank entries that take no offset, so an offset is no longer  *)
(* an index. Ack, the point, the floor and epoch 1's offsets count         *)
(* offsets; the commit, the saved commit, the reservation and the copy's   *)
(* snapshot count indexes (an index bounds the offsets below it). The cut  *)
(* turns the point into an index with index_at_point: the last entry       *)
(* whose end is at or below the point, so trailing blanks stay. CutFirst   *)
(* picks the entry holding the last record instead, which cuts those       *)
(* blanks and refuses a copy whose snapshot covers one.                    *)
(*                                                                         *)
(*   CutEndsAtPoint -- the restored copy ends exactly at the point.        *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    MaxWrites,      \* offsets epoch 0 acknowledges at most
    MaxAfter,       \* offsets acknowledged after the point at most
    MaxNew,         \* offsets epoch 1 gives out at most
    Step,           \* how far past the write a reservation raise goes
    Gap,            \* the restore offset gap
    NoReserve,
    LeaderMoves,
    RaiseOnCut

\* Overridden by the switch configurations: Switch <- SwitchOn, and
\* CutFirst <- CutFirstOn for index_at_point picking the first entry at the
\* point. MaxBlanks bounds the blank entries epoch 0 writes.
Switch == FALSE
SwitchOn == TRUE
CutFirst == FALSE
CutFirstOn == TRUE
MaxBlanks == 2

\* Not yet set. An integer, so TLC can compare it with offsets.
None == -1

ASSUME Step >= 1 /\ Gap \in Nat /\ MaxAfter >= 1

VARIABLES
    acked,      \* epoch 0's highest acknowledged offset
    commit,     \* epoch 0's commit, at or below acked
    saved,      \* the copied copy's saved commit
    written,    \* the copied copy's last written index
    reserve,    \* the copied copy's reservation
    leads,      \* the copied copy still leads
    floor,      \* the control plane's floor
    point,      \* the backup point
    bkReserve,  \* the reservation in the copied directory
    copiedAt,   \* acked when the directory was copied
    bkWritten,  \* the last index in the copied directory
    bkSaved,    \* the saved commit in the copied directory
    refused,    \* the re-form refused the restored copy
    bkFloor,    \* the floor in the export
    first,      \* epoch 1's first offset, None before the restore
    newN,       \* offsets epoch 1 gave out
    log,        \* Switch: epoch 0's log, each entry the offsets it takes
    snap,       \* Switch: the copied copy's snapshot index
    bkLog,      \* Switch: the log in the copied directory
    bkSnap      \* Switch: the snapshot index in the copied directory

vars == <<acked, commit, saved, written, reserve, leads, floor, point,
          bkReserve, copiedAt, bkWritten, bkSaved, refused, bkFloor, first,
          newN, log, snap, bkLog, bkSnap>>

\* The variables a step of epoch 0 or of the backup leaves alone.
restored == <<refused, first, newN>>
copied == <<bkReserve, copiedAt, bkWritten, bkSaved, bkLog, bkSnap>>

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(a, b) == IF a < b THEN a ELSE b

Running == first = None /\ ~refused

\* The offset after the first k entries of l; without the switch an offset
\* is an index.
EndOf(l, k) == IF Switch THEN Cardinality({i \in 1..k : l[i] = 1}) ELSE k
Ends(k) == EndOf(log, k)
BkEnds(k) == EndOf(bkLog, k)
BkLen == IF Switch THEN Len(bkLog) ELSE bkWritten

\* Epoch 0's last index: without the switch every acknowledged offset is an
\* entry, and the copy writes no further than that.
LogLen == IF Switch THEN Len(log) ELSE acked

\* What the entry written next may take: a record, or a blank.
Takes ==
    (IF Ends(LogLen) < MaxWrites THEN {1} ELSE {})
    \cup (IF Switch /\ Len(SelectSeq(log, LAMBDA t : t = 0)) < MaxBlanks
          THEN {0} ELSE {})

Init ==
    /\ acked = 0
    /\ commit = 0
    /\ saved = 0
    /\ written = 0
    /\ reserve = 0
    /\ leads = TRUE
    /\ floor = 0
    /\ point = None
    /\ bkReserve = None
    /\ copiedAt = None
    /\ bkWritten = None
    /\ bkSaved = None
    /\ refused = FALSE
    /\ bkFloor = None
    /\ first = None
    /\ newN = 0
    /\ log = <<>>
    /\ snap = 0
    /\ bkLog = <<>>
    /\ bkSnap = 0

\* The copy writes its next index: a leader past the commit, a follower that
\* fell behind only up to it. The reservation is raised and synced first.
Write ==
    /\ Running
    /\ ~Switch
    /\ IF leads THEN written = acked ELSE written < acked
    /\ written < MaxWrites
    /\ written' = written + 1
    /\ reserve' = IF written + 1 > reserve THEN written + Step ELSE reserve
    /\ UNCHANGED <<acked, commit, saved, leads, floor, point, bkFloor, log, snap>>
    /\ UNCHANGED copied /\ UNCHANGED restored

\* With the switch: a leading copy appends a record or a blank once its
\* records are acknowledged; a follower copies the next entry.
WriteSw ==
    /\ Running
    /\ Switch
    /\ IF leads
       THEN /\ written = Len(log) /\ acked = Ends(written)
            /\ \E t \in Takes : log' = Append(log, t)
       ELSE /\ written < Len(log) /\ UNCHANGED log
    /\ written' = written + 1
    /\ reserve' = IF written + 1 > reserve THEN written + Step ELSE reserve
    /\ UNCHANGED <<acked, commit, saved, leads, floor, point, bkFloor, snap>>
    /\ UNCHANGED copied /\ UNCHANGED restored

\* With the switch, once the copy stopped leading: the others append.
AppendOther ==
    /\ Running
    /\ Switch
    /\ ~leads
    /\ \E t \in Takes : log' = Append(log, t)
    /\ UNCHANGED <<acked, commit, saved, written, reserve, leads, floor, point,
                   bkFloor, snap>>
    /\ UNCHANGED copied /\ UNCHANGED restored

\* Epoch 0 acknowledges its next offset, on a written majority or the
\* lease, before or at its commit. While the copy leads it wrote the entry
\* first; once it stopped leading the others take it without it.
Ack ==
    /\ Running
    /\ acked < MaxWrites
    /\ point = None \/ acked < point + MaxAfter
    /\ IF Switch THEN acked < Ends(Len(log)) ELSE ~leads \/ written > acked
    /\ acked' = acked + 1
    /\ UNCHANGED <<commit, saved, written, reserve, leads, floor, point, bkFloor, log, snap>>
    /\ UNCHANGED copied /\ UNCHANGED restored

\* The commit catches up with acknowledged offsets.
Commit ==
    /\ Running
    /\ \E c \in (commit + 1)..LogLen : Ends(c) <= acked /\ commit' = c
    /\ UNCHANGED <<acked, saved, written, reserve, leads, floor, point, bkFloor, log, snap>>
    /\ UNCHANGED copied /\ UNCHANGED restored

\* The copy saves a commit it knows of and holds, behind the commit.
SaveCommit ==
    /\ Running
    /\ \E c \in (saved + 1)..Min(commit, written) : saved' = c
    /\ UNCHANGED <<acked, commit, written, reserve, leads, floor, point, bkFloor, log, snap>>
    /\ UNCHANGED copied /\ UNCHANGED restored

\* With the switch the copy may snapshot up to its saved commit.
Snapshot ==
    /\ Running
    /\ Switch
    /\ \E i \in (snap + 1)..saved : snap' = i
    /\ UNCHANGED <<acked, commit, saved, written, reserve, leads, floor, point,
                   bkFloor, log>>
    /\ UNCHANGED copied /\ UNCHANGED restored
    /\ UNCHANGED copied /\ UNCHANGED restored

\* The floor trails: a leader reports some commit offset it reached.
Report ==
    /\ Running
    /\ \E f \in (floor + 1)..Ends(commit) : floor' = f
    /\ UNCHANGED <<acked, commit, saved, written, reserve, leads, point, bkFloor, log, snap>>
    /\ UNCHANGED copied /\ UNCHANGED restored

StepDown ==
    /\ Running
    /\ LeaderMoves
    /\ leads
    /\ point # None
    /\ leads' = FALSE
    /\ UNCHANGED <<acked, commit, saved, written, reserve, floor, point, bkFloor, log, snap>>
    /\ UNCHANGED copied /\ UNCHANGED restored

TakePoint ==
    /\ Running
    /\ point = None
    /\ leads
    /\ point' = acked
    /\ UNCHANGED <<acked, commit, saved, written, reserve, leads, floor, bkFloor, log, snap>>
    /\ UNCHANGED copied /\ UNCHANGED restored

CopyDir ==
    /\ Running
    /\ point # None
    /\ bkReserve = None
    /\ bkReserve' = reserve
    /\ copiedAt' = acked
    /\ bkWritten' = written
    /\ bkSaved' = saved
    /\ bkLog' = IF Switch THEN SubSeq(log, 1, written) ELSE <<>>
    /\ bkSnap' = snap
    /\ UNCHANGED <<acked, commit, saved, written, reserve, leads, floor, point, bkFloor, log, snap>>
    /\ UNCHANGED restored

Export ==
    /\ Running
    /\ bkFloor = None
    /\ bkFloor' = floor
    /\ UNCHANGED <<acked, commit, saved, written, reserve, leads, floor, point, log, snap>>
    /\ UNCHANGED copied /\ UNCHANGED restored

FirstIndex ==
    Max({point + 1 + Gap, bkFloor + 1}
        \cup (IF NoReserve THEN {} ELSE {bkReserve + 1}))

\* The copy holds every record up to the point.
Reaches == BkEnds(BkLen) >= point

\* index_at_point: the index the cut keeps through. Defined once Reaches.
CutAt ==
    IF ~Switch THEN point
    ELSE IF CutFirst
    THEN CHOOSE k \in 0..BkLen : BkEnds(k) = point /\ \A j \in 0..k - 1 : BkEnds(j) < point
    ELSE CHOOSE k \in 0..BkLen : BkEnds(k) <= point /\ \A j \in k + 1..BkLen : BkEnds(j) > point

\* The copy's saved commit after the cut to the point.
CutSaved == IF RaiseOnCut THEN CutAt ELSE Min(bkSaved, CutAt)

\* The cut needs the point in the copy and no snapshot past the cut, and
\* the plan vouches for the copy only through its saved commit, so it
\* refuses a base below the point.
Restore ==
    /\ Running
    /\ point # None /\ bkReserve # None /\ bkFloor # None
    /\ IF Reaches /\ bkSnap <= CutAt /\ CutSaved = CutAt
       THEN first' = FirstIndex /\ UNCHANGED refused
       ELSE refused' = TRUE /\ UNCHANGED first
    /\ UNCHANGED <<acked, commit, saved, written, reserve, leads, floor, point, bkFloor, newN, log, snap>>
    /\ UNCHANGED copied

NewWrite ==
    /\ first # None
    /\ newN < MaxNew
    /\ newN' = newN + 1
    /\ UNCHANGED <<acked, commit, saved, written, reserve, leads, floor, point, bkFloor, log, snap>>
    /\ UNCHANGED copied /\ UNCHANGED <<refused, first>>

Next ==
    \/ Write \/ WriteSw \/ AppendOther \/ Ack \/ Commit \/ SaveCommit
    \/ Snapshot \/ Report \/ StepDown
    \/ TakePoint \/ CopyDir \/ Export
    \/ Restore \/ NewWrite

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------

NewOffsets == IF newN = 0 THEN {} ELSE first..(first + newN - 1)

\* Every count is at or below a synced reservation, on the copy that wrote it.
ReserveCovers == written <= reserve

BackedUpNeverReused ==
    copiedAt # None => NewOffsets \cap 1..copiedAt = {}

OffsetNeverReused == NewOffsets \cap 1..acked = {}

BaseKept == first # None => first > point

\* A refusal is right when the copy misses a record or its snapshot covers
\* one past the point; no cut takes that back.
RestoresAtPoint == refused => ~Reaches \/ BkEnds(bkSnap) > point

CutEndsAtPoint == first # None => BkEnds(CutAt) = point

=============================================================================
