------------------------ MODULE FelixRaftStreamPurge ------------------------
(***************************************************************************)
(* Freeing disk on a Raft stream shard: purging the log below a head trim  *)
(* and installing a stream snapshot (issue 2602).                          *)
(*                                                                         *)
(* An offset is a Raft index, except with Switch (defined below Gap). A   *)
(* head trim is an entry trim(f): every record below offset f is           *)
(* unreadable once a member applies it. A trim names a floor no higher     *)
(* than its own offset (the trim proposal allows the offset it lands at),  *)
(* so the trim entry is never below its floor. Floors are offsets: a purge *)
(* reaches the last entry of the member's log wholly below its floor, an   *)
(* index it finds by walking its own log (`below_floor`).                  *)
(* A member answers a read below its floor with the trim's headers, so the *)
(* headers travel with the floor.                                          *)
(*                                                                         *)
(* A member purges its own log up to P in two steps: it writes and fsyncs  *)
(* a stream snapshot at P, then drops its log up to P. The snapshot holds  *)
(* P, the tables as of P, and the floor and headers the member has applied *)
(* (the carried floor, above P). The tables (producers, groups, cut        *)
(* batches) are a fold: the number of records, the number of trims that    *)
(* raised the floor, and the floor as of the index. Like the real tables,  *)
(* the fold is wrong when an entry is applied twice or skipped, and it     *)
(* reads the floor, so a snapshot that mixed P with the carried floor      *)
(* would be caught.                                                        *)
(*                                                                         *)
(* A member whose next entry the leader has purged can only be sent the    *)
(* leader's snapshot. It installs it only when every entry the snapshot    *)
(* skips is below the floor the snapshot carries; otherwise it refuses, as *)
(* every stream member refuses a snapshot today.                           *)
(*                                                                         *)
(* A re-form starts a new epoch from the copies an operator's command      *)
(* reads (FelixRaftReform.tla has the command). Copies not read are        *)
(* declared dead. The new epoch's base is the highest log id a read copy   *)
(* vouches for, padded to the offset floor the control plane holds (the    *)
(* last commit a leader reported), and the new epoch gives out offsets     *)
(* above it.                                                               *)
(*                                                                         *)
(* Checked:                                                               *)
(*                                                                         *)
(*   NoReadBelowFloor  -- a leader serving reads (it has applied every     *)
(*                        committed entry) serves no record below the      *)
(*                        highest floor any live member ever had.          *)
(*   NoAckedLoss       -- every member holds every committed record at or  *)
(*                        above the committed floor, up to the end of its  *)
(*                        log. No purge and no install removes one.        *)
(*   PurgeBelowFloor   -- a member that purged anything purged below its   *)
(*                        floor.                                           *)
(*   AppliedCoversPurge -- a member's state covers every entry it dropped, *)
(*                        across restarts.                                 *)
(*   TablesAgree       -- every member's tables are the fold of the log    *)
(*                        up to the entry it has applied, across purges,   *)
(*                        installs and restarts.                           *)
(*   HeadersAgree      -- a member with a floor answers with the headers   *)
(*                        of a trim that named that floor.                 *)
(*   OffsetNeverReused -- a re-form never gives out again a committed      *)
(*                        offset that a copy it read held or installed a   *)
(*                        snapshot or floor for (a history variable).      *)
(*   MembersAgree, RuleIsPrefixFunction, Monotone, NoOffsetReuse,          *)
(*   FreshAboveCommitted -- with Switch (the offset switch, see below Gap).*)
(*   CatchUpPossible   -- a member behind the leader's purge can install   *)
(*                        the leader's snapshot. Not safety: a member that *)
(*                        fails it is stuck until a later purge.           *)
(*                                                                         *)
(* Each knob removes one rule:                                             *)
(*                                                                         *)
(*   PurgeBelowFloorRule = FALSE -- a purge is bounded by the applied      *)
(*                        entry only, not by the floor.                    *)
(*   PurgeFloorEntry      -- (override) a purge also takes the entry the   *)
(*                        floor offset starts at, so a record at the floor *)
(*                        goes with it.                                    *)
(*   InstallRule = FALSE  -- a member installs any snapshot ahead of it.   *)
(*   InstallFloor         -- what an install does to the member's durable  *)
(*                        floor. "replace" stores the leader's snapshot as *)
(*                        it is, so a snapshot carrying a lower floor than *)
(*                        the member's lowers it at the next restart (a    *)
(*                        plain Raft install replaces the whole state      *)
(*                        machine, so it lowers it at once). "max" stores  *)
(*                        the higher of the two floors with that floor's   *)
(*                        headers. "refuse" refuses a snapshot carrying a  *)
(*                        floor below the member's.                        *)
(*   LeaderCaps = FALSE   -- the leader purges past a member's match.      *)
(*   SnapAtApplied = TRUE -- the snapshot is taken at the applied entry    *)
(*                        and the purge goes below it, as a plain Raft     *)
(*                        snapshot would be.                               *)
(*   TablesAtApplied = TRUE -- the snapshot is at the purge point but its  *)
(*                        tables are the member's current ones.            *)
(*   SnapFloorAtP = FALSE -- the snapshot holds one floor, the carried     *)
(*                        one, and the tables fold from it: they lose the  *)
(*                        floor as of P.                                   *)
(*   SnapCarriesHeaders = FALSE -- the snapshot carries the floor but not  *)
(*                        the headers of the trim that set it.             *)
(*   DropFirst = TRUE     -- a purge drops the log before the snapshot is  *)
(*                        durable.                                         *)
(*   ReformCarriesFloor = FALSE -- a re-form keeps each copy's own floor,  *)
(*                        not the highest floor it read.                   *)
(*   ReformStoresFloor = FALSE -- the re-form raises the floor in memory   *)
(*                        only, so a restart loses it.                     *)
(*   ReformReads          -- what a re-form reads of a copy: "full" is its *)
(*                        last entry, purged id and floor; "purged"        *)
(*                        leaves the floor out; "logged" reads a floor     *)
(*                        only from a copy that installed or whose log     *)
(*                        reaches it, not one a re-form carried in;        *)
(*                        "entries" reads the last                         *)
(*                        entry only, so an empty log reads as nothing.    *)
(*                                                                         *)
(* Abstracted: terms and uncommitted divergence (FelixRaft.tla has them;   *)
(* here one global log, and a member holds a prefix of it), votes (a new   *)
(* leader is any member holding the committed log), record payloads, and   *)
(* lost disks (a copy not read at a re-form is the same thing). The        *)
(* producer table's own rules at a purge and an install are                *)
(* FelixRaftBatch.tla's; here only that the table travels at the right     *)
(* index. A member's log and snapshot are durable; a restart rolls its     *)
(* state machine back to its snapshot and applies the log again.           *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Members,
    Voters,              \* the rest of Members are learners
    MaxIndex,
    MaxTrims,
    MaxChanges,          \* changes of leader
    MaxRestarts,
    MaxReforms,
    PurgeBelowFloorRule,
    InstallRule,
    InstallFloor,
    LeaderCaps,
    SnapAtApplied,
    TablesAtApplied,
    SnapFloorAtP,
    SnapCarriesHeaders,
    DropFirst,
    ReformReads,
    ReformCarriesFloor,
    ReformStoresFloor

ASSUME
    /\ Voters \subseteq Members /\ Voters # {}
    /\ MaxIndex \in Nat /\ MaxTrims \in Nat /\ MaxChanges \in Nat
    /\ MaxRestarts \in Nat /\ MaxReforms \in Nat
    /\ PurgeBelowFloorRule \in BOOLEAN /\ InstallRule \in BOOLEAN
    /\ LeaderCaps \in BOOLEAN /\ SnapAtApplied \in BOOLEAN
    /\ TablesAtApplied \in BOOLEAN /\ SnapFloorAtP \in BOOLEAN
    /\ SnapCarriesHeaders \in BOOLEAN /\ DropFirst \in BOOLEAN
    /\ ReformCarriesFloor \in BOOLEAN /\ ReformStoresFloor \in BOOLEAN
    /\ ReformReads \in {"full", "purged", "logged", "entries"}
    /\ InstallFloor \in {"replace", "max", "refuse"}

VARIABLES
    log,      \* every entry of the current epoch's history, in order
    commit,
    leader,
    live,     \* members not declared dead at a re-form
    len,      \* per member: it holds entries purged+1 .. len
    purged,
    pend,     \* per member: a purge point between its two steps, else 0
    applied,
    floor,    \* per member: the highest floor it has applied, installed or
              \* been given by a re-form; reads below it are refused
    hdr,      \* per member: the trim whose headers it answers with, else 0
    tbl,      \* per member: its tables, as of applied
    snap,     \* per member: its durable stream snapshot
    cpFloor,  \* the control plane's offset floor: a commit a leader reported
    reused,   \* history: a re-form gave out an offset a read copy vouched for
    installed, \* history: the members that installed a snapshot
    given,    \* history, per member: the highest committed offset it held or
              \* installed a snapshot or floor for
    hiFloor,  \* history, per member: the highest floor it ever had
    trimF,    \* history: trimF[h] is the floor trim h named
    post,     \* history: "write" and "purge" once one happened after a re-form;
              \* with two re-forms allowed, also "writeMid", "trimMid" and
              \* "raiseMid" for a write, a proposed trim and an applied floor
              \* raise between the first re-form and the second; "lowInst"
              \* once a member installed a snapshot carrying a floor below
              \* its own, and "instMx" once a member installed a snapshot
              \* that such an install rewrote
    trims, changes, restarts, reforms,
    hiOff,    \* history, with Switch: the highest offset of a committed record
    stored    \* per member, with FloorFromStorage: raft-floor [f, h] on disk

vars == <<log, commit, leader, live, len, purged, pend, applied, floor, hdr,
          tbl, snap, cpFloor, reused, installed, given, hiFloor, trimF, post,
          trims, changes, restarts, reforms, hiOff, stored>>

Symm == Permutations(Voters) \cup Permutations(Members \ Voters)

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y

Rec == [kind |-> "rec", f |-> 0, h |-> 0]
Trim(f, h) == [kind |-> "trim", f |-> f, h |-> h]
Gap == [kind |-> "gap", f |-> 0, h |-> 0]

\* The offset switch, set by override in a cfg. Without it an offset is the
\* index. With it the log also holds the switch's marker and a new
\* leader's blank entry, and from a marker on an entry that holds no
\* record, the marker included, takes no offset. A re-form's gap keeps one offset per index
\* (FelixRaftReform.tla checks why).
Switch == FALSE
SwitchOn == TRUE
SnapDropsRule == FALSE
PurgeFloorEntry == FALSE
Yes == TRUE
No == FALSE
FloorFromStorage == FALSE
FloorStorageOn == TRUE
PurgeStoresFloor == TRUE
AllowGroupWrite == FALSE
GroupWritesOn == TRUE
Marker == [kind |-> "marker", f |-> 0, h |-> 0]
Blank == [kind |-> "blank", f |-> 0, h |-> 0]
Grp == [kind |-> "grp", f |-> 0, h |-> 0]

\* The offsets log[i] takes when it comes under rule `sw`. A marker is
\* switched itself, so it takes none.
Take(i, sw) ==
    IF log[i].kind \in {"rec", "gap"} \/ ~(sw \/ log[i].kind = "marker") THEN 1 ELSE 0

\* The offset of entry hi, walking from entry lo at offset o under rule sw.
RECURSIVE OffFrom(_, _, _, _)
OffFrom(o, sw, lo, hi) ==
    IF lo >= hi THEN o
    ELSE OffFrom(o + Take(lo, sw), sw \/ log[lo].kind = "marker", lo + 1, hi)

\* The offset and the rule of entry i, from the whole log.
GOff(i) == OffFrom(1, FALSE, 1, i)
GSw(i) == \E j \in 1..(i - 1) : log[j].kind = "marker"
\* Without Switch the offset is the index, and skipping the walk keeps those
\* configs' cost as it was.
Off(i) == IF Switch THEN GOff(i) ELSE i

\* hiOff once the log is committed up to index i (a re-form commits its kept
\* prefix, whose offsets it does not change).
HiOffTo(i) ==
    IF Switch
    THEN Max({hiOff} \cup {GOff(j) : j \in {k \in (commit + 1)..Min({i, Len(log)}) :
                                                log[k].kind = "rec"}})
    ELSE hiOff

\* Records in log[lo..hi].
Recs(lo, hi) == Cardinality({i \in lo..hi : log[i].kind = "rec"})

\* The floor of the trims in log[1..hi].
FloorUpTo(hi) == Max({1} \cup {log[i].f : i \in {j \in 1..hi : log[j].kind = "trim"}})

\* Floor and headers rebuilt from member m's raft-floor and held trims in lo..hi.
HeldTrimsAt(lo, hi) == {i \in lo..hi : log[i].kind = "trim"}
DiskFloorFAt(m, lo, hi) ==
    Max({stored[m].f} \cup {log[i].f : i \in HeldTrimsAt(lo, hi)})
DiskFloorHAt(m, lo, hi) ==
    LET F == DiskFloorFAt(m, lo, hi) IN
    IF F = 1 THEN 0
    ELSE Max((IF stored[m].f = F THEN {stored[m].h} ELSE {})
             \cup {log[i].h : i \in {j \in HeldTrimsAt(lo, hi) : log[j].f = F}})

\* The tables: records applied, trims that raised the floor, the floor, and
\* (with AllowGroupWrite) group writes applied. cur is the floor a step compares
\* a trim against.
Tbl0 ==
    IF AllowGroupWrite THEN [n |-> 0, r |-> 0, f |-> 1, g |-> 0]
    ELSE [n |-> 0, r |-> 0, f |-> 1]
Step(t, e, cur) ==
    CASE e.kind = "rec" -> [t EXCEPT !.n = @ + 1]
      [] e.kind = "trim" /\ e.f > cur -> [t EXCEPT !.r = @ + 1, !.f = e.f]
      [] AllowGroupWrite /\ e.kind = "grp" -> [t EXCEPT !.g = @ + 1]
      [] OTHER -> t

RECURSIVE FoldFrom(_, _, _)
FoldFrom(t, lo, hi) ==
    IF lo > hi THEN t ELSE FoldFrom(Step(t, log[lo], t.f), lo + 1, hi)

Fold(hi) == FoldFrom(Tbl0, 1, hi)

\* Every floor a live member ever had came from a committed trim. A restart
\* that loses a floor does not lower this.
CommittedFloor == Max({FloorUpTo(commit)} \cup {hiFloor[m] : m \in live})

RaiseHiFloor == hiFloor' = [k \in Members |-> Max({hiFloor[k], floor'[k]})]

\* A snapshot: its index, the tables as of it, and the carried floor and
\* headers, which are the member's at the purge. mx marks a snapshot an
\* install under "max" rewrote with the member's higher floor.
NoSnap == [idx |-> 0, tbl |-> Tbl0, floor |-> 1, hdr |-> 0, mx |-> FALSE]

\* Where a member's own log starts: at its snapshot's carried offset and
\* rule when it purged there, else at what the log said when it purged
\* (raft-purged keeps the end it read from the log).
MStart(m) ==
    IF Switch /\ purged[m] > 0 /\ snap[m].idx = purged[m]
    THEN [o |-> snap[m].next, sw |-> snap[m].sw]
    ELSE [o |-> GOff(purged[m] + 1), sw |-> GSw(purged[m] + 1)]
\* The offset and rule `m` derives for entry i from its own start.
MOff(m, i) == OffFrom(MStart(m).o, MStart(m).sw, purged[m] + 1, i)
MSw(m, i) == MStart(m).sw \/ \E j \in (purged[m] + 1)..(i - 1) : log[j].kind = "marker"

\* The highest index a purge by `m` may reach: the last entry of its log
\* wholly below its floor, which is an offset (group.rs `below_floor` over
\* `index_at_offset`). An entry ends where the next one starts. Without
\* Switch that is floor - 1.
PurgeTop(m) ==
    IF ~Switch THEN floor[m] - 1
    ELSE Max({purged[m]} \cup {p \in (purged[m] + 1)..len[m] :
                IF PurgeFloorEntry THEN MOff(m, p) <= floor[m]
                ELSE MOff(m, p + 1) <= floor[m]})

----------------------------------------------------------------------------

Init ==
    /\ log = <<>>
    /\ commit = 0
    /\ leader \in Voters
    /\ live = Members
    /\ len = [m \in Members |-> 0]
    /\ purged = [m \in Members |-> 0]
    /\ pend = [m \in Members |-> 0]
    /\ applied = [m \in Members |-> 0]
    /\ floor = [m \in Members |-> 1]
    /\ hdr = [m \in Members |-> 0]
    /\ tbl = [m \in Members |-> Tbl0]
    /\ snap = [m \in Members |-> NoSnap]
    /\ cpFloor = 0
    /\ reused = FALSE
    /\ hiOff = 0
    /\ installed = {}
    /\ given = [m \in Members |-> 0]
    /\ hiFloor = [m \in Members |-> 1]
    /\ trimF = <<>>
    /\ post = {}
    /\ trims = 0 /\ changes = 0 /\ restarts = 0 /\ reforms = 0
    /\ stored = IF FloorFromStorage THEN [m \in Members |-> [f |-> 1, h |-> 0]] ELSE 0

AppendEntry(e) ==
    /\ Len(log) < MaxIndex
    /\ log' = Append(log, e)
    /\ len' = [len EXCEPT ![leader] = Len(log) + 1]

\* A tag for the history between the first and the second re-form. It exists
\* only when a second re-form is allowed, so a one-re-form model's states do
\* not change.
Mid(t) == IF reforms = 1 /\ MaxReforms > 1 THEN {t} ELSE {}

\* A client write.
Write ==
    /\ AppendEntry(Rec)
    /\ post' = IF reforms > 0 THEN post \cup {"write"} \cup Mid("writeMid") ELSE post
    /\ UNCHANGED <<commit, leader, live, purged, pend, applied, floor, hdr, tbl,
                   snap, cpFloor, reused, installed, given, hiFloor, trimF,
                   trims, changes, restarts, reforms, hiOff, stored>>

\* A group write that takes no offset past the offset-rule marker and folds
\* into the tables.
ProposeGroupWrite ==
    /\ Switch /\ AllowGroupWrite
    /\ Cardinality({i \in 1..Len(log) : log[i].kind = "grp"}) < 2
    /\ AppendEntry(Grp)
    /\ UNCHANGED <<commit, leader, live, purged, pend, applied, floor, hdr, tbl,
                   snap, cpFloor, reused, installed, given, hiFloor, trimF, post,
                   trims, changes, restarts, reforms, hiOff, stored>>

\* The leader's retention driver proposes a floor above the floor it has
\* applied and at most the trim's own offset (proposed.rs allows a floor
\* equal to the tail the trim lands at).
ProposeTrim(f) ==
    /\ trims < MaxTrims
    /\ f \in (floor[leader] + 1)..Off(Len(log) + 1)
    /\ AppendEntry(Trim(f, trims + 1))
    /\ trimF' = Append(trimF, f)
    /\ trims' = trims + 1
    /\ post' = post \cup Mid("trimMid")
    /\ UNCHANGED <<commit, leader, live, purged, pend, applied, floor, hdr, tbl,
                   snap, cpFloor, reused, installed, given, hiFloor,
                   changes, restarts, reforms, hiOff, stored>>

\* The leader sends a follower its next entry, which it still holds.
Replicate(n) ==
    /\ n \in live \ {leader}
    /\ len[n] < Len(log)
    /\ len[n] + 1 > purged[leader]
    /\ len' = [len EXCEPT ![n] = @ + 1]
    /\ given' = [given EXCEPT ![n] = Max({@, Min({len[n] + 1, commit})})]
    /\ UNCHANGED <<log, commit, leader, live, purged, pend, applied, floor, hdr,
                   tbl, snap, cpFloor, reused, installed, hiFloor, trimF, post,
                   trims, changes, restarts, reforms, hiOff, stored>>

\* The leader has purged the follower's next entry: it sends its snapshot.
\* The member compares against its own log end; with terms, the code must
\* compare against its matching index and drop a divergent tail.
Installable(s, n) ==
    /\ s.idx > len[n]
    /\ InstallRule => IF Switch THEN s.next <= s.floor ELSE s.idx <= s.floor - 1
    /\ InstallFloor = "refuse" => s.floor >= floor[n]

Install(n) ==
    LET s == snap[leader] IN
    /\ n \in live \ {leader}
    /\ len[n] + 1 <= purged[leader]
    /\ Installable(s, n)
    /\ len' = [len EXCEPT ![n] = s.idx]
    /\ purged' = [purged EXCEPT ![n] = s.idx]
    /\ pend' = [pend EXCEPT ![n] = 0]
    /\ applied' = [applied EXCEPT ![n] = s.idx]
    /\ floor' = [floor EXCEPT ![n] = IF s.floor > @ THEN s.floor ELSE @]
    /\ hdr' = [hdr EXCEPT ![n] = IF s.floor > floor[n] THEN s.hdr ELSE @]
    /\ RaiseHiFloor
    /\ given' = [given EXCEPT ![n] = Max({@, s.idx, s.floor})]
    /\ tbl' = [tbl EXCEPT ![n] = s.tbl]
    \* The floor the member vouched for must survive a restart.
    /\ snap' = [snap EXCEPT ![n] =
          IF InstallFloor = "max"
          THEN [s EXCEPT !.floor = floor'[n], !.hdr = hdr'[n],
                         !.mx = @ \/ s.floor < floor[n]]
          ELSE s]
    /\ stored' = IF FloorFromStorage
                 THEN [stored EXCEPT ![n] =
                       IF InstallFloor = "replace"
                       THEN [f |-> s.floor, h |-> s.hdr]
                       ELSE [f |-> floor'[n], h |-> hdr'[n]]]
                 ELSE stored
    /\ installed' = installed \cup {n}
    /\ post' = post \cup (IF s.floor < floor[n] THEN {"lowInst"} ELSE {})
                    \cup (IF s.mx THEN {"instMx"} ELSE {})
    /\ UNCHANGED <<log, commit, leader, live, cpFloor, reused, trimF,
                   trims, changes, restarts, reforms, hiOff>>

Quorum(i) ==
    LET V == Voters \cap live IN
    2 * Cardinality({v \in V : len[v] >= i}) > Cardinality(V)

Commit(i) ==
    /\ i \in (commit + 1)..Len(log)
    /\ Quorum(i)
    /\ commit' = i
    /\ given' = [m \in Members |-> Max({given[m], Min({len[m], i})})]
    /\ hiOff' = HiOffTo(i)
    /\ UNCHANGED <<log, leader, live, len, purged, pend, applied, floor, hdr,
                   tbl, snap, cpFloor, reused, installed, hiFloor, trimF, post,
                   trims, changes, restarts, reforms, stored>>

\* The leader proposes the switch's marker. A second one, as a later leader
\* that has not seen the first committed proposes it, changes nothing.
ProposeMarker ==
    /\ Switch
    /\ Cardinality({i \in 1..Len(log) : log[i].kind = "marker"}) < 2
    /\ AppendEntry(Marker)
    /\ UNCHANGED <<commit, leader, live, purged, pend, applied, floor, hdr, tbl,
                   snap, cpFloor, reused, installed, given, hiFloor, trimF, post,
                   trims, changes, restarts, reforms, hiOff, stored>>

\* A leader reports its commit to the control plane.
ReportFloor ==
    /\ MaxReforms > 0
    /\ cpFloor < commit
    /\ cpFloor' = commit
    /\ UNCHANGED <<log, commit, leader, live, len, purged, pend, applied, floor,
                   hdr, tbl, snap, reused, installed, given, hiFloor, trimF,
                   post, trims, changes, restarts, reforms, hiOff, stored>>

\* The tables fold against their own floor. With SnapFloorAtP off they fold
\* against the member's floor, which an install or restart sets to the
\* carried floor, above the snapshot's index.
Apply(m) ==
    LET i == applied[m] + 1
        e == log[i]
        raise == e.kind = "trim" /\ e.f > floor[m]
    IN
    /\ m \in live
    /\ i <= commit /\ i <= len[m] /\ i > purged[m]
    /\ applied' = [applied EXCEPT ![m] = i]
    /\ floor' = [floor EXCEPT ![m] = IF raise THEN e.f ELSE @]
    /\ hdr' = [hdr EXCEPT ![m] = IF raise THEN e.h ELSE @]
    /\ RaiseHiFloor
    /\ tbl' = [tbl EXCEPT ![m] =
          Step(@, e, IF SnapFloorAtP THEN @.f ELSE floor[m])]
    /\ post' = IF raise THEN post \cup Mid("raiseMid") ELSE post
    /\ UNCHANGED <<log, commit, leader, live, len, purged, pend, snap, cpFloor,
                   reused, installed, given, trimF, trims, changes,
                   restarts, reforms, hiOff, stored>>

\* Where a member may purge to.
PurgeOK(m, p) ==
    /\ m \in live /\ pend[m] = 0
    /\ p \in (purged[m] + 1)..applied[m]
    /\ PurgeBelowFloorRule => p <= PurgeTop(m)
    /\ (LeaderCaps /\ m = leader) => \A n \in live \ {leader} : p <= len[n]

\* The snapshot for a purge to p. Its tables are built from the previous
\* snapshot and the log the member still holds up to p.
SnapAt(m, p) ==
    [idx |-> IF SnapAtApplied THEN applied[m] ELSE p,
     tbl |-> IF SnapAtApplied \/ TablesAtApplied THEN tbl[m]
             ELSE FoldFrom(snap[m].tbl, snap[m].idx + 1, p),
     floor |-> floor[m],
     hdr |-> IF SnapCarriesHeaders THEN hdr[m] ELSE 0,
     mx |-> FALSE]

\* With Switch the snapshot also carries the next offset and the rule after
\* it (the FLSO header and its flag).
SnapAtSw(m, p) ==
    LET sn == SnapAt(m, p)
    IN IF Switch
       THEN [next |-> MOff(m, sn.idx + 1), sw |-> MSw(m, sn.idx + 1) /\ ~SnapDropsRule] @@ sn
       ELSE sn

\* A purge, step one: write and fsync the snapshot. With DropFirst this is
\* step two, after the log is gone.
WriteSnap(m, p) ==
    /\ IF DropFirst THEN m \in live /\ pend[m] # 0 /\ p = pend[m]
                    ELSE PurgeOK(m, p)
    /\ snap' = [snap EXCEPT ![m] = SnapAtSw(m, p)]
    /\ pend' = [pend EXCEPT ![m] = IF DropFirst THEN 0 ELSE p]
    /\ post' = IF ~DropFirst /\ reforms > 0 THEN post \cup {"purge"} ELSE post
    /\ UNCHANGED <<log, commit, leader, live, len, purged, applied, floor, hdr,
                   tbl, cpFloor, reused, installed, given, hiFloor, trimF,
                   trims, changes, restarts, reforms, hiOff, stored>>

\* Persist the floor in force to raft-floor before dropping a purged range
\* that may contain the trim entry that set it.
StorePurgeFloor(m) ==
    /\ FloorFromStorage /\ PurgeStoresFloor
    /\ m \in live /\ pend[m] # 0
    /\ stored[m].f < floor[m]
    /\ stored' = [stored EXCEPT ![m] = [f |-> floor[m], h |-> hdr[m]]]
    /\ UNCHANGED <<log, commit, leader, live, len, purged, pend, applied, floor,
                   hdr, tbl, snap, cpFloor, reused, installed, given, hiFloor,
                   trimF, post, trims, changes, restarts, reforms, hiOff>>

\* A purge, step two (or step three once StorePurgeFloor runs): drop the log up to p.
DropLog(m, p) ==
    /\ IF DropFirst THEN PurgeOK(m, p)
                    ELSE m \in live /\ pend[m] # 0 /\ p = pend[m]
    /\ (FloorFromStorage /\ PurgeStoresFloor /\ ~DropFirst) => stored[m].f >= floor[m]
    /\ purged' = [purged EXCEPT ![m] = p]
    /\ pend' = [pend EXCEPT ![m] = IF DropFirst THEN p ELSE 0]
    /\ floor' = IF FloorFromStorage
                THEN [floor EXCEPT ![m] = DiskFloorFAt(m, p + 1, Min({commit, len[m]}))]
                ELSE floor
    /\ hdr' = IF FloorFromStorage
              THEN [hdr EXCEPT ![m] = DiskFloorHAt(m, p + 1, Min({commit, len[m]}))]
              ELSE hdr
    /\ post' = IF DropFirst /\ reforms > 0 THEN post \cup {"purge"} ELSE post
    /\ UNCHANGED <<log, commit, leader, live, len, applied, tbl,
                   snap, cpFloor, reused, installed, given, hiFloor, trimF,
                   trims, changes, restarts, reforms, hiOff, stored>>

\* A member restarts: its state machine is its snapshot again, and it
\* applies its log from there. A durable snapshot above the log's start
\* tells it to finish the drop; a snapshot not yet written is lost.
Restart(m) ==
    /\ restarts < MaxRestarts
    /\ m \in live
    /\ applied' = [applied EXCEPT ![m] = snap[m].idx]
    /\ floor' = [floor EXCEPT ![m] =
          IF FloorFromStorage THEN DiskFloorFAt(m, purged[m] + 1, Min({commit, len[m]}))
          ELSE snap[m].floor]
    /\ hdr' = [hdr EXCEPT ![m] =
          IF FloorFromStorage THEN DiskFloorHAt(m, purged[m] + 1, Min({commit, len[m]}))
          ELSE snap[m].hdr]
    /\ tbl' = [tbl EXCEPT ![m] = snap[m].tbl]
    /\ pend' = [pend EXCEPT ![m] = IF DropFirst THEN 0 ELSE @]
    /\ restarts' = restarts + 1
    /\ UNCHANGED <<log, commit, leader, live, len, purged, snap, cpFloor, reused,
                   installed, given, hiFloor, trimF, post, trims, changes,
                   reforms, hiOff, stored>>

\* A voter holding the committed log is elected. Entries past its log are
\* dropped; they were never committed.
ChangeLeader(n) ==
    /\ changes < MaxChanges
    /\ n \in Voters \cap live /\ n # leader
    /\ len[n] >= commit
    \* With Switch the new leader appends its blank entry, as Raft does.
    /\ LET blank == Switch /\ len[n] < MaxIndex
       IN /\ log' = SubSeq(log, 1, len[n]) \o (IF blank THEN <<Blank>> ELSE <<>>)
          /\ len' = [m \in Members |->
                IF m = n THEN len[n] + (IF blank THEN 1 ELSE 0)
                ELSE IF len[m] > len[n] THEN len[n] ELSE len[m]]
    /\ leader' = n
    /\ changes' = changes + 1
    /\ UNCHANGED <<commit, live, purged, pend, applied, floor, hdr, tbl, snap,
                   cpFloor, reused, installed, given, hiFloor, trimF, post,
                   trims, restarts, reforms, hiOff, stored>>

\* What a re-form reads as the last offset a copy vouches for. A floor f
\* vouches for f itself: the trim that named it is at offset f or above,
\* and it was committed. With Switch the base is an index and f an offset;
\* no entry takes more than one offset, so the trim's index is f or above.
ReadLast(m) ==
    LET mf == IF FloorFromStorage
              THEN DiskFloorFAt(m, purged[m] + 1, Min({commit, len[m]}))
              ELSE floor[m]
    IN
    CASE ReformReads = "full" ->
           Max({len[m], purged[m], IF mf > 1 THEN mf ELSE 0})
      [] ReformReads = "purged" ->
           Max({len[m], purged[m]})
      [] ReformReads = "logged" ->
           Max({len[m], purged[m],
                IF mf > 1 /\ (m \in installed \/ len[m] >= mf)
                THEN mf ELSE 0})
      [] ReformReads = "entries" ->
           IF len[m] > purged[m] THEN len[m] ELSE 0

\* The operator re-forms the group from the copies in R, led by l, a read
\* voter with the longest log; Voters stay as they were, so a read learner
\* whose log is longer than every read voter's blocks the re-form. The
\* re-form writes l the gap up to the base. The trim that set a
\* read copy's floor may be in no copy's log, so the new epoch starts at
\* the highest floor read, with its headers.
Reform(R, l) ==
    LET rf(k) == IF FloorFromStorage
                 THEN DiskFloorFAt(k, purged[k] + 1, Min({commit, len[k]}))
                 ELSE floor[k]
        rh(k) == IF FloorFromStorage
                 THEN DiskFloorHAt(k, purged[k] + 1, Min({commit, len[k]}))
                 ELSE hdr[k]
        b == Max({cpFloor} \cup {ReadLast(m) : m \in R})
        F == Max({rf(k) : k \in R})
        H == Max({rh(k) : k \in {j \in R : rf(j) = F}})
        keep == Min({len[l], b})
        nf(m) == IF ReformCarriesFloor /\ m \in R THEN F ELSE floor[m]
        nh(m) == IF ReformCarriesFloor /\ m \in R THEN H ELSE hdr[m]
    IN
    /\ reforms < MaxReforms
    /\ R # {} /\ R \subseteq live
    /\ l \in R \cap Voters
    /\ \A k \in R : len[k] <= len[l]
    /\ log' = SubSeq(log, 1, keep) \o [i \in 1..(b - keep) |-> Gap]
    /\ reused' = (reused \/ \E m \in R : given[m] > b)
    /\ given' = [m \in Members |->
          IF m \in R /\ nf(m) > 1 THEN Max({Min({given[m], b}), nf(m)})
          ELSE Min({given[m], b})]
    /\ live' = R
    /\ leader' = l
    /\ commit' = b
    /\ len' = [m \in Members |-> IF m = l THEN b ELSE Min({len[m], b})]
    /\ purged' = [m \in Members |-> Min({purged[m], b})]
    /\ applied' = [m \in Members |-> Min({applied[m], b})]
    /\ floor' = [m \in Members |-> nf(m)]
    /\ hdr' = [m \in Members |-> nh(m)]
    /\ RaiseHiFloor
    \* The re-form writes each read copy's snapshot with the floor it starts
    \* at, so a restart keeps it.
    /\ snap' = IF ReformCarriesFloor /\ ReformStoresFloor
              THEN [m \in Members |-> IF m \in R
                      THEN [snap[m] EXCEPT !.floor = F,
                                           !.hdr = IF SnapCarriesHeaders THEN H ELSE 0]
                      ELSE snap[m]]
              ELSE snap
    /\ stored' = IF FloorFromStorage /\ ReformCarriesFloor /\ ReformStoresFloor
                 THEN [m \in Members |-> IF m \in R THEN [f |-> F, h |-> H] ELSE stored[m]]
                 ELSE stored
    /\ reforms' = reforms + 1
    \* Committed records past b sit on copies the operator chose not to read,
    \* so the history restarts from what the re-form kept (OffsetNeverReused
    \* is scoped the same way).
    /\ hiOff' = IF Switch
              THEN Max({0} \cup {GOff(j) : j \in {k \in 1..Min({Max({commit, keep}), b, Len(log)}) :
                                                     log[k].kind = "rec"}})
              ELSE hiOff
    /\ UNCHANGED <<pend, tbl, cpFloor, installed, trimF, post, trims, changes,
                   restarts>>

Next ==
    \/ Write
    \/ ProposeGroupWrite
    \/ ProposeMarker
    \/ \E f \in 1..MaxIndex : ProposeTrim(f)
    \/ \E n \in Members : Replicate(n) \/ Install(n)
    \/ \E i \in 1..MaxIndex : Commit(i)
    \/ ReportFloor
    \/ \E m \in Members : Apply(m) \/ Restart(m) \/ StorePurgeFloor(m)
    \/ \E m \in Members, p \in 1..MaxIndex : WriteSnap(m, p) \/ DropLog(m, p)
    \/ \E n \in Members : ChangeLeader(n)
    \/ \E R \in SUBSET Members, l \in Members : Reform(R, l)

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------

Entries == {Rec, Gap, Marker, Blank, Grp} \cup {Trim(f, h) : f \in 1..MaxIndex, h \in 1..MaxTrims}

TypeOK ==
    /\ Len(log) <= MaxIndex
    /\ \A i \in 1..Len(log) : log[i] \in Entries
    /\ commit \in 0..Len(log)
    /\ leader \in live
    /\ live \subseteq Members
    /\ \A m \in live : applied[m] <= len[m]
    /\ \A m \in live : len[m] <= Len(log) /\ applied[m] <= commit
    /\ len[leader] = Len(log)
    /\ Len(trimF) = trims

\* A leader serves reads once it has applied every committed entry.
Serving(m) == m = leader /\ applied[m] = commit

Readable(m) ==
    {i \in (purged[m] + 1)..applied[m] : log[i].kind = "rec" /\ Off(i) >= floor[m]}

NoReadBelowFloor ==
    \A m \in live : Serving(m) => \A i \in Readable(m) : Off(i) >= CommittedFloor

NoAckedLoss ==
    \A m \in live, i \in 1..commit :
        (log[i].kind = "rec" /\ Off(i) >= CommittedFloor /\ i <= len[m]) => i > purged[m]

\* Every purged entry ends at or below the floor.
PurgeBelowFloor == \A m \in live : purged[m] > 0 => Off(purged[m] + 1) <= floor[m]

AppliedCoversPurge == \A m \in live : purged[m] <= applied[m]

\* The offset switch. Each holds trivially without it.

\* Every live member derives, from where its own log starts, the offset
\* the whole log gives each entry it holds and the one after, across
\* purges, installs and restarts; and a snapshot names the offset after it.
MembersAgree ==
    Switch => \A m \in live :
        /\ \A i \in (purged[m] + 1)..(len[m] + 1) : MOff(m, i) = GOff(i)
        /\ snap[m].idx > 0 => snap[m].next = GOff(snap[m].idx + 1)

\* The rule for an entry is a function of the log below it, whether a
\* member reads it from its log or carries it in its snapshot.
RuleIsPrefixFunction ==
    Switch => \A m \in live :
        /\ \A i \in (purged[m] + 1)..(len[m] + 1) : MSw(m, i) = GSw(i)
        /\ snap[m].idx > 0 => snap[m].sw = GSw(snap[m].idx + 1)

\* Offsets never go down along the log, and a record's is below every
\* later entry's.
Monotone ==
    Switch => \A i, j \in 1..Len(log) : i < j =>
        /\ GOff(i) <= GOff(j)
        /\ log[i].kind = "rec" => GOff(i) < GOff(j)

\* No two records a member holds share an offset.
NoOffsetReuse ==
    Switch => \A m \in live : \A i, j \in (purged[m] + 1)..len[m] :
        (i < j /\ log[i].kind = "rec" /\ log[j].kind = "rec") => MOff(m, i) # MOff(m, j)

\* A record not yet committed is above every committed record's offset,
\* across re-forms: the gap keeps one offset per index it pads, and a lost
\* entry took at most one. A re-form counts only the records it kept.
FreshAboveCommitted ==
    Switch => \A j \in (commit + 1)..Len(log) : log[j].kind = "rec" => GOff(j) > hiOff

\* Witness: a record is written above a marker after a re-form.
NeverWritesSwitchedAfterReform ==
    Switch => ~(reforms > 0 /\ "write" \in post /\ GSw(Len(log) + 1))

\* Witness: a member installs a snapshot taken above a marker.
NeverInstallsSwitched == Switch => \A m \in installed : ~snap[m].sw

\* Witness: a member purges by the floor of a committed trim above the
\* marker, where offsets have fallen behind indexes.
NeverPurgesBySwitchedTrim ==
    Switch => ~\E m \in live :
        /\ purged[m] > 0
        /\ GOff(purged[m] + 1) < purged[m] + 1
        /\ \E i \in 1..commit : log[i].kind = "trim" /\ GSw(i) /\ log[i].f = floor[m]

TablesAgree == \A m \in live : tbl[m] = Fold(applied[m])

HeadersAgree ==
    \A m \in live :
        floor[m] > 1 => hdr[m] \in 1..trims /\ trimF[hdr[m]] = floor[m]

OffsetNeverReused == ~reused

\* Steers FelixRaftStreamPurgeInstallLowersFloor.cfg to the floor drop: trims
\* naming 3 then 4, and no floor reported to the control plane.
FloorDropPath == trimF \in {<<>>, <<3>>, <<3, 4>>} /\ cpFloor = 0

\* Steers the InstallKeepsFloorSmall.cfg family harder, so a CI job finishes
\* it: two records, then the trims at offsets 3 and 4 (a re-form may still pad
\* the log with gaps), and no restart or re-form before a member installs a
\* snapshot carrying a floor below its own.
LowerFloorLog == <<Rec, Rec, Trim(3, 1), Trim(4, 2)>>
LowerFloorPath ==
    /\ FloorDropPath
    /\ \A i \in 1..Len(log) :
          i <= Len(LowerFloorLog) => log[i] \in {LowerFloorLog[i], Gap}
    /\ restarts + reforms > 0 => "lowInst" \in post

CatchUpPossible ==
    \A n \in live \ {leader} :
        len[n] + 1 <= purged[leader] => Installable(snap[leader], n)

----------------------------------------------------------------------------
\* Witnesses. Each says something never happens, and TLC must find it does.

\* A member that installed a snapshot serves as leader.
NeverServesAfterInstall == \A m \in installed : ~Serving(m)

\* A member frees disk: it purges past a record.
NeverPurgesARecord == \A m \in live : Recs(1, purged[m]) = 0

\* A member purges past a trim entry.
NeverPurgesATrim ==
    \A m \in live : \A i \in 1..purged[m] : log[i].kind # "trim"

\* A write, and a purge, after a re-form.
NeverWritesAfterReform == "write" \notin post
NeverPurgesAfterReform == "purge" \notin post

\* Between two re-forms: a write and a trim, a floor raised above the one the
\* first re-form carried, and a trim entry purged.
NeverWriteAndTrimBetweenReforms ==
    ~(reforms = 2 /\ {"writeMid", "trimMid"} \subseteq post)
NeverRaiseBetweenReforms ==
    ~(reforms = 2 /\ "raiseMid" \in post)
NeverPurgesATrimAfterTwoReforms ==
    ~(reforms = 2 /\ \E m \in live : \E i \in 1..purged[m] : log[i].kind = "trim")

\* A learner installs a snapshot and a re-form follows.
NeverInstallsThenReforms == ~(reforms = 1 /\ installed # {})

\* A member installs a snapshot carrying a floor below its own, which is
\* where "max" and "replace" differ.
NeverInstallsLowerFloor == "lowInst" \notin post

\* A member installs a snapshot that such an install rewrote under "max".
NeverInstallsRewrittenSnap == "instMx" \notin post

\* A member purges a trim or group entry sitting at the floor after at least
\* one record, past the offset-rule marker.
NeverPurgesAtFloor ==
    Switch => ~\E m \in live :
        /\ purged[m] > 0
        /\ floor[m] > 1
        /\ \E i \in 1..purged[m] :
            /\ GSw(i)
            /\ log[i].kind \in {"trim", "grp"}
            /\ GOff(i) = floor[m]
            /\ \E r \in 1..(i - 1) : log[r].kind = "rec"

=============================================================================
