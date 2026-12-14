----------------------- MODULE FelixRaftPledgeHorizon -----------------------
(***************************************************************************)
(* Pledged votes and horizon voting sharing one per-disk promise journal,  *)
(* on a group that commits on a written majority. FelixRaftPledge.tla has the *)
(* pledge rules with leases and clean stops; FelixRaftHorizon.tla has slack   *)
(* horizons, strict members and the clean-stop check. This module keeps    *)
(* what only the combination adds:                                         *)
(*                                                                         *)
(*   - one journal: a pledge and a horizon written to it become durable    *)
(*     together, at one sync, and a power cut may lose both unsynced       *)
(*     records (jpend, hzp) or keep them;                                  *)
(*   - an unclean start reads both in one pass: it adopts a pledge above   *)
(*     the ballot as a vote it gave and enters horizon mode if its log is  *)
(*     below the horizon;                                                  *)
(*   - a horizon-mode member grants a pledged vote only to a candidate     *)
(*     whose last log id is at least max(L, H) (HorizonGatesPledge);       *)
(*   - a horizon-mode member never stands, its own self-pledge included    *)
(*     (NoLeadInHorizon).                                                  *)
(*                                                                         *)
(* Horizons are precise. Every member is relaxed. A ballot write is synced *)
(* at its step; committed-vote saves are kept.                             *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Servers,
    Nobody,
    MaxTerm,
    MaxWrites,
    MaxPowerCuts,
    MaxDesig,
    HorizonGatesPledge,
    NoLeadInHorizon

VARIABLES
    role,
    vote,       \* in memory: [term, node, committed]
    ballot,     \* per-shard ballot file, durable
    jdur,       \* newest synced pledge
    jpend,      \* newest written pledge
    hzd,        \* newest synced horizon
    hzp,        \* newest written horizon
    hmode,
    desig,
    heard,
    granted,
    log,
    synced,
    wrote,
    commitIdx,
    elected,    \* history: [term, who, free]
    committed,  \* history: [idx, term, by]
    grants,     \* history: [v, t, c, how, hm]
    stale,      \* history: P2 broken
    cutSet,
    cutTerm,
    used

vars == <<role, vote, ballot, jdur, jpend, hzd, hzp, hmode, desig, heard, granted, log, synced,
          wrote, commitIdx, elected, committed, grants, stale, cutSet, cutTerm, used>>

Symm == Permutations(Servers)

Min(a, b) == IF a <= b THEN a ELSE b
MaxOf(S) == CHOOSE x \in S : \A y \in S : y <= x
Quorum(Q) == 2 * Cardinality(Q) > Cardinality(Servers)

NoVote == [term |-> 0, node |-> Nobody, committed |-> FALSE]
NoPledge == [term |-> 0, cand |-> Nobody]
NoId == [term |-> 0, idx |-> 0]

VoteGE(a, b) ==
    \/ a.term > b.term
    \/ /\ a.term = b.term
       /\ \/ a = b
          \/ a.committed /\ ~b.committed
          \/ ~a.committed /\ ~b.committed /\ b.node \in {a.node, Nobody}

PledgeVote(p) == [term |-> p.term, node |-> p.cand, committed |-> FALSE]
Restore(b, p) == IF p.cand # Nobody /\ p.term > b.term THEN PledgeVote(p) ELSE b
DurableVote(s) == Restore(ballot[s], jdur[s])

IdLE(a, b) == a.term < b.term \/ (a.term = b.term /\ a.idx <= b.idx)
IdMax(a, b) == IF IdLE(a, b) THEN b ELSE a

LastIdx(s) == Len(log[s])
LastTerm(s) == IF log[s] = <<>> THEN 0 ELSE log[s][Len(log[s])]
LastId(s) == [term |-> LastTerm(s), idx |-> LastIdx(s)]
IdOf(l) == [term |-> IF l = <<>> THEN 0 ELSE l[Len(l)], idx |-> Len(l)]

\* The ballot path always votes against max(L, H) in horizon mode; the
\* pledged path does when HorizonGatesPledge.
Floor(s) == IF hmode[s] THEN IdMax(LastId(s), hzd[s]) ELSE LastId(s)
PledgeFloor(s) == IF HorizonGatesPledge THEN Floor(s) ELSE LastId(s)
MayStand(s) == ~(NoLeadInHorizon /\ hmode[s])

Common(i, j) ==
    MaxOf({q \in 0..Min(LastIdx(i), LastIdx(j)) : q = 0 \/ log[i][q] = log[j][q]})

Init ==
    /\ role = [s \in Servers |-> "follower"]
    /\ vote = [s \in Servers |-> NoVote]
    /\ ballot = [s \in Servers |-> NoVote]
    /\ jdur = [s \in Servers |-> NoPledge]
    /\ jpend = [s \in Servers |-> NoPledge]
    /\ hzd = [s \in Servers |-> NoId]
    /\ hzp = [s \in Servers |-> NoId]
    /\ hmode = [s \in Servers |-> FALSE]
    /\ desig = [s \in Servers |-> Nobody]
    /\ heard = [s \in Servers |-> Nobody]
    /\ granted = [s \in Servers |-> {}]
    /\ log = [s \in Servers |-> <<>>]
    /\ synced = [s \in Servers |-> 0]
    /\ wrote = [s \in Servers |-> [t \in Servers |-> NoId]]
    /\ commitIdx = [s \in Servers |-> 0]
    /\ elected = {}
    /\ committed = {}
    /\ grants = {}
    /\ stale = FALSE
    /\ cutSet = {}
    /\ cutTerm = 0
    /\ used = [writes |-> 0, cuts |-> 0, desigs |-> 0]

----------------------------------------------------------------------------
\* The promise journal.

\* A leader of the last term designates no one: no pledge can name the term
\* after it, so its designation would only use up MaxDesig.
Designate(l, s) ==
    /\ role[l] = "leader" /\ s # l /\ desig[l] # s
    /\ vote[l].term < MaxTerm
    /\ used.desigs < MaxDesig
    /\ desig' = [desig EXCEPT ![l] = s]
    /\ used' = [used EXCEPT !.desigs = @ + 1]
    /\ UNCHANGED <<role, vote, ballot, jdur, jpend, hzd, hzp, hmode, heard, granted, log, synced,
                   wrote, commitIdx, elected, committed, grants, stale, cutSet, cutTerm>>

\* A member in horizon mode writes no self-pledge.
WritePledge(v) ==
    /\ role[v] = "follower"
    /\ vote[v].committed
    /\ heard[v] # Nobody
    /\ heard[v] = v => ~hmode[v]
    /\ vote[v].term < MaxTerm
    /\ LET p == [term |-> vote[v].term + 1, cand |-> heard[v]]
       IN /\ jpend[v] # p
          /\ jpend' = [jpend EXCEPT ![v] = p]
    /\ UNCHANGED <<role, vote, ballot, jdur, hzd, hzp, hmode, desig, heard, granted, log, synced,
                   wrote, commitIdx, elected, committed, grants, stale, cutSet, cutTerm, used>>

WriteHorizon(s) ==
    /\ IdLE(hzp[s], LastId(s)) /\ hzp[s] # LastId(s)
    /\ hzp' = [hzp EXCEPT ![s] = LastId(s)]
    /\ UNCHANGED <<role, vote, ballot, jdur, jpend, hzd, hmode, desig, heard, granted, log, synced,
                   wrote, commitIdx, elected, committed, grants, stale, cutSet, cutTerm, used>>

\* One batched fsync covers both records.
SyncJournal(s) ==
    /\ <<jdur[s], hzd[s]>> # <<jpend[s], hzp[s]>>
    /\ jdur' = [jdur EXCEPT ![s] = jpend[s]]
    /\ hzd' = [hzd EXCEPT ![s] = hzp[s]]
    /\ UNCHANGED <<role, vote, ballot, jpend, hzp, hmode, desig, heard, granted, log, synced,
                   wrote, commitIdx, elected, committed, grants, stale, cutSet, cutTerm, used>>

PledgeFor(v, t, c) == jdur[v] = [term |-> t, cand |-> c] /\ jpend[v] = jdur[v]

----------------------------------------------------------------------------
\* Elections.

Stand(c) ==
    /\ role[c] # "leader"
    /\ MayStand(c)
    /\ vote[c].term < MaxTerm
    /\ LET t == vote[c].term + 1
           v == [term |-> t, node |-> c, committed |-> FALSE]
           free == PledgeFor(c, t, c)
       IN /\ vote' = [vote EXCEPT ![c] = v]
          /\ ballot' = IF free THEN ballot ELSE [ballot EXCEPT ![c] = v]
          /\ grants' = grants \cup {[v |-> c, t |-> t, c |-> c, hm |-> FALSE,
                                     how |-> IF free THEN "pledge" ELSE "ballot"]}
    /\ role' = [role EXCEPT ![c] = "candidate"]
    /\ granted' = [granted EXCEPT ![c] = {c}]
    /\ UNCHANGED <<jdur, jpend, hzd, hzp, hmode, desig, heard, log, synced, wrote, commitIdx,
                   elected, committed, stale, cutSet, cutTerm, used>>

GrantPledged(v, c) ==
    /\ v # c /\ role[c] = "candidate" /\ v \notin granted[c]
    /\ LET t == vote[c].term
       IN /\ vote[v].term < t \/ (vote[v].term = t /\ vote[v].node = c)
          /\ PledgeFor(v, t, c)
          /\ IdLE(PledgeFloor(v), LastId(c))
          /\ vote' = [vote EXCEPT ![v] = vote[c]]
          /\ grants' = grants \cup {[v |-> v, t |-> t, c |-> c, hm |-> hmode[v], how |-> "pledge"]}
    /\ role' = [role EXCEPT ![v] = "follower"]
    /\ granted' = [granted EXCEPT ![c] = @ \cup {v}, ![v] = {}]
    /\ UNCHANGED <<ballot, jdur, jpend, hzd, hzp, hmode, desig, heard, log, synced, wrote,
                   commitIdx, elected, committed, stale, cutSet, cutTerm, used>>

GrantBallot(v, c) ==
    /\ v # c /\ role[c] = "candidate" /\ v \notin granted[c]
    /\ VoteGE(vote[c], vote[v])
    /\ IdLE(Floor(v), LastId(c))
    /\ LET t == vote[c].term
       IN /\ vote' = [vote EXCEPT ![v] = vote[c]]
          /\ ballot' = [ballot EXCEPT ![v] = vote[c]]
          /\ grants' = grants \cup {[v |-> v, t |-> t, c |-> c, hm |-> hmode[v], how |-> "ballot"]}
    /\ role' = [role EXCEPT ![v] = IF vote[v].term < vote[c].term THEN "follower" ELSE @]
    /\ granted' = [granted EXCEPT ![c] = @ \cup {v},
                                  ![v] = IF vote[v].term < vote[c].term THEN {} ELSE @]
    /\ UNCHANGED <<jdur, jpend, hzd, hzp, hmode, desig, heard, log, synced, wrote, commitIdx,
                   elected, committed, stale, cutSet, cutTerm, used>>

FreeWin(c) ==
    \A g \in grants : (g.c = c /\ g.t = vote[c].term /\ g.v \in granted[c]) => g.how = "pledge"
HorizonHelped(c) ==
    \E g \in grants : g.c = c /\ g.t = vote[c].term /\ g.v \in granted[c] /\ g.hm

BecomeLeader(c) ==
    /\ role[c] = "candidate" /\ Quorum(granted[c])
    /\ LET v == [vote[c] EXCEPT !.committed = TRUE]
       IN /\ vote' = [vote EXCEPT ![c] = v]
          /\ ballot' = [ballot EXCEPT ![c] = v]
    /\ role' = [role EXCEPT ![c] = "leader"]
    /\ granted' = [granted EXCEPT ![c] = {}]
    /\ log' = [log EXCEPT ![c] = Append(@, vote[c].term)]
    /\ wrote' = [wrote EXCEPT ![c] = [t \in Servers |-> NoId]]
    /\ desig' = [desig EXCEPT ![c] = Nobody]
    /\ elected' = elected \cup {[term |-> vote[c].term, who |-> c,
                                 free |-> FreeWin(c) /\ HorizonHelped(c)]}
    /\ UNCHANGED <<jdur, jpend, hzd, hzp, hmode, heard, synced, commitIdx, committed, grants,
                   stale, cutSet, cutTerm, used>>

AppendRecord(i) ==
    /\ role[i] = "leader" /\ used.writes < MaxWrites
    /\ log' = [log EXCEPT ![i] = Append(@, vote[i].term)]
    /\ used' = [used EXCEPT !.writes = @ + 1]
    /\ UNCHANGED <<role, vote, ballot, jdur, jpend, hzd, hzp, hmode, desig, heard, granted,
                   synced, wrote, commitIdx, elected, committed, grants, stale, cutSet, cutTerm>>

Replicate(i, j) ==
    /\ i # j /\ role[i] = "leader"
    /\ VoteGE(vote[i], vote[j])
    /\ LET p == Common(i, j)
           new == Append(SubSeq(log[j], 1, p), log[i][p + 1])
       IN /\ p < LastIdx(i)
          /\ log' = [log EXCEPT ![j] = new]
          /\ synced' = [synced EXCEPT ![j] = Min(@, p)]
          /\ hmode' = [hmode EXCEPT ![j] = @ /\ ~IdLE(hzd[j], IdOf(new))]
    /\ vote' = [vote EXCEPT ![j] = vote[i]]
    /\ ballot' = IF vote[j] = vote[i] THEN ballot ELSE [ballot EXCEPT ![j] = vote[i]]
    /\ heard' = [heard EXCEPT ![j] = desig[i]]
    /\ role' = [role EXCEPT ![j] = "follower"]
    /\ granted' = [granted EXCEPT ![j] = {}]
    /\ stale' = (stale \/ \E g \in grants : g.v = j /\ g.t > vote[i].term)
    /\ UNCHANGED <<jdur, jpend, hzd, hzp, desig, wrote, commitIdx, elected, committed, grants,
                   cutSet, cutTerm, used>>

Flush(s) ==
    /\ synced[s] < LastIdx(s)
    /\ synced' = [synced EXCEPT ![s] = LastIdx(s)]
    /\ UNCHANGED <<role, vote, ballot, jdur, jpend, hzd, hzp, hmode, desig, heard, granted, log,
                   wrote, commitIdx, elected, committed, grants, stale, cutSet, cutTerm, used>>

MayVouch(s, n) == IdLE([term |-> log[s][n], idx |-> n], hzd[s])

Report(i, j) ==
    /\ i # j /\ role[i] = "leader"
    /\ \E q \in 1..LastIdx(j) :
        LET id == [term |-> log[j][q], idx |-> q]
        IN /\ MayVouch(j, q)
           /\ id # wrote[i][j]
           /\ wrote' = [wrote EXCEPT ![i][j] = id]
    /\ UNCHANGED <<role, vote, ballot, jdur, jpend, hzd, hzp, hmode, desig, heard, granted, log,
                   synced, commitIdx, elected, committed, grants, stale, cutSet, cutTerm, used>>

Wrote(i, n) ==
    (IF MayVouch(i, n) THEN {i} ELSE {})
        \cup {j \in Servers \ {i} : wrote[i][j].idx >= n /\ wrote[i][j].term = vote[i].term}

AdvanceCommit(i) ==
    /\ role[i] = "leader"
    /\ LET can == {n \in (commitIdx[i] + 1)..LastIdx(i) :
                    log[i][n] = vote[i].term /\ Quorum(Wrote(i, n))}
       IN /\ can # {}
          /\ LET n == MaxOf(can)
             IN /\ commitIdx' = [commitIdx EXCEPT ![i] = n]
                /\ committed' = committed \cup
                     {[idx |-> k, term |-> log[i][k], by |-> vote[i].term] : k \in 1..n}
    /\ UNCHANGED <<role, vote, ballot, jdur, jpend, hzd, hzp, hmode, desig, heard, granted, log,
                   synced, wrote, elected, grants, stale, cutSet, cutTerm, used>>

\* A power cut: some unsynced log tail and possibly the unsynced journal
\* records go. The start reads the journal once: pledge, then horizon.
PowerCut(s) ==
    /\ used.cuts < MaxPowerCuts
    /\ \E n \in synced[s]..LastIdx(s), keep \in BOOLEAN :
        LET kept == SubSeq(log[s], 1, n)
            p == IF keep THEN jpend[s] ELSE jdur[s]
            h == IF keep THEN hzp[s] ELSE hzd[s]
        IN /\ log' = [log EXCEPT ![s] = kept]
           /\ commitIdx' = [commitIdx EXCEPT ![s] = Min(@, n)]
           /\ jdur' = [jdur EXCEPT ![s] = p]
           /\ jpend' = [jpend EXCEPT ![s] = p]
           /\ hzd' = [hzd EXCEPT ![s] = h]
           /\ hzp' = [hzp EXCEPT ![s] = h]
           /\ vote' = [vote EXCEPT ![s] = Restore(ballot[s], p)]
           /\ hmode' = [hmode EXCEPT ![s] = ~IdLE(h, IdOf(kept))]
    /\ role' = [role EXCEPT ![s] = "follower"]
    /\ granted' = [granted EXCEPT ![s] = {}]
    /\ wrote' = [wrote EXCEPT ![s] = [t \in Servers |-> NoId]]
    /\ desig' = [desig EXCEPT ![s] = Nobody]
    /\ heard' = [heard EXCEPT ![s] = Nobody]
    /\ cutSet' = cutSet \cup {s}
    /\ cutTerm' = MaxOf({0} \cup {e.term : e \in elected})
    /\ used' = [used EXCEPT !.cuts = @ + 1]
    /\ UNCHANGED <<ballot, synced, elected, committed, grants, stale>>

Next ==
    \/ \E s \in Servers :
        \/ WritePledge(s) \/ WriteHorizon(s) \/ SyncJournal(s)
        \/ Stand(s) \/ BecomeLeader(s) \/ AppendRecord(s)
        \/ Flush(s) \/ AdvanceCommit(s) \/ PowerCut(s)
    \/ \E s, t \in Servers :
        \/ Designate(s, t) \/ GrantPledged(s, t) \/ GrantBallot(s, t)
        \/ Replicate(s, t) \/ Report(s, t)

Spec == Init /\ [][Next]_vars

\* Init with the first election done: l leads term 1 on every other
\* member's ballot grant. Until a leader exists there is no log, horizon or
\* pledge, so that election has nothing of this module's to race with.
BootInit ==
    \E l \in Servers :
        LET won == [term |-> 1, node |-> l, committed |-> FALSE]
            v == [s \in Servers |-> IF s = l THEN [won EXCEPT !.committed = TRUE] ELSE won]
        IN /\ role = [s \in Servers |-> IF s = l THEN "leader" ELSE "follower"]
           /\ vote = v
           /\ ballot = v
           /\ jdur = [s \in Servers |-> NoPledge]
           /\ jpend = [s \in Servers |-> NoPledge]
           /\ hzd = [s \in Servers |-> NoId]
           /\ hzp = [s \in Servers |-> NoId]
           /\ hmode = [s \in Servers |-> FALSE]
           /\ desig = [s \in Servers |-> Nobody]
           /\ heard = [s \in Servers |-> Nobody]
           /\ granted = [s \in Servers |-> {}]
           /\ log = [s \in Servers |-> IF s = l THEN <<1>> ELSE <<>>]
           /\ synced = [s \in Servers |-> 0]
           /\ wrote = [s \in Servers |-> [t \in Servers |-> NoId]]
           /\ commitIdx = [s \in Servers |-> 0]
           /\ elected = {[term |-> 1, who |-> l, free |-> FALSE]}
           /\ committed = {}
           /\ grants = {[v |-> s, t |-> 1, c |-> l, how |-> "ballot", hm |-> FALSE] : s \in Servers}
           /\ stale = FALSE
           /\ cutSet = {}
           /\ cutTerm = 0
           /\ used = [writes |-> 0, cuts |-> 0, desigs |-> 0]

BootSpec == BootInit /\ [][Next]_vars

----------------------------------------------------------------------------

TypeOK ==
    /\ \A s \in Servers :
        /\ role[s] \in {"follower", "candidate", "leader"}
        /\ vote[s].term \in 0..MaxTerm
        /\ synced[s] <= LastIdx(s)
        /\ hmode[s] \in BOOLEAN

OneLeaderPerTerm == \A x, y \in elected : x.term = y.term => x.who = y.who
OneVotePerTerm == \A g, h \in grants : g.v = h.v /\ g.t = h.t => g.c = h.c
\* As in FelixRaftPledge.
GrantDurable ==
    \A g \in grants :
        VoteGE(DurableVote(g.v), [term |-> g.t, node |-> g.c, committed |-> FALSE])
NoStaleAppend == ~stale

LeaderCompleteness ==
    \A l \in Servers : role[l] = "leader" =>
        \A c \in committed : c.by < vote[l].term =>
            c.idx <= LastIdx(l) /\ log[l][c.idx] = c.term

StateMachineSafety == \A c, d \in committed : c.idx = d.idx => c.term = d.term

\* Either grant path: a pledged grant is checked against PledgeFloor.
Electable(s) ==
    /\ MayStand(s)
    /\ Quorum({t \in Servers :
                \/ t = s
                \/ IdLE(Floor(t), LastId(s))
                \/ jdur[t].cand = s /\ IdLE(PledgeFloor(t), LastId(s))})

CommittedHeld ==
    \A s \in Servers : Electable(s) =>
        \A c \in committed : c.idx <= LastIdx(s) /\ log[s][c.idx] = c.term

VouchCovered ==
    \A i, j \in Servers : (i # j /\ wrote[i][j] # NoId) => IdLE(wrote[i][j], hzd[j])

HorizonNeverLeads == \A s \in Servers : role[s] = "leader" => ~hmode[s]

\* The view the pass configurations and their twins check under. It leaves
\* out what no step reads and none of their invariants does: the power-cut
\* history, whether an election was free, how a grant was given and whether
\* in horizon mode (only `free` reads those), `granted` outside a candidacy,
\* and the designation and reports a member that no longer leads still
\* holds. BecomeLeader clears those before they are read again; each report
\* was covered when taken, and a synced horizon only grows, so VouchCovered
\* still holds for it. `heard` counts only where WritePledge may read it:
\* every step that makes a member a follower holding a committed vote below
\* the last term also sets `heard`.
PassView ==
    <<role, vote, ballot, jdur, jpend, hzd, hzp, hmode, log, synced, commitIdx,
      committed, stale, used,
      [s \in Servers |->
         IF role[s] = "follower" /\ vote[s].committed /\ vote[s].term < MaxTerm
         THEN heard[s] ELSE Nobody],
      {[term |-> e.term, who |-> e.who] : e \in elected},
      {[v |-> g.v, t |-> g.t, c |-> g.c] : g \in grants},
      [s \in Servers |-> IF role[s] = "leader" THEN desig[s] ELSE Nobody],
      [s \in Servers |-> IF role[s] = "leader" THEN wrote[s] ELSE [t \in Servers |-> NoId]],
      [s \in Servers |-> IF role[s] = "candidate" THEN granted[s] ELSE {}]>>

----------------------------------------------------------------------------
\* Witness: must be violated. After two members lost power, a leader of a
\* later term wins on pledged grants alone, one of them from a member in
\* horizon mode, and something was committed before.
NeverPledgedRecovery ==
    ~\E e \in elected :
        /\ Cardinality(cutSet) >= 2
        /\ e.term > cutTerm
        /\ e.free
        /\ committed # {}

\* No log fsync. Safe for the pass configurations too: every member here is
\* relaxed, so `synced` only bounds what a power cut keeps, and with no
\* flush a cut may take any tail, which covers every cut a flush allows.
NoFlush == \A s \in Servers : synced[s] = 0

\* With NoFlush, these keep FelixRaftPledgeHorizonReach.cfg to the shape of
\* its trace, so the search reaches it within the job limit: the power cuts
\* come after a commit, and no member reaches the last term before both
\* cuts. A trace found under them is still a behaviour of Spec.
CutsAfterCommit == used.cuts > 0 => committed # {}
LastTermAfterCuts == \A s \in Servers : vote[s].term = MaxTerm => used.cuts = MaxPowerCuts

=============================================================================
