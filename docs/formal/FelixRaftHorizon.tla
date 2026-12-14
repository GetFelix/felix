-------------------------- MODULE FelixRaftHorizon --------------------------
(***************************************************************************)
(* Horizon voting for one Raft group that commits on a written majority,   *)
(* extending FelixRaftWritten with WrittenCommits on and no rotation: a    *)
(* power cut takes some of a member's unsynced tail and the member keeps   *)
(* its id, its vote and what is left of its log.                           *)
(*                                                                         *)
(* What a member keeps:                                                    *)
(*                                                                         *)
(*   log    -- what is written (entry terms).                              *)
(*   synced -- how far the log is on disk. A power cut keeps a prefix no   *)
(*             shorter than this.                                          *)
(*   term, votedFor -- durable, as in FelixRaftWritten.                    *)
(*   hz     -- the horizon [term, idx] in the per-disk journal, synced.    *)
(*             Precise (K = 0): the member's last log id. Slack (K > 0):   *)
(*             [current term, last index + K], reserved ahead.             *)
(*   hmode  -- horizon mode: set at a start whose log is below hz.         *)
(*                                                                         *)
(* A relaxed member reports (vouches for) an entry only once hz covers it  *)
(* (H1), and a relaxed leader counts its own unsynced write the same way.  *)
(* A member in Strict fsyncs before it reports and keeps no horizon. The   *)
(* leader keeps each report until replaced, so after a follower's power    *)
(* cut it can still count what the follower lost (H4, the stale view).     *)
(*                                                                         *)
(* In horizon mode a member grants only a candidate whose last log id is   *)
(* at least max(L, hz) (H2), never stands (H3; TimeoutNow and leader       *)
(* restore are the same step here), and reports only what it holds. It     *)
(* leaves horizon mode once its last log id reaches hz.                    *)
(*                                                                         *)
(* Each knob is a rule; FALSE drops it (HorizonIndexOnly and               *)
(* LeaveOnLaterTerm add a mutant rule instead):                            *)
(*                                                                         *)
(*   HorizonOn           -- horizons and horizon mode exist at all.        *)
(*   HorizonBeforeReport -- H1: a report waits for a horizon covering it.  *)
(*   VoteAgainstHorizon  -- H2: the vote compares with max(L, hz).         *)
(*   NoLeadInHorizon     -- H3: a member in horizon mode never stands.     *)
(*   CheckEveryStart     -- a start after a clean stop also compares the   *)
(*                          log with hz (data written before the clean     *)
(*                          stop may be lost to a power cut while down).   *)
(*   HorizonIndexOnly    -- mutant: a horizon covers by index alone, as    *)
(*                          raft-reserved does: no fresh horizon at a new  *)
(*                          term.                                          *)
(*   LeaveOnLaterTerm    -- mutant (a looser exit rule):   *)
(*                          taking any append from a leader of a term      *)
(*                          above hz's ends horizon mode.                  *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Servers,
    Nobody,
    Strict,
    MaxTerm,
    MaxWrites,
    MaxPowerCuts,
    MaxCleanCuts,
    K,
    HorizonOn,
    HorizonBeforeReport,
    VoteAgainstHorizon,
    NoLeadInHorizon,
    CheckEveryStart,
    HorizonIndexOnly,
    LeaveOnLaterTerm

VARIABLES
    role,
    term,
    votedFor,
    granted,
    elected,    \* history: every <<term, member>> that won
    log,
    synced,
    commitIdx,
    wrote,      \* a leader's latest written report from each member: [term, idx]
    committed,  \* history: [idx, term, by]
    hz,
    hmode,
    cutSet,     \* history: members a power cut hit
    cutTerm,    \* history: the highest elected term when the last cut came
    hgrant,     \* history: [t, c] for each grant a member in horizon mode gave
    entered,    \* history: a member entered horizon mode
    left,       \* history: a member left horizon mode
    staleCount, \* history: a commit counted a report its sender no longer backs
    used

vars == <<role, term, votedFor, granted, elected, log, synced, commitIdx, wrote, committed,
          hz, hmode, cutSet, cutTerm, hgrant, entered, left, staleCount, used>>

Symm == Permutations(Servers \ Strict)

Min(a, b) == IF a <= b THEN a ELSE b
MaxOf(S) == CHOOSE x \in S : \A y \in S : y <= x
Quorum(Q) == 2 * Cardinality(Q) > Cardinality(Servers)

NoId == [term |-> 0, idx |-> 0]
IdLE(a, b) == a.term < b.term \/ (a.term = b.term /\ a.idx <= b.idx)
IdMax(a, b) == IF IdLE(a, b) THEN b ELSE a

LastIdx(s) == Len(log[s])
LastTerm(s) == IF log[s] = <<>> THEN 0 ELSE log[s][Len(log[s])]
LastId(s) == [term |-> LastTerm(s), idx |-> LastIdx(s)]
IdOf(l) == [term |-> IF l = <<>> THEN 0 ELSE l[Len(l)], idx |-> Len(l)]

Covered(id, h) == IF HorizonIndexOnly THEN id.idx <= h.idx ELSE IdLE(id, h)

Relaxed == Servers \ Strict
Guarded == HorizonOn /\ HorizonBeforeReport

\* What a member compares a candidate's last log id with.
Floor(s) == IF hmode[s] /\ VoteAgainstHorizon THEN IdMax(LastId(s), hz[s]) ELSE LastId(s)
WouldGrant(s, c) == IdLE(Floor(s), LastId(c))
MayStand(s) == ~(NoLeadInHorizon /\ hmode[s])

Common(i, j) ==
    MaxOf({q \in 0..Min(LastIdx(i), LastIdx(j)) : q = 0 \/ log[i][q] = log[j][q]})

Init ==
    /\ role = [s \in Servers |-> "follower"]
    /\ term = [s \in Servers |-> 0]
    /\ votedFor = [s \in Servers |-> Nobody]
    /\ granted = [s \in Servers |-> {}]
    /\ elected = {}
    /\ log = [s \in Servers |-> <<>>]
    /\ synced = [s \in Servers |-> 0]
    /\ commitIdx = [s \in Servers |-> 0]
    /\ wrote = [s \in Servers |-> [t \in Servers |-> NoId]]
    /\ committed = {}
    /\ hz = [s \in Servers |-> NoId]
    /\ hmode = [s \in Servers |-> FALSE]
    /\ cutSet = {}
    /\ cutTerm = 0
    /\ hgrant = {}
    /\ entered = FALSE
    /\ left = FALSE
    /\ staleCount = FALSE
    /\ used = [writes |-> 0, cuts |-> 0, cleancuts |-> 0]

ghosts == <<cutSet, cutTerm, hgrant, entered, left, staleCount>>

----------------------------------------------------------------------------

Campaign(c) ==
    /\ role[c] # "leader"
    /\ MayStand(c)
    /\ term[c] < MaxTerm
    /\ term' = [term EXCEPT ![c] = @ + 1]
    /\ votedFor' = [votedFor EXCEPT ![c] = c]
    /\ role' = [role EXCEPT ![c] = "candidate"]
    /\ granted' = [granted EXCEPT ![c] = {c}]
    /\ UNCHANGED <<elected, log, synced, commitIdx, wrote, committed, hz, hmode, ghosts, used>>

GrantVote(s, c) ==
    /\ s # c
    /\ role[c] = "candidate"
    /\ term[s] < term[c]
    /\ WouldGrant(s, c)
    /\ term' = [term EXCEPT ![s] = term[c]]
    /\ votedFor' = [votedFor EXCEPT ![s] = c]
    /\ role' = [role EXCEPT ![s] = "follower"]
    /\ granted' = [granted EXCEPT ![c] = @ \cup {s}, ![s] = {}]
    /\ hgrant' = IF hmode[s] THEN hgrant \cup {[t |-> term[c], c |-> c]} ELSE hgrant
    /\ UNCHANGED <<elected, log, synced, commitIdx, wrote, committed, hz, hmode, cutSet, cutTerm,
                   entered, left, staleCount, used>>

BecomeLeader(c) ==
    /\ role[c] = "candidate"
    /\ Quorum(granted[c])
    /\ role' = [role EXCEPT ![c] = "leader"]
    /\ elected' = elected \cup {<<term[c], c>>}
    /\ log' = [log EXCEPT ![c] = Append(@, term[c])]
    /\ wrote' = [wrote EXCEPT ![c] = [t \in Servers |-> NoId]]
    /\ UNCHANGED <<term, votedFor, granted, synced, commitIdx, committed, hz, hmode, ghosts, used>>

AppendRecord(i) ==
    /\ role[i] = "leader"
    /\ used.writes < MaxWrites
    /\ log' = [log EXCEPT ![i] = Append(@, term[i])]
    /\ used' = [used EXCEPT !.writes = @ + 1]
    /\ UNCHANGED <<role, term, votedFor, granted, elected, synced, commitIdx, wrote, committed,
                   hz, hmode, ghosts>>

\* One entry after the common prefix; a conflicting tail is cut first.
Replicate(i, j) ==
    /\ i # j
    /\ role[i] = "leader"
    /\ term[j] <= term[i]
    /\ LET p == Common(i, j)
           new == Append(SubSeq(log[j], 1, p), log[i][p + 1])
           leave == hmode[j] /\ (IdLE(hz[j], IdOf(new)) \/ (LeaveOnLaterTerm /\ term[i] > hz[j].term))
       IN /\ p < LastIdx(i)
          /\ log' = [log EXCEPT ![j] = new]
          /\ synced' = [synced EXCEPT ![j] = Min(@, p)]
          /\ hmode' = [hmode EXCEPT ![j] = @ /\ ~leave]
          /\ left' = (left \/ leave)
    /\ term' = [term EXCEPT ![j] = term[i]]
    /\ votedFor' = [votedFor EXCEPT ![j] = IF term[j] < term[i] THEN i ELSE @]
    /\ role' = [role EXCEPT ![j] = "follower"]
    /\ granted' = [granted EXCEPT ![j] = {}]
    /\ UNCHANGED <<elected, commitIdx, wrote, committed, hz, cutSet, cutTerm, hgrant, entered,
                   staleCount, used>>

Flush(s) ==
    /\ synced[s] < LastIdx(s)
    /\ synced' = [synced EXCEPT ![s] = LastIdx(s)]
    /\ UNCHANGED <<role, term, votedFor, granted, elected, log, commitIdx, wrote, committed,
                   hz, hmode, ghosts, used>>

\* One journal sync that moves the member's horizon up.
WriteHorizon(s) ==
    /\ HorizonOn
    /\ s \in Relaxed
    /\ LET h == IF K = 0 THEN LastId(s) ELSE [term |-> term[s], idx |-> LastIdx(s) + K]
       IN /\ IdLE(hz[s], h) /\ h # hz[s]
          /\ hz' = [hz EXCEPT ![s] = h]
    /\ UNCHANGED <<role, term, votedFor, granted, elected, log, synced, commitIdx, wrote,
                   committed, hmode, ghosts, used>>

\* May member s vouch for its entry at index n, unsynced or not?
MayVouch(s, n) ==
    IF s \in Strict THEN synced[s] >= n
    ELSE Guarded => Covered([term |-> log[s][n], idx |-> n], hz[s])

\* The written report: the id of an entry the sender holds.
Report(i, j) ==
    /\ i # j
    /\ role[i] = "leader"
    /\ \E q \in 1..LastIdx(j) :
        LET id == [term |-> log[j][q], idx |-> q]
        IN /\ MayVouch(j, q)
           /\ id # wrote[i][j]
           /\ wrote' = [wrote EXCEPT ![i][j] = id]
    /\ UNCHANGED <<role, term, votedFor, granted, elected, log, synced, commitIdx, committed,
                   hz, hmode, ghosts, used>>

Reported(i, j, n) == wrote[i][j].idx >= n /\ wrote[i][j].term = term[i]
Wrote(i, n) ==
    (IF MayVouch(i, n) THEN {i} ELSE {}) \cup {j \in Servers \ {i} : Reported(i, j, n)}

\* The commit index moves on a written majority, the leader's own unsynced
\* write included.
AdvanceCommit(i) ==
    /\ role[i] = "leader"
    /\ LET can == {n \in (commitIdx[i] + 1)..LastIdx(i) :
                    log[i][n] = term[i] /\ Quorum(Wrote(i, n))}
       IN /\ can # {}
          /\ LET n == MaxOf(can)
             IN /\ commitIdx' = [commitIdx EXCEPT ![i] = n]
                /\ committed' = committed \cup
                     {[idx |-> k, term |-> log[i][k], by |-> term[i]] : k \in 1..n}
                /\ staleCount' = (staleCount \/
                     \E j \in Wrote(i, n) \ {i} : LastIdx(j) < n \/ log[j][n] # log[i][n])
    /\ UNCHANGED <<role, term, votedFor, granted, elected, log, synced, wrote, hz, hmode,
                   cutSet, cutTerm, hgrant, entered, left, used>>

\* The machine loses power: some unsynced tail goes, the member restarts
\* with its id and vote. `check` says whether the start compares the log
\* with the horizon.
LoseTail(s, check) ==
    /\ \E n \in synced[s]..LastIdx(s) :
        LET kept == SubSeq(log[s], 1, n)
            short == HorizonOn /\ check /\ ~IdLE(hz[s], IdOf(kept))
        IN /\ log' = [log EXCEPT ![s] = kept]
           /\ commitIdx' = [commitIdx EXCEPT ![s] = Min(@, n)]
           /\ hmode' = [hmode EXCEPT ![s] = short]
           /\ entered' = (entered \/ short)
    /\ role' = [role EXCEPT ![s] = "follower"]
    /\ granted' = [granted EXCEPT ![s] = {}]
    /\ wrote' = [wrote EXCEPT ![s] = [t \in Servers |-> NoId]]
    /\ cutSet' = cutSet \cup {s}
    /\ cutTerm' = MaxOf({0} \cup {e[1] : e \in elected})
    /\ UNCHANGED <<term, votedFor, elected, synced, committed, hz, hgrant, left, staleCount>>

PowerCut(s) ==
    /\ used.cuts < MaxPowerCuts
    /\ LoseTail(s, TRUE)
    /\ used' = [used EXCEPT !.cuts = @ + 1]

\* A clean stop that did not fsync the data, then a power cut while the
\* broker was down. The start reads the clean-stop marker.
CleanCut(s) ==
    /\ used.cleancuts < MaxCleanCuts
    /\ LoseTail(s, CheckEveryStart)
    /\ used' = [used EXCEPT !.cleancuts = @ + 1]

Next ==
    \/ \E s \in Servers :
        \/ Campaign(s) \/ BecomeLeader(s) \/ AppendRecord(s)
        \/ Flush(s) \/ WriteHorizon(s) \/ AdvanceCommit(s)
        \/ PowerCut(s) \/ CleanCut(s)
    \/ \E i, j \in Servers : GrantVote(i, j) \/ Replicate(i, j) \/ Report(i, j)

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------

TypeOK ==
    /\ \A s \in Servers :
        /\ role[s] \in {"follower", "candidate", "leader"}
        /\ term[s] \in 0..MaxTerm
        /\ synced[s] <= LastIdx(s)
        /\ commitIdx[s] <= LastIdx(s)
        /\ hmode[s] \in BOOLEAN
        /\ hz[s].term \in 0..MaxTerm
        /\ s \in Strict => hz[s] = NoId

OneLeaderPerTerm == \A a, b \in elected : a[1] = b[1] => a[2] = b[2]

LogMatching ==
    \A s, t \in Servers : \A i \in 1..Min(LastIdx(s), LastIdx(t)) :
        log[s][i] = log[t][i] => \A k \in 1..i : log[s][k] = log[t][k]

LeaderCompleteness ==
    \A l \in Servers : role[l] = "leader" =>
        \A c \in committed : c.by < term[l] =>
            c.idx <= LastIdx(l) /\ log[l][c.idx] = c.term

StateMachineSafety == \A c, d \in committed : c.idx = d.idx => c.term = d.term

\* With the logs and horizons as they stand, a later term could elect s.
Electable(s) == MayStand(s) /\ Quorum({t \in Servers : t = s \/ WouldGrant(t, s)})

\* A committed (so acknowledged) entry is on every member that could win.
CommittedHeld ==
    \A s \in Servers : Electable(s) =>
        \A c \in committed : c.idx <= LastIdx(s) /\ log[s][c.idx] = c.term

\* H1: every report a leader holds is covered by its sender's horizon.
VouchCovered ==
    \A i \in Servers : \A j \in Relaxed \ {i} :
        wrote[i][j] # NoId => IdLE(wrote[i][j], hz[j])

\* H3.
HorizonNeverLeads == \A s \in Servers : role[s] = "leader" => ~hmode[s]

\* The view the pass configurations and their twins check under. It leaves
\* out what no step reads and none of their invariants does: votedFor, the
\* witness history, `granted` outside a candidacy, and the reports a member
\* that no longer leads still holds. BecomeLeader clears those reports
\* before they are read again, and each was covered when taken: a horizon
\* only grows, so VouchCovered still holds for it.
PassView ==
    <<role, term, elected, log, synced, commitIdx, committed, hz, hmode, used,
      [s \in Servers |-> IF role[s] = "leader" THEN wrote[s] ELSE [t \in Servers |-> NoId]],
      [s \in Servers |-> IF role[s] = "candidate" THEN granted[s] ELSE {}]>>

----------------------------------------------------------------------------
\* Witnesses: each must be violated.

NeverEntersHorizon == ~entered
NeverLeavesHorizon == ~left
NeverHorizonGrant == hgrant = {}
NeverStaleCount == ~staleCount

\* After two members lost power, a leader of a later term holding what was
\* committed is elected with a horizon-mode member's vote, no operator.
NeverAutoRecovers ==
    ~(/\ Cardinality(cutSet) >= 2
      /\ \E l \in Servers :
            /\ role[l] = "leader"
            /\ term[l] > cutTerm
            /\ [t |-> term[l], c |-> l] \in hgrant
            /\ \E c \in committed : c.by < term[l])

=============================================================================
