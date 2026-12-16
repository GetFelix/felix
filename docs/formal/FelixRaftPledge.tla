-------------------------- MODULE FelixRaftPledge ---------------------------
(***************************************************************************)
(* Pledged votes for one Raft group, extending FelixRaftElect's vote order *)
(* and lease with the two durable files a vote can live in:                *)
(*                                                                         *)
(*   ballot  -- the per-shard ballot file. A write is synced before it     *)
(*              returns (file, rename, directory), so it is durable at the *)
(*              step that writes it.                                       *)
(*   jdur    -- the newest pledge record of the group that the per-disk    *)
(*              journal has synced: [term, cand].                          *)
(*   jpend   -- the newest pledge record written to the journal, synced    *)
(*              or not. A batch sync makes jdur = jpend. An unclean stop   *)
(*              keeps it or loses it (a process crash keeps the kernel's   *)
(*              copy, a power cut may not).                                *)
(*   vote    -- openraft's vote in memory: [term, node, committed].        *)
(*                                                                         *)
(* A follower that takes an append from leader L of term T, and hears its  *)
(* designated successor S on it, may write the pledge [T+1, S]. S writes   *)
(* its own self-pledge the same way. A grant to S in T+1 is fsync-free     *)
(* when the durable pledge names S (Pledge path); any other grant writes   *)
(* the ballot first (Ballot path). An unclean restart takes the higher of  *)
(* the ballot and the durable pledge as its vote, the ballot winning a     *)
(* tie. A clean stop voids unused pledges.                                 *)
(*                                                                         *)
(* The lease is FelixRaftElect's, made explicit: promise[s] names the      *)
(* leader s took its last append from and has not yet outwaited. A         *)
(* leader's lease holds while a majority (itself included) still promises  *)
(* it. A start forgets what was promised, so a started member holds every  *)
(* vote (held) until the promise would have lapsed, letting through only   *)
(* the leader its stored committed vote names (`Hold::lets_through`).      *)
(* The leader's view of a promise does not end at the follower's crash:    *)
(* only Lapse ends it, which is the reason for the hold.                   *)
(*                                                                         *)
(* Logs are durable (FelixRaftElect's abstraction) and copied whole by an  *)
(* append. FelixRaftHorizon.tla has unsynced tails.                           *)
(*                                                                         *)
(* Each knob is a rule; FALSE drops it (SkipCommittedSave is a design      *)
(* option, not a rule):                                                    *)
(*                                                                         *)
(*   PledgeNeedsDurable  -- a pledged grant reads the synced pledge only.  *)
(*   PledgeNeedsSettled  -- ... and only while no newer pledge for the     *)
(*                          group is written but unsynced (a designation   *)
(*                          refresh racing the vote request).              *)
(*   RestartAdoptsPledge -- an unclean start takes a pledge above the      *)
(*                          ballot as a vote it gave.                      *)
(*   BallotWinsTie       -- at one term the ballot beats the pledge.       *)
(*   CleanPersistsVote   -- a clean stop writes the vote it holds to the   *)
(*                          ballot before voiding pledges.                 *)
(*   CleanKeepsGranted   -- a clean stop never voids the pledge its vote   *)
(*                          came from ("unused" pledges only).           *)
(*   GrantHonoursLease   -- a pledged grant still respects the voter's     *)
(*                          promise to its leader.                         *)
(*   StandAfterLapse     -- the successor stands only once its own         *)
(*                          promise to the old leader has lapsed.          *)
(*   HoldBlocksAdopted   -- the start hold does not let an adopted         *)
(*                          pledge's candidate through: that vote is not   *)
(*                          committed.                                     *)
(*   SkipCommittedSave   -- the same-term committed upgrade of a vote      *)
(*                          (follower's first append from the new leader,  *)
(*                          the leader's own commit) is not written.       *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Servers,
    Nobody,
    MaxTerm,
    MaxLen,
    MaxCrashes,
    MaxCleanStops,
    MaxDesig,
    PledgeNeedsDurable,
    PledgeNeedsSettled,
    RestartAdoptsPledge,
    BallotWinsTie,
    CleanPersistsVote,
    CleanKeepsGranted,
    GrantHonoursLease,
    StandAfterLapse,
    HoldBlocksAdopted,
    SkipCommittedSave

VARIABLES
    role,      \* "follower", "candidate" or "leader"
    vote,      \* openraft's vote, in memory
    ballot,    \* the ballot file, durable
    jdur,      \* the newest synced pledge in the journal
    jpend,     \* the newest written pledge in the journal
    desig,     \* a leader's designated successor
    heard,     \* the designation a follower heard on its leader's appends
    promise,   \* the leader a member promised not to vote against, or Nobody
    held,      \* the member started and holds votes until its promise lapses
    granted,   \* the votes a candidate has
    log,       \* entry terms, durable
    match,     \* a leader's view of each member's log length
    elected,   \* history: [term, who, free]: free = won on pledged grants alone
    committed, \* history: [idx, term, by]
    grants,    \* history: [v, t, c, how] every grant ever given
    stale,     \* history: a member took an append of a term below one it granted
    adopted,   \* history: an unclean start adopted a pledge
    used       \* budgets

vars == <<role, vote, ballot, jdur, jpend, desig, heard, promise, held, granted, log, match,
          elected, committed, grants, stale, adopted, used>>

Symm == Permutations(Servers)

Quorum(Q) == 2 * Cardinality(Q) > Cardinality(Servers)
Max(a, b) == IF a >= b THEN a ELSE b
MaxOf(S) == CHOOSE x \in S : \A y \in S : y <= x

NoVote == [term |-> 0, node |-> Nobody, committed |-> FALSE]
NoPledge == [term |-> 0, cand |-> Nobody]

\* openraft's order on votes, as in FelixRaftElect.
VoteGE(a, b) ==
    \/ a.term > b.term
    \/ /\ a.term = b.term
       /\ \/ a = b
          \/ a.committed /\ ~b.committed
          \/ ~a.committed /\ ~b.committed /\ b.node \in {a.node, Nobody}

PledgeVote(p) == [term |-> p.term, node |-> p.cand, committed |-> FALSE]

\* What an unclean start reads as its vote: the ballot, or a pledge above it.
Restore(b, p) ==
    IF RestartAdoptsPledge /\ p.cand # Nobody
       /\ (p.term > b.term \/ (~BallotWinsTie /\ p.term = b.term))
    THEN PledgeVote(p) ELSE b

\* The same with every rule on: what the disk says the member promised.
DurableVote(s) ==
    IF jdur[s].cand # Nobody /\ jdur[s].term > ballot[s].term
    THEN PledgeVote(jdur[s]) ELSE ballot[s]

LastTerm(s) == IF log[s] = <<>> THEN 0 ELSE log[s][Len(log[s])]
LogOK(c, s) ==
    \/ LastTerm(c) > LastTerm(s)
    \/ LastTerm(c) = LastTerm(s) /\ Len(log[c]) >= Len(log[s])

LeaderLease(l) == role[l] = "leader" /\ Quorum({l} \cup {s \in Servers : promise[s] = l})

\* The lease and hold checks on a vote for c (FelixRaftElect's WouldGrant,
\* and the start hold).
LeaseLets(s, c) ==
    IF held[s]
    THEN vote[s].node = c /\ (vote[s].committed \/ ~HoldBlocksAdopted)
    ELSE promise[s] \in {Nobody, c}

Init ==
    /\ role = [s \in Servers |-> "follower"]
    /\ vote = [s \in Servers |-> NoVote]
    /\ ballot = [s \in Servers |-> NoVote]
    /\ jdur = [s \in Servers |-> NoPledge]
    /\ jpend = [s \in Servers |-> NoPledge]
    /\ desig = [s \in Servers |-> Nobody]
    /\ heard = [s \in Servers |-> Nobody]
    /\ promise = [s \in Servers |-> Nobody]
    /\ held = [s \in Servers |-> FALSE]
    /\ granted = [s \in Servers |-> {}]
    /\ log = [s \in Servers |-> <<>>]
    /\ match = [s \in Servers |-> [t \in Servers |-> 0]]
    /\ elected = {}
    /\ committed = {}
    /\ grants = {}
    /\ stale = FALSE
    /\ adopted = FALSE
    /\ used = [crashes |-> 0, cleans |-> 0, desigs |-> 0]

----------------------------------------------------------------------------
\* Pledges.

\* The leader names a successor; it travels on the next append.
Designate(l, s) ==
    /\ role[l] = "leader" /\ s # l /\ desig[l] # s
    /\ used.desigs < MaxDesig
    /\ desig' = [desig EXCEPT ![l] = s]
    /\ used' = [used EXCEPT !.desigs = @ + 1]
    /\ UNCHANGED <<role, vote, ballot, jdur, jpend, heard, promise, held, granted, log, match,
                   elected, committed, grants, stale, adopted>>

\* A follower of the leader of its term writes [T+1, successor] to the
\* journal, in the background. The term is the one after the member's own,
\* so a member that entered T+1 writes no more pledges for T+1.
WritePledge(v) ==
    /\ role[v] = "follower"
    /\ vote[v].committed
    /\ heard[v] # Nobody
    /\ vote[v].term < MaxTerm
    /\ LET p == [term |-> vote[v].term + 1, cand |-> heard[v]]
       IN /\ jpend[v] # p
          /\ jpend' = [jpend EXCEPT ![v] = p]
    /\ UNCHANGED <<role, vote, ballot, jdur, desig, heard, promise, held, granted, log, match,
                   elected, committed, grants, stale, adopted, used>>

\* One batched fsync of the journal.
SyncJournal(v) ==
    /\ jdur[v] # jpend[v]
    /\ jdur' = [jdur EXCEPT ![v] = jpend[v]]
    /\ UNCHANGED <<role, vote, ballot, jpend, desig, heard, promise, held, granted, log, match,
                   elected, committed, grants, stale, adopted, used>>

\* The pledge a grant to c at term t may rest on without an fsync. Without
\* PledgeNeedsDurable the grant reads the newest written pledge, so the
\* settled check has nothing newer to wait for.
PledgeFor(v, t, c) ==
    LET p == [term |-> t, cand |-> c]
    IN IF PledgeNeedsDurable
       THEN jdur[v] = p /\ (PledgeNeedsSettled => jpend[v] = jdur[v])
       ELSE jpend[v] = p

----------------------------------------------------------------------------
\* Elections.

\* c stands for the next term. With its own pledge synced, its self-vote
\* needs no write.
Stand(c) ==
    /\ role[c] # "leader"
    /\ vote[c].term < MaxTerm
    /\ ~held[c]
    /\ StandAfterLapse => promise[c] = Nobody
    /\ LET t == vote[c].term + 1
           v == [term |-> t, node |-> c, committed |-> FALSE]
           free == PledgeFor(c, t, c)
       IN /\ vote' = [vote EXCEPT ![c] = v]
          /\ ballot' = IF free THEN ballot ELSE [ballot EXCEPT ![c] = v]
          /\ grants' = grants \cup {[v |-> c, t |-> t, c |-> c,
                                     how |-> IF free THEN "pledge" ELSE "ballot"]}
    /\ role' = [role EXCEPT ![c] = "candidate"]
    /\ granted' = [granted EXCEPT ![c] = {c}]
    /\ UNCHANGED <<jdur, jpend, desig, heard, promise, held, log, match, elected, committed,
                   stale, adopted, used>>

\* v answers c's vote request from its pledge. The log check is unchanged
\* (P3). A vote already held for c (an adopted pledge) is granted again
\* with no write, as openraft does for an equal vote.
GrantPledged(v, c) ==
    /\ v # c /\ role[c] = "candidate" /\ v \notin granted[c]
    /\ LET t == vote[c].term
       IN /\ vote[v].term < t \/ (vote[v].term = t /\ vote[v].node = c)
          /\ PledgeFor(v, t, c)
          /\ LogOK(c, v)
          /\ GrantHonoursLease => LeaseLets(v, c)
          /\ vote' = [vote EXCEPT ![v] = vote[c]]
          /\ grants' = grants \cup {[v |-> v, t |-> t, c |-> c, how |-> "pledge"]}
    /\ role' = [role EXCEPT ![v] = "follower"]
    /\ granted' = [granted EXCEPT ![c] = @ \cup {v}, ![v] = {}]
    /\ UNCHANGED <<ballot, jdur, jpend, desig, heard, promise, held, log, match, elected,
                   committed, stale, adopted, used>>

\* The normal path: openraft's check, then the ballot written before the
\* answer. A vote for S already given in memory blocks any other.
GrantBallot(v, c) ==
    /\ v # c /\ role[c] = "candidate" /\ v \notin granted[c]
    /\ VoteGE(vote[c], vote[v])
    /\ LogOK(c, v)
    /\ LeaseLets(v, c)
    /\ LET t == vote[c].term
       IN /\ vote' = [vote EXCEPT ![v] = vote[c]]
          /\ ballot' = [ballot EXCEPT ![v] = vote[c]]
          /\ grants' = grants \cup {[v |-> v, t |-> t, c |-> c, how |-> "ballot"]}
    /\ role' = [role EXCEPT ![v] = IF vote[v].term < vote[c].term THEN "follower" ELSE @]
    /\ granted' = [granted EXCEPT ![c] = @ \cup {v},
                                  ![v] = IF vote[v].term < vote[c].term THEN {} ELSE @]
    /\ UNCHANGED <<jdur, jpend, desig, heard, promise, held, log, match, elected, committed,
                   stale, adopted, used>>

\* Every grant c has in its term came from a pledge.
FreeWin(c) ==
    \A g \in grants : (g.c = c /\ g.t = vote[c].term /\ g.v \in granted[c]) => g.how = "pledge"

BecomeLeader(c) ==
    /\ role[c] = "candidate" /\ Quorum(granted[c])
    /\ LET v == [vote[c] EXCEPT !.committed = TRUE]
       IN /\ vote' = [vote EXCEPT ![c] = v]
          /\ ballot' = IF SkipCommittedSave THEN ballot ELSE [ballot EXCEPT ![c] = v]
    /\ role' = [role EXCEPT ![c] = "leader"]
    /\ granted' = [granted EXCEPT ![c] = {}]
    /\ log' = [log EXCEPT ![c] = IF Len(@) < MaxLen THEN Append(@, vote[c].term) ELSE @]
    /\ match' = [match EXCEPT ![c] = [t \in Servers |-> 0]]
    /\ desig' = [desig EXCEPT ![c] = Nobody]
    /\ elected' = elected \cup {[term |-> vote[c].term, who |-> c, free |-> FreeWin(c)]}
    /\ UNCHANGED <<jdur, jpend, heard, promise, held, committed, grants, stale, adopted, used>>

AppendRecord(l) ==
    /\ role[l] = "leader" /\ Len(log[l]) < MaxLen
    /\ log' = [log EXCEPT ![l] = Append(@, vote[l].term)]
    /\ UNCHANGED <<role, vote, ballot, jdur, jpend, desig, heard, promise, held, granted, match,
                   elected, committed, grants, stale, adopted, used>>

\* An append or heartbeat, taken by a member whose vote is not above the
\* leader's. A term raise is written to the ballot; the same-term committed
\* upgrade may not be (SkipCommittedSave). The member renews its promise.
Replicate(l, s) ==
    /\ role[l] = "leader" /\ s # l
    /\ VoteGE(vote[l], vote[s])
    /\ vote' = [vote EXCEPT ![s] = vote[l]]
    /\ ballot' = IF vote[s] = vote[l] \/ (SkipCommittedSave /\ vote[s].term = vote[l].term)
                 THEN ballot ELSE [ballot EXCEPT ![s] = vote[l]]
    /\ log' = [log EXCEPT ![s] = log[l]]
    /\ match' = [match EXCEPT ![l][s] = Len(log[l])]
    /\ promise' = [promise EXCEPT ![s] = l]
    /\ heard' = [heard EXCEPT ![s] = desig[l]]
    /\ role' = [role EXCEPT ![s] = "follower"]
    /\ granted' = [granted EXCEPT ![s] = {}]
    /\ stale' = (stale \/ \E g \in grants : g.v = s /\ g.t > vote[l].term)
    /\ UNCHANGED <<jdur, jpend, desig, held, elected, committed, grants, adopted, used>>

Commit(l) ==
    /\ role[l] = "leader"
    /\ \E n \in 1..Len(log[l]) :
        /\ log[l][n] = vote[l].term
        /\ Quorum({l} \cup {s \in Servers : match[l][s] >= n})
        /\ committed' = committed \cup
             {[idx |-> k, term |-> log[l][k], by |-> vote[l].term] : k \in 1..n}
        /\ committed' # committed
    /\ UNCHANGED <<role, vote, ballot, jdur, jpend, desig, heard, promise, held, granted, log,
                   match, elected, grants, stale, adopted, used>>

\* Time passes: the member has outwaited its leader, and that leader no
\* longer counts it toward its lease.
Lapse(s) ==
    /\ promise[s] # Nobody \/ held[s]
    /\ promise' = [promise EXCEPT ![s] = Nobody]
    /\ held' = [held EXCEPT ![s] = FALSE]
    /\ UNCHANGED <<role, vote, ballot, jdur, jpend, desig, heard, granted, log, match, elected,
                   committed, grants, stale, adopted, used>>

----------------------------------------------------------------------------
\* Stops. Both restart at once; the member forgets everything in memory.
\* Its promise stays as its old leader counts it, and it holds votes.

Forget(s) ==
    /\ role' = [role EXCEPT ![s] = "follower"]
    /\ granted' = [granted EXCEPT ![s] = {}]
    /\ match' = [match EXCEPT ![s] = [t \in Servers |-> 0]]
    /\ desig' = [desig EXCEPT ![s] = Nobody]
    /\ heard' = [heard EXCEPT ![s] = Nobody]
    /\ held' = [held EXCEPT ![s] = TRUE]

\* An unclean stop: the unsynced pledge survives or not.
Crash(s) ==
    /\ used.crashes < MaxCrashes
    /\ \E keep \in BOOLEAN :
        LET p == IF keep THEN jpend[s] ELSE jdur[s]
            v == Restore(ballot[s], p)
        IN /\ jdur' = [jdur EXCEPT ![s] = p]
           /\ jpend' = [jpend EXCEPT ![s] = p]
           /\ vote' = [vote EXCEPT ![s] = v]
           /\ adopted' = (adopted \/ v # ballot[s])
    /\ Forget(s)
    /\ used' = [used EXCEPT !.crashes = @ + 1]
    /\ UNCHANGED <<ballot, promise, log, elected, committed, grants, stale>>

\* A clean stop. Its last journal write voids the unused pledges.
CleanStop(s) ==
    /\ used.cleans < MaxCleanStops
    /\ LET b == IF CleanPersistsVote /\ vote[s] # ballot[s] /\ VoteGE(vote[s], ballot[s])
                THEN vote[s] ELSE ballot[s]
           usedP == jpend[s].cand # Nobody /\ vote[s].term = jpend[s].term
                    /\ vote[s].node = jpend[s].cand
           p == IF CleanKeepsGranted /\ usedP THEN jpend[s] ELSE NoPledge
       IN /\ ballot' = [ballot EXCEPT ![s] = b]
          /\ jdur' = [jdur EXCEPT ![s] = p]
          /\ jpend' = [jpend EXCEPT ![s] = p]
          /\ vote' = [vote EXCEPT ![s] = Restore(b, p)]
    /\ Forget(s)
    /\ used' = [used EXCEPT !.cleans = @ + 1]
    /\ UNCHANGED <<promise, log, elected, committed, grants, stale, adopted>>

Next ==
    \/ \E s \in Servers :
        \/ WritePledge(s) \/ SyncJournal(s) \/ Stand(s) \/ BecomeLeader(s)
        \/ AppendRecord(s) \/ Commit(s) \/ Lapse(s) \/ Crash(s) \/ CleanStop(s)
    \/ \E s, t \in Servers :
        \/ Designate(s, t) \/ GrantPledged(s, t) \/ GrantBallot(s, t) \/ Replicate(s, t)

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------

TypeOK ==
    /\ \A s \in Servers :
        /\ role[s] \in {"follower", "candidate", "leader"}
        /\ vote[s].term \in 0..MaxTerm
        /\ ballot[s].term \in 0..MaxTerm
        /\ jdur[s].term \in 0..MaxTerm
        /\ jpend[s].term \in 0..MaxTerm
        /\ promise[s] \in Servers \cup {Nobody}
        /\ Len(log[s]) <= MaxLen

OneLeaderPerTerm == \A x, y \in elected : x.term = y.term => x.who = y.who

\* P1, history: no member grants two candidates in one term, across stops.
OneVotePerTerm == \A g, h \in grants : g.v = h.v /\ g.t = h.t => g.c = h.c

\* P1, durable: what is on disk is at least every vote the member gave, in
\* openraft's order. A leader's committed vote replaces a candidate's
\* self-vote of the same term, and still blocks every other grant in it.
GrantDurable ==
    \A g \in grants :
        VoteGE(DurableVote(g.v), [term |-> g.t, node |-> g.c, committed |-> FALSE])

\* P2: no member took an append of a term below one it granted.
NoStaleAppend == ~stale

LeaderCompleteness ==
    \A l \in Servers : role[l] = "leader" =>
        \A c \in committed : c.by < vote[l].term =>
            Len(log[l]) >= c.idx /\ log[l][c.idx] = c.term

StateMachineSafety == \A c, d \in committed : c.idx = d.idx => c.term = d.term

\* No leader is elected while an earlier term's leader still holds its lease.
LeaseExclusive ==
    \A l, m \in Servers :
        (role[l] = "leader" /\ role[m] = "leader" /\ vote[l].term < vote[m].term)
            => ~LeaderLease(l)

----------------------------------------------------------------------------
\* Witnesses: each must be violated.

NeverPledgedGrant == \A g \in grants : ~(g.how = "pledge" /\ g.v # g.c)
NeverFreeElection == \A e \in elected : ~e.free
NeverAdopts == ~adopted

=============================================================================
