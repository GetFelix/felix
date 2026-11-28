--------------------------- MODULE FelixRaftPipeline ---------------------------
(***************************************************************************)
(* A leader's appends to each follower, pipelined: up to `Window` of them  *)
(* in flight on one lane per (leader, follower), as                        *)
(* `raft/network/client.rs` sends them. The network loses, duplicates and  *)
(* reorders every message. The follower is openraft's: it takes an append  *)
(* only when it holds the entry before it (`prev`), and cuts its log only  *)
(* where an entry's term differs.                                          *)
(*                                                                         *)
(* The lane answers openraft in the order the appends went out, and the    *)
(* first answer that is not a whole acknowledgement ends the session:      *)
(*                                                                         *)
(*   - the first answer of a session goes to openraft whatever it is;      *)
(*   - a refusal of a later one is not passed on. The append before it was *)
(*     acknowledged whole, so the follower held the entry the refusal says *)
(*     it lacks: the later append got there first. The session ends, and   *)
(*     openraft resends from what was acknowledged;                        *)
(*   - an answer that never comes (lost, timed out, unreachable) ends the  *)
(*     session the same way.                                               *)
(*                                                                         *)
(* A session's late answers are dropped: they name its number.             *)
(*                                                                         *)
(* What a broker keeps: `log` is what it has written, `synced` how far of  *)
(* it is on disk. A follower answers an append once its entries are synced *)
(* (openraft's flush callback), and a leader counts its own copy the same  *)
(* way. A crash keeps the term and the synced prefix and drops the rest,   *)
(* answers not yet sent included. A cut waits for the sync of what it      *)
(* cuts, so the answers waiting on those entries go out first.             *)
(*                                                                         *)
(* Elections are one step (a majority adopts the term and the candidate's  *)
(* log is up to date with each of them); FelixRaftElect has the votes. The *)
(* commit hold is not modelled: the append it sends replaces one with the  *)
(* same `prev`, which the follower answers the same way.                   *)
(*                                                                         *)
(* Checked:                                                                *)
(*                                                                         *)
(*   OneLeaderPerTerm   -- no term elects two brokers.                     *)
(*   LogMatching        -- two logs whose entries at an index have the     *)
(*                         same term agree up to it.                       *)
(*   LeaderCompleteness -- a leader holds every entry acknowledged under   *)
(*                         an earlier term.                                *)
(*   StateMachineSafety -- no two brokers commit different entries at an   *)
(*                         index, and none commits past its log.           *)
(*   AckedSurvive       -- an acknowledged entry is in a majority's logs.  *)
(*   MatchTrue          -- what a leader believes a follower of its term   *)
(*                         holds, it holds.                                *)
(*   ConflictAboveMatch -- every refusal openraft is given names an entry  *)
(*                         above what it already counts the follower as    *)
(*                         holding. openraft asserts this: below it is a   *)
(*                         follower's log going back, which it forbids.    *)
(*                                                                         *)
(* Each knob removes one rule, and TLC finds the trace that rule prevents: *)
(*                                                                         *)
(*   AcceptGap     -- a follower takes an append whose `prev` it does not  *)
(*                    hold, putting its entries after its own last one.    *)
(*   EveryConflict -- the lane passes on a refusal of any append, not only *)
(*                    the first of its session.                            *)
(*   AckUnsynced   -- a follower answers an append once it is written,     *)
(*                    before its sync, and the leader counts that answer.  *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Servers,
    MaxTerm,
    MaxWrites,
    \* Appends in flight on one lane.
    Window,
    \* Appends sent in all, to bound the run.
    MaxSends,
    MaxCrashes,
    AcceptGap,
    EveryConflict,
    AckUnsynced

VARIABLES
    term,      \* the broker's current term, kept across a crash
    role,      \* "leader" or "follower"
    log,       \* Seq of [term, val]; val 0 is a leader's blank entry
    synced,    \* how much of `log` is on disk
    pend,      \* answers waiting for the sync of the entries they name
    commit,    \* the broker's commit index
    msgs,      \* every message sent and not yet lost
    nextP,     \* leader i: the `prev` of the next append to j
    matchI,    \* leader i: how far it counts j as holding its log
    sess,      \* leader i: the session number of its lane to j
    lane,      \* leader i: the appends to j not yet answered, in order
    answered,  \* leader i: the lane to j has passed on an answer this session
    acked,     \* entries acknowledged to a client, and the term that did it
    elected,   \* <<term, leader>> pairs
    used,      \* [writes, sends, crashes]
    quiets,    \* sessions ended on a refusal that was not passed on
    badConflict \* a refusal openraft would have asserted on

disk == <<synced, pend>>
leader == <<nextP, matchI, sess, lane, answered>>
vars == <<term, role, log, disk, commit, msgs, leader, acked, elected, used,
          quiets, badConflict>>

Symm == Permutations(Servers)

Min(a, b) == IF a <= b THEN a ELSE b
Max(a, b) == IF a >= b THEN a ELSE b
Quorum(Q) == 2 * Cardinality(Q) > Cardinality(Servers)

TermAt(s, i) == IF i = 0 THEN 0 ELSE log[s][i].term
LastTerm(s) == TermAt(s, Len(log[s]))

\* Every message has every field, so TLC compares them as one kind.
Msg(type, from, to, t, se, id, prev, prevTerm, ents, lc, kind, matched) ==
    [type |-> type, from |-> from, to |-> to, term |-> t, sess |-> se, id |-> id,
     prev |-> prev, prevTerm |-> prevTerm, ents |-> ents, lcommit |-> lc,
     kind |-> kind, matched |-> matched]

Init ==
    /\ term = [s \in Servers |-> 0]
    /\ role = [s \in Servers |-> "follower"]
    /\ log = [s \in Servers |-> <<>>]
    /\ synced = [s \in Servers |-> 0]
    /\ pend = [s \in Servers |-> {}]
    /\ commit = [s \in Servers |-> 0]
    /\ msgs = {}
    /\ nextP = [i \in Servers |-> [j \in Servers |-> 0]]
    /\ matchI = [i \in Servers |-> [j \in Servers |-> 0]]
    /\ sess = [i \in Servers |-> [j \in Servers |-> 0]]
    /\ lane = [i \in Servers |-> [j \in Servers |-> <<>>]]
    /\ answered = [i \in Servers |-> [j \in Servers |-> FALSE]]
    /\ acked = {}
    /\ elected = {}
    /\ used = [writes |-> 0, sends |-> 0, crashes |-> 0]
    /\ quiets = 0
    /\ badConflict = FALSE

\* A majority adopts the term, and the candidate's log is at least as up to
\* date as each of theirs. The winner appends its blank entry and starts a
\* new session to every follower, probing from its own last entry.
Elect(c, Q) ==
    LET t == term[c] + 1 IN
    /\ t <= MaxTerm
    /\ c \in Q
    /\ Quorum(Q)
    /\ \A s \in Q : term[s] < t
    /\ \A s \in Q : \/ LastTerm(c) > LastTerm(s)
                   \/ (LastTerm(c) = LastTerm(s) /\ Len(log[c]) >= Len(log[s]))
    /\ term' = [s \in Servers |-> IF s \in Q THEN t ELSE term[s]]
    /\ role' = [s \in Servers |-> IF s = c THEN "leader"
                                  ELSE IF s \in Q THEN "follower" ELSE role[s]]
    /\ log' = [log EXCEPT ![c] = Append(@, [term |-> t, val |-> 0])]
    /\ nextP' = [nextP EXCEPT ![c] = [j \in Servers |-> Len(log[c])]]
    /\ matchI' = [matchI EXCEPT ![c] = [j \in Servers |-> 0]]
    /\ sess' = [sess EXCEPT ![c] = [j \in Servers |-> sess[c][j] + 1]]
    /\ lane' = [lane EXCEPT ![c] = [j \in Servers |-> <<>>]]
    /\ answered' = [answered EXCEPT ![c] = [j \in Servers |-> FALSE]]
    /\ elected' = elected \cup {<<t, c>>}
    /\ UNCHANGED <<disk, commit, msgs, acked, used, quiets, badConflict>>

ClientWrite(i) ==
    /\ role[i] = "leader"
    /\ used.writes < MaxWrites
    /\ log' = [log EXCEPT ![i] = Append(@, [term |-> term[i], val |-> used.writes + 1])]
    /\ used' = [used EXCEPT !.writes = @ + 1]
    /\ UNCHANGED <<term, role, disk, commit, msgs, leader, acked, elected, quiets,
                   badConflict>>

\* openraft's next append on the lane: the entry after the last one sent,
\* or none when all are sent (it then carries only the commit index). The
\* lane takes it while fewer than `Window` are unanswered.
Send(i, j) ==
    /\ role[i] = "leader"
    /\ j # i
    /\ Len(lane[i][j]) < Window
    /\ used.sends < MaxSends
    /\ LET p == nextP[i][j]
           k == IF p < Len(log[i]) THEN 1 ELSE 0
           id == used.sends + 1
       IN /\ msgs' = msgs \cup {Msg("app", i, j, term[i], sess[i][j], id, p, TermAt(i, p),
                                    SubSeq(log[i], p + 1, p + k), commit[i], "", 0)}
          /\ lane' = [lane EXCEPT ![i][j] = Append(@, [id |-> id, prev |-> p, last |-> p + k])]
          /\ nextP' = [nextP EXCEPT ![i][j] = p + k]
    /\ used' = [used EXCEPT !.sends = @ + 1]
    /\ UNCHANGED <<term, role, log, disk, commit, matchI, sess, answered, acked, elected,
                   quiets, badConflict>>

\* How much of `l` survives taking `ents` at `prev`: all of it when the
\* entry is already there under the same term, `prev` when another entry
\* there is cut off with everything after it.
Keep(l, prev, ents) ==
    IF ents = <<>> \/ Len(l) <= prev THEN Len(l)
    ELSE IF l[prev + 1].term = ents[1].term THEN Len(l)
    ELSE prev

Merge(l, prev, ents) ==
    IF Keep(l, prev, ents) = Len(l) /\ Len(l) > prev THEN l
    ELSE SubSeq(l, 1, prev) \o ents

\* The answers a cut of `j`'s log to `keep` lets go: the cut waits for the
\* sync of the entries it cuts, which answers the appends waiting on them.
Released(j, keep) == {r \in pend[j] : r.matched > keep}

\* The follower's log is cut to `keep`, and `out` is sent.
CutTo(j, keep, out) ==
    /\ synced' = [synced EXCEPT ![j] = Min(@, keep)]
    /\ pend' = [pend EXCEPT ![j] = @ \ Released(j, keep)]
    /\ msgs' = msgs \cup Released(j, keep) \cup out

\* A follower takes an append. The message stays in `msgs`, so it can come
\* again; `Lose` drops it.
Receive(j, m) ==
    /\ m \in msgs
    /\ m.type = "app"
    /\ m.to = j
    /\ IF m.term < term[j]
       THEN /\ msgs' = msgs \cup {Msg("resp", j, m.from, term[j], m.sess, m.id, m.prev, 0,
                                      <<>>, 0, "higher", 0)}
            /\ UNCHANGED <<term, role, log, disk, commit>>
       ELSE LET holds == m.prev = 0 \/ (m.prev <= Len(log[j]) /\ log[j][m.prev].term = m.prevTerm)
                gap == AcceptGap /\ m.prev > Len(log[j])
            IN /\ term' = [term EXCEPT ![j] = m.term]
               /\ role' = [role EXCEPT ![j] = "follower"]
               /\ IF holds \/ gap
                  THEN LET keep == IF gap THEN Len(log[j]) ELSE Keep(log[j], m.prev, m.ents)
                           new == IF gap THEN log[j] \o m.ents ELSE Merge(log[j], m.prev, m.ents)
                           last == m.prev + Len(m.ents)
                           ok == Msg("resp", j, m.from, m.term, m.sess, m.id, m.prev, 0,
                                     <<>>, 0, "ok", last)
                       IN /\ log' = [log EXCEPT ![j] = new]
                          /\ commit' = [commit EXCEPT ![j] =
                                Min(Len(new), Max(@, Min(m.lcommit, last)))]
                          /\ IF AckUnsynced
                             THEN CutTo(j, keep, {ok})
                             ELSE /\ synced' = [synced EXCEPT ![j] = Min(@, keep)]
                                  /\ pend' = [pend EXCEPT ![j] =
                                        (@ \ Released(j, keep)) \cup {ok}]
                                  /\ msgs' = msgs \cup Released(j, keep)
                  \* openraft cuts the log at `prev` when it holds another
                  \* entry there; past its last entry there is nothing to cut.
                  ELSE LET keep == IF m.prev <= Len(log[j]) THEN m.prev - 1 ELSE Len(log[j])
                       IN /\ log' = [log EXCEPT ![j] = SubSeq(@, 1, keep)]
                          /\ CutTo(j, keep, {Msg("resp", j, m.from, m.term, m.sess, m.id,
                                                  m.prev, 0, <<>>, 0, "conflict", 0)})
                          /\ commit' = commit
    /\ UNCHANGED <<leader, acked, elected, used, quiets, badConflict>>

\* One fsync covers what is written, and the answers waiting on it go out.
Flush(s) ==
    /\ synced[s] < Len(log[s]) \/ pend[s] # {}
    /\ synced' = [synced EXCEPT ![s] = Len(log[s])]
    /\ msgs' = msgs \cup pend[s]
    /\ pend' = [pend EXCEPT ![s] = {}]
    /\ UNCHANGED <<term, role, log, commit, leader, acked, elected, used, quiets,
                   badConflict>>

\* A process crash: the term and the synced prefix stay, the rest goes, and
\* the broker comes back a follower.
Crash(s) ==
    /\ used.crashes < MaxCrashes
    /\ log' = [log EXCEPT ![s] = SubSeq(@, 1, synced[s])]
    /\ pend' = [pend EXCEPT ![s] = {}]
    /\ commit' = [commit EXCEPT ![s] = Min(@, synced[s])]
    /\ role' = [role EXCEPT ![s] = "follower"]
    /\ used' = [used EXCEPT !.crashes = @ + 1]
    /\ UNCHANGED <<term, synced, msgs, leader, acked, elected, quiets, badConflict>>

\* The session ends; openraft starts the next from `from`.
EndSession(i, j, from) ==
    /\ lane' = [lane EXCEPT ![i][j] = <<>>]
    /\ nextP' = [nextP EXCEPT ![i][j] = from]
    /\ sess' = [sess EXCEPT ![i][j] = @ + 1]
    /\ answered' = [answered EXCEPT ![i][j] = FALSE]

\* The answer to the oldest unanswered append on the lane. Answers to the
\* appends behind it wait: the lane passes them on in order.
Answer(i, j) ==
    /\ role[i] = "leader"
    /\ lane[i][j] # <<>>
    /\ LET h == Head(lane[i][j]) IN
       \E r \in msgs :
        /\ r.type = "resp" /\ r.from = j /\ r.to = i
        /\ r.sess = sess[i][j] /\ r.id = h.id
        /\ msgs' = msgs \ {r}
        /\ CASE r.kind = "ok" /\ r.matched = h.last ->
                /\ matchI' = [matchI EXCEPT ![i][j] = Max(@, h.last)]
                /\ lane' = [lane EXCEPT ![i][j] = Tail(@)]
                /\ answered' = [answered EXCEPT ![i][j] = TRUE]
                /\ UNCHANGED <<term, role, nextP, sess, quiets, badConflict>>
             [] r.kind = "higher" ->
                /\ term' = [term EXCEPT ![i] = Max(@, r.term)]
                /\ role' = [role EXCEPT ![i] = "follower"]
                /\ UNCHANGED <<leader, quiets, badConflict>>
             [] r.kind = "conflict" /\ answered[i][j] /\ ~EveryConflict ->
                /\ EndSession(i, j, matchI[i][j])
                /\ quiets' = quiets + 1
                /\ UNCHANGED <<term, role, matchI, badConflict>>
             [] r.kind = "conflict" ->
                \* openraft searches lower, never below what it counts as held.
                /\ badConflict' = (badConflict \/ h.prev <= matchI[i][j])
                /\ EndSession(i, j, Max(matchI[i][j], h.prev - 1))
                /\ UNCHANGED <<term, role, matchI, quiets>>
             \* A partial acknowledgement: the model's follower takes an
             \* append whole, so there is none.
             [] OTHER -> FALSE
    /\ UNCHANGED <<log, disk, commit, acked, elected, used>>

\* No answer in time: the append or its answer was lost, or the peer could
\* not be reached. The session ends with what was acknowledged.
Timeout(i, j) ==
    /\ role[i] = "leader"
    /\ lane[i][j] # <<>>
    /\ EndSession(i, j, matchI[i][j])
    /\ UNCHANGED <<term, role, log, disk, commit, msgs, matchI, acked, elected, used,
                   quiets, badConflict>>

Lose(m) ==
    /\ m \in msgs
    /\ msgs' = msgs \ {m}
    /\ UNCHANGED <<term, role, log, disk, commit, leader, acked, elected, used, quiets,
                   badConflict>>

\* The leader's own copy counts once it is synced.
Agree(i, k) == {s \in {i} : synced[i] >= k} \cup {j \in Servers \ {i} : matchI[i][j] >= k}

\* An entry of the leader's own term on a majority commits it and those
\* before it, and its writes are acknowledged.
AdvanceCommit(i) ==
    /\ role[i] = "leader"
    /\ \E k \in (commit[i] + 1)..Len(log[i]) :
        /\ Quorum(Agree(i, k))
        /\ log[i][k].term = term[i]
        /\ commit' = [commit EXCEPT ![i] = k]
        /\ acked' = acked \cup {[idx |-> x, e |-> log[i][x], at |-> term[i]] : x \in 1..k}
    /\ UNCHANGED <<term, role, log, disk, msgs, leader, elected, used, quiets,
                   badConflict>>

Next ==
    \/ \E c \in Servers, Q \in SUBSET Servers : Elect(c, Q)
    \/ \E i \in Servers : ClientWrite(i) \/ AdvanceCommit(i) \/ Flush(i) \/ Crash(i)
    \/ \E i, j \in Servers : Send(i, j) \/ Answer(i, j) \/ Timeout(i, j)
    \/ \E j \in Servers, m \in msgs : Receive(j, m)
    \/ \E m \in msgs : Lose(m)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------

TypeOK ==
    /\ term \in [Servers -> 0..MaxTerm]
    /\ role \in [Servers -> {"leader", "follower"}]
    /\ \A s \in Servers : synced[s] <= Len(log[s])
    /\ \A i, j \in Servers : Len(lane[i][j]) <= Window

OneLeaderPerTerm == \A a, b \in elected : a[1] = b[1] => a[2] = b[2]

LogMatching ==
    \A a, b \in Servers :
        \A n \in 1..Min(Len(log[a]), Len(log[b])) :
            log[a][n].term = log[b][n].term => SubSeq(log[a], 1, n) = SubSeq(log[b], 1, n)

LeaderCompleteness ==
    \A x \in acked, l \in Servers :
        role[l] = "leader" /\ term[l] > x.at => Len(log[l]) >= x.idx /\ log[l][x.idx] = x.e

StateMachineSafety ==
    \A a, b \in Servers :
        /\ commit[a] <= Len(log[a])
        /\ \A n \in 1..Min(commit[a], commit[b]) : log[a][n] = log[b][n]

AckedSurvive ==
    \A x \in acked : Quorum({s \in Servers : Len(log[s]) >= x.idx /\ log[s][x.idx] = x.e})

MatchTrue ==
    \A i, j \in Servers :
        role[i] = "leader" /\ j # i /\ term[j] = term[i] =>
            /\ matchI[i][j] <= Len(log[j])
            /\ SubSeq(log[j], 1, matchI[i][j]) = SubSeq(log[i], 1, matchI[i][j])

ConflictAboveMatch == ~badConflict

\* Reachability, each expected to fail: more than one append in flight on a
\* lane, and a session ended on a refusal that was not passed on.
NeverTwoInFlight == \A i, j \in Servers : Len(lane[i][j]) <= 1
NeverQuietEnd == quiets = 0

=============================================================================
