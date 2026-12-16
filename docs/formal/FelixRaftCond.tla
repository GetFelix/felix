---------------------------- MODULE FelixRaftCond ----------------------------
(***************************************************************************)
(* Conditional publishes on a Raft stream shard.                           *)
(*                                                                         *)
(* A conditional publish names `expected`, an offset, and must land there  *)
(* or not at all. The offset is the Raft index. The leader appends one     *)
(* entry for it, {term, "cond", expected, id}, wherever its log ends, and  *)
(* every member decides from the entry and its index alone: at index       *)
(* `expected` it holds the record, anywhere else it holds a blank that     *)
(* readers skip. The stored entry carries that decision as `kept`, worked  *)
(* out when the member writes it, the leader's own append and a            *)
(* follower's copy alike. A truncation on a log conflict removes stored    *)
(* entries together with their decision.                                   *)
(*                                                                         *)
(* Other entries take an index too: a plain publish, the blank a leader    *)
(* writes at the start of its term, and a membership entry. Publishes go   *)
(* through the leader's queue in order; the blank and the membership entry *)
(* are written by Raft itself and do not, so a membership entry can land  *)
(* between a publish's arrival and its append. That is why the leader     *)
(* cannot decide `kept` from its guess of the next index. The queue is     *)
(* modelled for that guess and for the precondition (Pre below), which   *)
(* RaftCore checks when a write leaves the queue; with neither, a publish  *)
(* is appended as it arrives, which changes no outcome.                    *)
(*                                                                         *)
(* The leader answers a client once the client's entry is committed:       *)
(* "ok at i" when it is kept, "mismatch" otherwise (the code reports the   *)
(* tail, i + 1).                                                           *)
(*                                                                         *)
(* A conditional batch of N records is one entry holding every record      *)
(* (CondWhole below), and lands at expected .. expected + N - 1 or not at  *)
(* all. The ASSUME requires it: builds since batch entries write a batch   *)
(* as one entry and refuse to open a log that holds a piece.               *)
(*                                                                         *)
(* Pieces are what builds before batch entries wrote: N entries, appended  *)
(* in one step at consecutive indexes, each with its position in the       *)
(* batch and the batch's length, a member keeping the piece at position p  *)
(* iff it lands at expected + p. The commit was not atomic: a change of    *)
(* leader could commit a strict prefix, a cut batch, which readers had to  *)
(* skip. The model keeps those rules, but no configuration reaches them,   *)
(* so the knobs that pick a read rule for pieces (Hide other than          *)
(* "whole", PieceRule) and the read rule below change nothing for a batch. *)
(*                                                                         *)
(* What a reader on a member saw of pieces, from that member's log alone:  *)
(*                                                                         *)
(*   - the read bound is the commit index, except when the entry at the    *)
(*     commit is a kept piece that is not its batch's last: then it stops  *)
(*     before that batch's first piece (the batch may still commit whole,  *)
(*     or be cut);                                                         *)
(*   - below the bound, a kept piece at i with position p and length n is  *)
(*     a record only if every entry from i + 1 to i + n - 1 - p is         *)
(*     committed and is a kept piece of length n at the next position.     *)
(*     The first committed entry in that range that is anything else cuts  *)
(*     the batch at once, before its last index commits, so a quiet stream *)
(*     does not hold the bound.                                            *)
(*     The check reads marks only, not the client: the code has no batch   *)
(*     identity to compare.                                                *)
(*                                                                         *)
(* That was the rule of `resolve` and `bound` in the storage crate's       *)
(* log/conditional.rs.                                                     *)
(*                                                                         *)
(* Checked, over each member's committed prefix:                           *)
(*                                                                         *)
(*   CondKeptAtExpected -- every kept conditional record is at its         *)
(*                         expected offset.                                *)
(*   OneKeptPerOffset   -- of the conditional publishes expecting one      *)
(*                         offset, at most one is kept.                    *)
(*   MembersAgree       -- two members that both committed an index hold   *)
(*                         the same entry there, `kept` included.          *)
(*   AnswersHold        -- a client answered "ok at i" has its record kept *)
(*                         at i = expected on every member that committed  *)
(*                         i; one answered "mismatch" is kept nowhere      *)
(*                         committed.                                      *)
(*   WholeBatchesOnly   -- every record a reader can see belongs to a      *)
(*                         batch whose every piece the member holds        *)
(*                         committed and kept, and a reader sees them all. *)
(*   ReadsStable        -- (property) a member's read bound never falls,   *)
(*                         and what a reader sees below it never changes.  *)
(*   RefusedNeverAppended -- a batch the precondition refused is in no     *)
(*                         member's log, ever.                             *)
(*   RefusedOnlyOnMismatch -- a mismatch refusal is only of a batch whose  *)
(*                         leader's log did not end right before its       *)
(*                         expected offset.                                *)
(*   RetryableAtExpected -- a retryable refusal (RetryRefusal below) is    *)
(*                         only of a batch whose leader's log ended right  *)
(*                         before its expected offset, so the tail the     *)
(*                         client hears is its own offset.                 *)
(*   MismatchCommitted  -- a refusal is answered "mismatch" only once the  *)
(*                         refusing member's commit index has reached the  *)
(*                         end of the log it checked, while it still led   *)
(*                         the term it refused in.                         *)
(*                                                                         *)
(* The knobs:                                                              *)
(*                                                                         *)
(*   LeaderDecides = TRUE -- the leader decides `kept` when the publish    *)
(*                           arrives, from its guess of the index (its log *)
(*                           length plus the queue ahead, plus one), and   *)
(*                           followers copy the decision. A membership     *)
(*                           entry appended in between moves the publish   *)
(*                           one index on, and it is kept there. It is     *)
(*                           checked with one-record publishes only: it    *)
(*                           decides a batch from its first piece's guess. *)
(*                                                                         *)
(*   Pre = "on"     -- RaftCore's precondition (#3498): a conditional      *)
(*                     batch waits in the leader's queue, and when it      *)
(*                     reaches the head it is appended at once if the      *)
(*                     leader's log ends at index Expected - 1 in its own  *)
(*                     term, and otherwise dropped with nothing appended.  *)
(*                     The refusal is answered "mismatch" once the         *)
(*                     refusing leader has committed up to the end of the  *)
(*                     log it was checked against, in the same term.       *)
(*                     Blanks and membership entries still bypass the      *)
(*                     queue, as openraft writes them.                     *)
(*   Pre = "merged" -- the same, but a plain entry queued just ahead of a  *)
(*                     conditional batch is appended with it in one write, *)
(*                     checked before the plain entry (broken).            *)
(*   Pre = "early"  -- the same, answered "mismatch" at the refusal        *)
(*                     (broken).                                           *)
(*   Pre = "never"  -- the check never matches, refusing every batch       *)
(*                     (broken).                                           *)
(*   Pre = "stale"  -- no expect_leader: a batch admitted in an earlier    *)
(*                     term is checked against a log id in that term, and  *)
(*                     refused although it would land at its offset        *)
(*                     (broken).                                           *)
(*   With a precondition the queue outlives a change of term, as the       *)
(*   propose queue does: each write keeps the term it was admitted at.     *)
(*   Pre = "off"    -- no precondition.                                    *)
(*   Backstop = TRUE  -- members decide `kept` from the index, as above.   *)
(*   Backstop = FALSE -- a stored conditional entry is kept wherever it    *)
(*                       lands, so only the precondition places it.        *)
(*                                                                         *)
(*   Hide = "whole" -- the read rule above.                                *)
(*   Hide = "kept"  -- the bound above, but a kept piece is a record when  *)
(*                     the entry at its last index is any kept piece.      *)
(*   Hide = "bound" -- the bound above, and a kept piece below it is a     *)
(*                     record whatever follows it.                         *)
(*   Hide = "none"  -- a reader sees every committed kept piece.           *)
(*                                                                         *)
(* Abstracted: disks, crashes and snapshots (FelixRaft.tla has them). A    *)
(* message is one atomic step that reads both members, and a leader counts *)
(* a follower toward a commit by reading its log, not from a stale answer. *)
(* Each client sends once and is not retried: a retry is a new publish.    *)
(* Any leader that holds a client's entry committed may answer it, which   *)
(* allows more than the code, where only the proposer answers. A batch is  *)
(* answered from its first piece: "mismatch" when that is a blank, "ok"    *)
(* once its last piece is committed, and a cut batch is not answered (the  *)
(* proposer lost its term, and a retry is a new publish). Every member     *)
(* runs the read rule: an older member that would deliver a cut prefix is  *)
(* kept out by a fleet gate, not modelled here.                            *)
(*                                                                         *)
(* The offset switch (Switch, an override, FALSE by default; with it       *)
(* LeaderDecides is off): the log is switched from its first entry, as     *)
(* after the marker in FelixRaft.tla. An entry with no record takes no     *)
(* offset: the leader's blank, a membership entry and a blanked            *)
(* conditional piece. An offset is then no longer an index. A member       *)
(* decides a piece from the offset its entry starts at, and readers go by  *)
(* offset, so they never see an entry that takes none. The invariants      *)
(* name offsets where they named indexes.                                  *)
(*                                                                         *)
(*   PieceRule = "run"    -- a piece is kept at `expected + position`, and *)
(*                           a piece past the first only right after the   *)
(*                           kept piece before it. The rule builds with    *)
(*                           pieces used (`Command::blank_at` and          *)
(*                           `Command::misses_its_run`).                   *)
(*   PieceRule = "offset" -- each piece by its offset alone, as            *)
(*                           `Command::blank_at` without `misses_its_run`  *)
(*                           would decide (broken: a blanked first piece   *)
(*                           takes no offset, so a later one can land at   *)
(*                           its own and a batch is kept in part).         *)
(*                                                                         *)
(* CondWhole (an override, FALSE by default; needs the switch and          *)
(* PieceRule = "run"): a conditional batch is one entry that holds every   *)
(* record, as every build since batch entries writes it. Every member      *)
(* decides it once, when it stores the entry, from the offset the entry    *)
(* starts at in its own log: kept, it takes one offset per record;         *)
(* blanked, none. An entry is never split, so a change of leader keeps it  *)
(* whole or drops it whole.                                                *)
(*                                                                         *)
(*   CondOnePerEntry (an override, removes a rule, with CondWhole): a      *)
(*                   member counts one offset per kept entry when it       *)
(*                   derives where an entry starts, as it may while an     *)
(*                   entry holds at most one record.                       *)
(*                                                                         *)
(* RetryRefusal (an override, FALSE by default; needs the switch and a     *)
(* precondition): the code's check is not exact past the marker. It reads  *)
(* the log id to expect from the log, then openraft compares it, so it can *)
(* refuse a batch whose log does end right before its offset:              *)
(*   - the propose task waits up to one lease for the log to hold what     *)
(*     openraft does (`ProposeLog::caught_up`); given up on, it guesses    *)
(*     one offset per entry in flight, and a blank or trim in flight       *)
(*     takes none;                                                         *)
(*   - a membership entry or a leader's blank bypasses the propose task,   *)
(*     and one landing between the read and the write changes the last     *)
(*     log id but not the offset.                                          *)
(* Both are modelled as one choice: a batch that matches may be refused    *)
(* all the same, with nothing appended. That refusal is "retry": the code  *)
(* answers it as a mismatch whose tail is the batch's own expected offset, *)
(* which tells the client a retry at the same offset may land.             *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Servers,
    Nobody,
    MaxTerm,
    MaxLog,        \* the longest log a leader appends to
    MaxPlain,      \* plain publishes
    MaxMembers,    \* membership entries
    Expected,      \* Expected[c] is the offset client c names
    CondLen,       \* CondLen[c] is how many records client c's batch holds
    LeaderDecides,
    Hide,
    Pre,           \* "off", "on", or one of the broken "merged", "early", "never", "stale"
    Backstop

\* Overridden by the switch configurations.
Switch == FALSE
SwitchOn == TRUE
PieceRule == "run"
PieceRuleOffset == "offset"
RetryRefusal == FALSE
RetryRefusalOn == TRUE
CondWhole == FALSE
CondWholeOn == TRUE
CondOnePerEntry == FALSE
Yes == TRUE

ASSUME
    /\ MaxTerm \in Nat /\ MaxLog \in Nat /\ MaxPlain \in Nat /\ MaxMembers \in Nat
    /\ \A c \in DOMAIN Expected : Expected[c] \in Nat \ {0}
    /\ DOMAIN CondLen = DOMAIN Expected
    /\ \A c \in DOMAIN CondLen : CondLen[c] \in Nat \ {0}
    /\ LeaderDecides \in BOOLEAN
    /\ Hide \in {"whole", "kept", "bound", "none"}
    /\ Pre \in {"off", "on", "merged", "early", "never", "stale"}
    /\ Backstop \in BOOLEAN
    /\ ~Backstop => Pre # "off"
    /\ Pre # "off" => ~LeaderDecides
    /\ Nobody \notin Servers
    /\ Switch => ~LeaderDecides /\ Hide \in {"whole", "none"}
    /\ RetryRefusal => Switch /\ Pre # "off"
    /\ CondWhole => Switch /\ PieceRule = "run"
    /\ CondOnePerEntry => CondWhole
    \* Builds since batch entries write a conditional batch as one entry and
    \* refuse to open a log holding a piece, so no configuration models pieces.
    /\ (\E c \in DOMAIN CondLen : CondLen[c] > 1) => CondWhole

VARIABLES
    term,       \* per member: its current term
    role,
    votedFor,   \* per member: whom it voted for in `term`
    granted,    \* per candidate: who voted for it
    log,        \* per member: its stored entries
    commit,     \* per member: its commit index
    queue,      \* per member: publishes it took as leader and has not appended
    sent,       \* clients whose publish a leader took
    answer,     \* per client: the answer, once given
    used,       \* budgets spent
    refused     \* per client: refused by the precondition, where and by whom

vars == <<term, role, votedFor, granted, log, commit, queue, sent, answer, used, refused>>

Symm == Permutations(Servers)

Clients == DOMAIN Expected

Min(a, b) == IF a <= b THEN a ELSE b
MaxOf(S) == CHOOSE x \in S : \A y \in S : y <= x
Quorum(Q) == 2 * Cardinality(Q) > Cardinality(Servers)

\* An answer records the answering member's commit index and term.
NoAnswer == [r |-> "none", at |-> 0, commit |-> 0, term |-> 0]

\* `why` is "mismatch" when the check failed, "retry" when it would have
\* passed (RetryRefusal).
NotRefused == [r |-> FALSE, at |-> 0, off |-> 0, term |-> 0, by |-> Nobody, why |-> "none"]

Entry(t, k, c) == [term |-> t, kind |-> k, id |-> c, pos |-> 0, len |-> 1, kept |-> FALSE]

\* Piece p of client c's conditional batch.
Piece(t, c, p) == [Entry(t, "cond", c) EXCEPT !.pos = p, !.len = CondLen[c]]

LastTerm(s) == IF log[s] = <<>> THEN 0 ELSE log[s][Len(log[s])].term

\* Whether a stored entry takes an offset. Without the switch every entry
\* does, so an offset is an index.
TakesOff(e) == ~Switch \/ e.kind = "plain" \/ (e.kind = "cond" /\ e.kept)

\* How many offsets a stored entry takes: with CondWhole a kept
\* conditional entry takes one per record.
Cnt(e) ==
    IF ~TakesOff(e) THEN 0
    ELSE IF CondWhole /\ e.kind = "cond" THEN e.len ELSE 1

RECURSIVE SumCnt(_)
SumCnt(l) == IF l = <<>> THEN 0 ELSE Cnt(Head(l)) + SumCnt(Tail(l))

\* The offset the next entry after the entries l starts at.
NextOff(l) ==
    IF ~Switch THEN Len(l) + 1
    ELSE IF CondWhole THEN 1 + SumCnt(l)
    ELSE 1 + Cardinality({j \in 1..Len(l) : TakesOff(l[j])})

\* Where a member derives that the next entry starts, when it decides a
\* conditional entry. CondOnePerEntry counts one per entry that takes any.
DecideOff(l) ==
    IF CondOnePerEntry THEN 1 + Cardinality({j \in 1..Len(l) : TakesOff(l[j])}) ELSE NextOff(l)

\* The offset the entry at index k on s starts at.
Off(s, k) == IF Switch THEN NextOff(SubSeq(log[s], 1, k - 1)) ELSE k

\* With the switch and PieceRule = "run", a piece past the first follows
\* the kept piece before it.
RunsOn(e, pre) ==
    /\ pre # <<>>
    /\ pre[Len(pre)].kind = "cond"
    /\ pre[Len(pre)].kept
    /\ pre[Len(pre)].len = e.len
    /\ pre[Len(pre)].pos = e.pos - 1

\* Whether the conditional entry e, stored after the entries pre, lands at
\* its offset.
Lands(e, pre) ==
    /\ DecideOff(pre) = Expected[e.id] + e.pos
    /\ Switch /\ PieceRule = "run" /\ e.pos > 0 => RunsOn(e, pre)

\* The entry a member stores after the entries pre. With the rule on, a
\* conditional entry is decided here, from the entry and pre alone.
Store(e, pre) ==
    IF e.kind = "cond" /\ ~LeaderDecides
    THEN [e EXCEPT !.kept = (Backstop => Lands(e, pre))]
    ELSE e

\* The entries es stored one after another after pre.
RECURSIVE StoreAll(_, _)
StoreAll(pre, es) ==
    IF es = <<>> THEN pre ELSE StoreAll(Append(pre, Store(Head(es), pre)), Tail(es))

\* How far two logs agree. Equal terms at an index mean equal prefixes up to
\* it (Raft's log matching), so the highest such index is the common prefix.
Common(i, j) ==
    MaxOf({k \in 0..Min(Len(log[i]), Len(log[j])) :
              k = 0 \/ log[i][k].term = log[j][k].term})

----------------------------------------------------------------------------

Init ==
    /\ term = [s \in Servers |-> 0]
    /\ role = [s \in Servers |-> "follower"]
    /\ votedFor = [s \in Servers |-> Nobody]
    /\ granted = [s \in Servers |-> {}]
    /\ log = [s \in Servers |-> <<>>]
    /\ commit = [s \in Servers |-> 0]
    /\ queue = [s \in Servers |-> <<>>]
    /\ sent = {}
    /\ answer = [c \in Clients |-> NoAnswer]
    /\ used = [plain |-> 0, members |-> 0]
    /\ refused = [c \in Clients |-> NotRefused]

\* A member that sees a higher term takes it and follows. What it queued as
\* leader is dropped unanswered.
StepDown(s, t) ==
    /\ term' = [term EXCEPT ![s] = t]
    /\ role' = [role EXCEPT ![s] = "follower"]
    /\ votedFor' = [votedFor EXCEPT ![s] = Nobody]
    /\ granted' = [granted EXCEPT ![s] = {}]
    /\ queue' = [queue EXCEPT ![s] = IF Pre = "off" THEN <<>> ELSE @]

Campaign(c) ==
    /\ role[c] # "leader"
    /\ term[c] < MaxTerm
    /\ term' = [term EXCEPT ![c] = @ + 1]
    /\ role' = [role EXCEPT ![c] = "candidate"]
    /\ votedFor' = [votedFor EXCEPT ![c] = c]
    /\ granted' = [granted EXCEPT ![c] = {c}]
    /\ UNCHANGED <<refused, log, commit, queue, sent, answer, used>>

\* A vote request and its answer in one step. A voter of a lower term takes
\* the candidate's term first.
GrantVote(s, c) ==
    /\ s # c
    /\ role[c] = "candidate"
    /\ term[s] <= term[c]
    /\ term[s] = term[c] => votedFor[s] \in {Nobody, c}
    /\ s \notin granted[c]
    /\ \/ LastTerm(c) > LastTerm(s)
       \/ LastTerm(c) = LastTerm(s) /\ Len(log[c]) >= Len(log[s])
    /\ term' = [term EXCEPT ![s] = term[c]]
    /\ role' = [role EXCEPT ![s] = IF term[s] < term[c] THEN "follower" ELSE @]
    /\ votedFor' = [votedFor EXCEPT ![s] = c]
    /\ granted' = [granted EXCEPT ![c] = @ \cup {s},
                                  ![s] = IF term[s] < term[c] THEN {} ELSE @]
    /\ queue' = [queue EXCEPT ![s] = IF term[s] < term[c] /\ Pre = "off" THEN <<>> ELSE @]
    /\ UNCHANGED <<refused, log, commit, sent, answer, used>>

\* The winner appends its blank entry.
BecomeLeader(c) ==
    /\ role[c] = "candidate"
    /\ Quorum(granted[c])
    /\ Len(log[c]) < MaxLog
    /\ role' = [role EXCEPT ![c] = "leader"]
    /\ log' = [log EXCEPT ![c] = Append(@, Entry(term[c], "blank", 0))]
    /\ UNCHANGED <<refused, term, votedFor, granted, commit, queue, sent, answer, used>>

\* A member of a higher term tells another of it.
LearnTerm(i, j) ==
    /\ term[i] > term[j]
    /\ StepDown(j, term[i])
    /\ UNCHANGED <<refused, log, commit, sent, answer, used>>

\* The leader takes a publish, a sequence of entries. With LeaderDecides or
\* a precondition it
\* goes into the queue, and a conditional one is decided now, from the index
\* the leader expects it to get: past its log and everything queued ahead
\* of it. With the rule on, nothing can see a publish between its arrival
\* and its append, so it is appended at once, every entry of a batch in one
\* step at consecutive indexes (one write bound to the leader's term).
Take(i, es) ==
    IF LeaderDecides \/ Pre # "off"
    THEN /\ queue' = [queue EXCEPT ![i] = @ \o es]
         /\ UNCHANGED log
    ELSE /\ Len(log[i]) + Len(es) <= MaxLog
         /\ log' = [log EXCEPT ![i] = StoreAll(@, es)]
         /\ UNCHANGED queue

TakeCond(i, c) ==
    /\ role[i] = "leader"
    /\ c \notin sent
    /\ LET guess == Len(log[i]) + Len(queue[i]) + 1
       IN Take(i, IF CondWhole THEN <<Piece(term[i], c, 0)>>
                  ELSE [p \in 1..CondLen[c] |->
                     [Piece(term[i], c, p - 1) EXCEPT !.kept = LeaderDecides /\ guess = Expected[c]]])
    /\ sent' = sent \cup {c}
    /\ UNCHANGED <<refused, term, role, votedFor, granted, commit, answer, used>>

TakePlain(i) ==
    /\ role[i] = "leader"
    /\ used.plain < MaxPlain
    /\ Take(i, <<Entry(term[i], "plain", 0)>>)
    /\ used' = [used EXCEPT !.plain = @ + 1]
    /\ UNCHANGED <<refused, term, role, votedFor, granted, commit, sent, answer>>

\* The head of the queue goes into the leader's log.
AppendQueued(i) ==
    /\ role[i] = "leader"
    /\ queue[i] # <<>>
    /\ Pre = "off" \/ Head(queue[i]).kind # "cond"
    /\ Pre = "off" \/ Head(queue[i]).term = term[i]
    /\ Len(log[i]) < MaxLog
    /\ log' = [log EXCEPT ![i] = Append(@, Store(Head(queue[i]), @))]
    /\ queue' = [queue EXCEPT ![i] = Tail(@)]
    /\ UNCHANGED <<refused, term, role, votedFor, granted, commit, sent, answer, used>>

\* RaftCore's precondition for client c's batch on leader i: its log ends
\* right before the batch's expected offset, in its own term.
\* t is the term the batch was admitted at, which names the log id: the
\* code builds it as (t, Expected - 1).
Matches(i, c, t) ==
    /\ Pre # "never"
    /\ IF Switch THEN NextOff(log[i]) = Expected[c] ELSE Len(log[i]) = Expected[c] - 1
    /\ LastTerm(i) = t

\* How many entries the write at the head of i's queue holds: a whole
\* conditional batch, or one plain entry.
HeadLen(i) ==
    IF Head(queue[i]).kind = "cond" /\ ~CondWhole THEN CondLen[Head(queue[i]).id] ELSE 1

\* A write admitted at another term than the one its member now leads, or
\* reaching RaftCore while its member does not lead, is refused by
\* `expect_leader` with nothing appended: the publisher hears NotAppended
\* and may resend, which here is a new publish. With Pre = "off" a queue
\* never outlives a term.
DropStale(i) ==
    /\ Pre # "off"
    /\ queue[i] # <<>>
    /\ \/ role[i] # "leader"
       \/ Pre # "stale" /\ Head(queue[i]).term # term[i]
    /\ queue' = [queue EXCEPT ![i] = SubSeq(@, HeadLen(i) + 1, Len(@))]
    /\ UNCHANGED <<refused, term, role, votedFor, granted, log, commit, sent, answer, used>>

\* Drop the write of n entries at the head of i's queue, client c's
\* conditional batch among them, with nothing appended.
Refuse(i, c, n, why) ==
    /\ queue' = [queue EXCEPT ![i] = SubSeq(@, n + 1, Len(@))]
    /\ refused' = [refused EXCEPT ![c] =
          [r |-> TRUE, at |-> Len(log[i]), off |-> NextOff(log[i]), term |-> term[i],
           by |-> i, why |-> why]]
    /\ answer' = IF Pre = "early"
                 THEN [answer EXCEPT ![c] = [r |-> "mismatch", at |-> Len(log[i]),
                                             commit |-> commit[i], term |-> term[i]]]
                 ELSE answer
    /\ UNCHANGED log

\* The n entries at the head of i's queue, checked against client c's
\* precondition: appended at once, or refused. With RetryRefusal a match may
\* be refused too.
AppendChecked(i, c, n) ==
    IF Matches(i, c, Head(queue[i]).term)
    THEN \/ /\ Len(log[i]) + n <= MaxLog
            /\ log' = [log EXCEPT ![i] = StoreAll(@, SubSeq(queue[i], 1, n))]
            /\ queue' = [queue EXCEPT ![i] = SubSeq(@, n + 1, Len(@))]
            /\ UNCHANGED <<refused, answer>>
         \/ /\ RetryRefusal
            /\ Refuse(i, c, n, "retry")
    ELSE Refuse(i, c, n, "mismatch")

\* A conditional batch at the head of the queue is its own write.
AppendIf(i) ==
    /\ role[i] = "leader"
    /\ Pre # "off"
    /\ queue[i] # <<>>
    /\ Head(queue[i]).kind = "cond"
    \* expect_leader: the term the batch was admitted at. Pre = "stale"
    \* leaves it out.
    /\ Pre = "stale" \/ Head(queue[i]).term = term[i]
    /\ AppendChecked(i, Head(queue[i]).id, HeadLen(i))
    /\ UNCHANGED <<term, role, votedFor, granted, commit, sent, used>>

\* Broken: a plain entry queued just ahead of a conditional batch shares its
\* write, and the precondition is checked before the plain entry.
MergedAppend(i) ==
    /\ role[i] = "leader"
    /\ Pre = "merged"
    /\ Len(queue[i]) >= 2
    /\ queue[i][1].kind # "cond"
    /\ queue[i][2].kind = "cond"
    /\ queue[i][1].term = term[i]
    /\ AppendChecked(i, queue[i][2].id, (IF CondWhole THEN 1 ELSE CondLen[queue[i][2].id]) + 1)
    /\ UNCHANGED <<term, role, votedFor, granted, commit, sent, used>>

\* A refusal is answered once the refusing leader, still in the term it
\* refused in, has committed the log it checked against.
AnswerRefused(i, c) ==
    /\ Pre \in {"on", "merged", "never", "stale"}
    /\ answer[c] = NoAnswer
    /\ refused[c].r
    /\ refused[c].by = i
    /\ role[i] = "leader"
    /\ term[i] = refused[c].term
    /\ commit[i] >= refused[c].at
    /\ answer' = [answer EXCEPT ![c] = [r |-> "mismatch", at |-> refused[c].at,
                                         commit |-> commit[i], term |-> term[i]]]
    /\ UNCHANGED <<refused, term, role, votedFor, granted, log, commit, queue, sent, used>>

\* A membership entry takes an index and holds no record. The voter set is
\* left as it is: only the index matters here.
AppendMember(i) ==
    /\ role[i] = "leader"
    /\ used.members < MaxMembers
    /\ Len(log[i]) < MaxLog
    /\ log' = [log EXCEPT ![i] = Append(@, Entry(term[i], "member", 0))]
    /\ used' = [used EXCEPT !.members = @ + 1]
    /\ UNCHANGED <<refused, term, role, votedFor, granted, commit, queue, sent, answer>>

\* AppendEntries with one entry past the common prefix. A follower holding
\* something else there cuts it off first.
Replicate(i, j) ==
    /\ i # j
    /\ role[i] = "leader"
    /\ term[j] = term[i]
    /\ LET p == Common(i, j) IN
       /\ p < Len(log[i])
       /\ log' = [log EXCEPT ![j] = Append(SubSeq(@, 1, p), Store(log[i][p + 1], SubSeq(@, 1, p)))]
    /\ role' = [role EXCEPT ![j] = "follower"]
    /\ UNCHANGED <<refused, term, votedFor, granted, commit, queue, sent, answer, used>>

\* An entry of the leader's own term held by a majority commits it and
\* everything before it.
Agree(i, k) == {j \in Servers : Common(i, j) >= k}

AdvanceCommit(i) ==
    /\ role[i] = "leader"
    /\ \E k \in (commit[i] + 1)..Len(log[i]) :
          /\ log[i][k].term = term[i]
          /\ Quorum(Agree(i, k))
          /\ commit' = [commit EXCEPT ![i] = k]
    /\ UNCHANGED <<refused, term, role, votedFor, granted, log, queue, sent, answer, used>>

\* A follower commits up to the leader's commit index, as far as its log
\* matches the leader's.
LearnCommit(i, j) ==
    /\ i # j
    /\ role[i] = "leader"
    /\ term[j] = term[i]
    /\ LET k == Min(Common(i, j), commit[i]) IN
       /\ k > commit[j]
       /\ commit' = [commit EXCEPT ![j] = k]
    /\ UNCHANGED <<refused, term, role, votedFor, granted, log, queue, sent, answer, used>>

\* A leader answers a client whose first entry it holds committed: "ok" once
\* the last one is committed too, "mismatch" when the first is a blank.
Answer(i, c) ==
    /\ role[i] = "leader"
    /\ answer[c] = NoAnswer
    /\ \E k \in 1..commit[i] :
          /\ log[i][k].kind = "cond"
          /\ log[i][k].id = c
          /\ log[i][k].pos = 0
          /\ log[i][k].kept =>
                LET j == IF CondWhole THEN k ELSE k + CondLen[c] - 1 IN
                    /\ j <= commit[i]
                    /\ log[i][j].kind = "cond"
                    /\ log[i][j].id = c
                    /\ log[i][j].kept
          /\ answer' = [answer EXCEPT ![c] =
                [r |-> IF log[i][k].kept THEN "ok" ELSE "mismatch",
                 at |-> IF Switch THEN Off(i, k) ELSE k,
                 commit |-> commit[i], term |-> term[i]]]
    /\ UNCHANGED <<refused, term, role, votedFor, granted, log, commit, queue, sent, used>>

Next ==
    \/ \E s \in Servers : Campaign(s)
    \/ \E s, c \in Servers : GrantVote(s, c)
    \/ \E s \in Servers : BecomeLeader(s)
    \/ \E i, j \in Servers : LearnTerm(i, j)
    \/ \E i \in Servers, c \in Clients : TakeCond(i, c)
    \/ \E i \in Servers : TakePlain(i)
    \/ \E i \in Servers : AppendQueued(i)
    \/ \E i \in Servers : AppendMember(i)
    \/ \E i, j \in Servers : Replicate(i, j)
    \/ \E i \in Servers : AdvanceCommit(i)
    \/ \E i, j \in Servers : LearnCommit(i, j)
    \/ \E i \in Servers, c \in Clients : Answer(i, c)
    \/ \E i \in Servers : AppendIf(i)
    \/ \E i \in Servers : MergedAppend(i)
    \/ \E i \in Servers, c \in Clients : AnswerRefused(i, c)
    \/ \E i \in Servers : DropStale(i)

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------

Entries ==
    [term : 1..MaxTerm, kind : {"blank", "plain", "member"}, id : {0},
     pos : {0}, len : {1}, kept : {FALSE}]
    \cup [term : 1..MaxTerm, kind : {"cond"}, id : Clients,
           pos : 0..MaxLog, len : 1..MaxLog, kept : BOOLEAN]

\* The highest offset an entry can start at: with CondWhole an entry can
\* take more than one.
MaxOff == MaxLog * MaxOf({1} \cup {CondLen[c] : c \in Clients})

TypeOK ==
    /\ term \in [Servers -> 0..MaxTerm]
    /\ role \in [Servers -> {"follower", "candidate", "leader"}]
    /\ votedFor \in [Servers -> Servers \cup {Nobody}]
    /\ \A s \in Servers :
          /\ \A k \in 1..Len(log[s]) : log[s][k] \in Entries
          /\ commit[s] <= Len(log[s])
          /\ \A k \in 1..Len(queue[s]) : queue[s][k] \in Entries
    /\ sent \subseteq Clients
    /\ answer \in [Clients -> [r : {"none", "ok", "mismatch"}, at : 0..MaxOff,
                               commit : 0..MaxLog, term : 0..MaxTerm]]
    /\ refused \in [Clients -> [r : BOOLEAN, at : 0..MaxLog, off : 0..(MaxOff + 1),
                                term : 0..MaxTerm, by : Servers \cup {Nobody},
                                why : {"none", "mismatch", "retry"}]]

\* Index k is committed on member s.
Committed(s, k) == k \in 1..commit[s]

KeptCond(s, k) == log[s][k].kind = "cond" /\ log[s][k].kept

\* The offset a conditional entry names: its batch's, plus its position.
Target(s, k) == Expected[log[s][k].id] + log[s][k].pos

\* The last committed offset on s.
Top(s) == IF Switch THEN NextOff(SubSeq(log[s], 1, commit[s])) - 1 ELSE commit[s]

\* With the switch: the committed entry on s holding the record at offset o,
\* for o in 1..Top(s).
\* With CondWhole an entry holds offsets Off(s, j) .. Off(s, j) + Cnt - 1;
\* the position of offset o in it is its first position plus o - Off(s, j).
\* Without CondWhole an entry takes one offset, so these are the plain
\* Off(s, j) = o and pos: each Off rebuilds the log's prefix, and these run
\* in the invariants on every state.
HoldsOff(s, j, o) ==
    /\ TakesOff(log[s][j])
    /\ IF CondWhole
       THEN LET at == Off(s, j) IN at <= o /\ o < at + Cnt(log[s][j])
       ELSE Off(s, j) = o
RecAt(s, o) == CHOOSE j \in 1..commit[s] : HoldsOff(s, j, o)
PosAt(s, j, o) ==
    IF CondWhole THEN log[s][j].pos + (o - Off(s, j)) ELSE log[s][j].pos

CondKeptAtExpected ==
    \A s \in Servers : \A k \in 1..commit[s] :
        KeptCond(s, k) => Off(s, k) = Target(s, k)

OneKeptPerOffset ==
    \A s1, s2 \in Servers : \A k1 \in 1..commit[s1], k2 \in 1..commit[s2] :
        (/\ KeptCond(s1, k1) /\ KeptCond(s2, k2)
         /\ Target(s1, k1) = Target(s2, k2))
            => log[s1][k1].id = log[s2][k2].id

MembersAgree ==
    \A s1, s2 \in Servers : \A k \in 1..Min(commit[s1], commit[s2]) :
        log[s1][k] = log[s2][k]

AnswersHold ==
    \A c \in Clients :
        /\ answer[c].r = "ok" /\ Switch =>
              /\ answer[c].at = Expected[c]
              /\ \A s \in Servers, p \in 0..(CondLen[c] - 1) : \A j \in 1..commit[s] :
                    HoldsOff(s, j, answer[c].at + p) =>
                        /\ log[s][j].kind = "cond"
                        /\ log[s][j].id = c
                        /\ PosAt(s, j, answer[c].at + p) = p
                        /\ log[s][j].kept
        /\ answer[c].r = "ok" /\ ~Switch =>
              /\ answer[c].at = Expected[c]
              /\ \A s \in Servers, p \in 0..(CondLen[c] - 1) :
                    Committed(s, answer[c].at + p) =>
                        /\ log[s][answer[c].at + p].kind = "cond"
                        /\ log[s][answer[c].at + p].id = c
                        /\ log[s][answer[c].at + p].pos = p
                        /\ log[s][answer[c].at + p].kept
        /\ answer[c].r = "mismatch" =>
              \A s \in Servers : \A k \in 1..commit[s] :
                  ~(KeptCond(s, k) /\ log[s][k].id = c)

RefusedNeverAppended ==
    \A c \in Clients : refused[c].r =>
        \A s \in Servers : \A k \in 1..Len(log[s]) :
            ~(log[s][k].kind = "cond" /\ log[s][k].id = c)

\* A failed check refuses only a batch that would have missed: the leader's
\* log did not end right before its expected offset. With expect_leader
\* passed, the leader's last entry is in its own term, so the index alone
\* decides.
RefusedOnlyOnMismatch ==
    \A c \in Clients : refused[c].r /\ refused[c].why = "mismatch" =>
        IF Switch THEN refused[c].off # Expected[c] ELSE refused[c].at # Expected[c] - 1

\* A retryable refusal is of a batch that would have landed, and the tail it
\* reports is the batch's own offset, which is how a client tells it apart.
RetryableAtExpected ==
    \A c \in Clients : refused[c].r /\ refused[c].why = "retry" =>
        /\ RetryRefusal
        /\ refused[c].off = Expected[c]

MismatchCommitted ==
    \A c \in Clients : (answer[c].r = "mismatch" /\ refused[c].r) =>
        /\ answer[c].commit >= refused[c].at
        /\ answer[c].term = refused[c].term

\* The index of the last piece of the batch whose kept piece is at k, from
\* the piece's own mark.
LastAt(s, k) == k + log[s][k].len - 1 - log[s][k].pos

\* The entry at j continues the batch of the kept piece at k: a kept piece
\* of the same length at the position j - k further on.
Continues(s, k, j) ==
    /\ log[s][j].kind = "cond"
    /\ log[s][j].kept
    /\ log[s][j].len = log[s][k].len
    /\ log[s][j].pos = log[s][k].pos + (j - k)

\* With the switch, LastAt and Continues by offset: a reader sees only the
\* entries that take one.
LastEnd(s, k) ==
    IF Switch THEN Off(s, k) + log[s][k].len - 1 - log[s][k].pos ELSE LastAt(s, k)

ContinuesOff(s, k, j, o) ==
    /\ log[s][j].kind = "cond"
    /\ log[s][j].kept
    /\ log[s][j].len = log[s][k].len
    /\ PosAt(s, j, o) = log[s][k].pos + (o - Off(s, k))

\* Every entry up to LastAt is committed and continues the batch. One that
\* does not, committed before LastAt is, decides the batch cut.
Whole(s, k) ==
    /\ LastEnd(s, k) <= Top(s)
    /\ IF Switch
       THEN \A o \in (Off(s, k) + 1)..LastEnd(s, k) : ContinuesOff(s, k, RecAt(s, o), o)
       ELSE \A j \in (k + 1)..LastAt(s, k) : Continues(s, k, j)

\* The weaker check of Hide = "kept".
LastKept(s, k) == LastAt(s, k) <= commit[s] /\ KeptCond(s, LastAt(s, k))

\* Stops before the batch the committed log ends inside, found from the
\* entry at the commit alone.
ReadBound(s) ==
    IF Hide = "none" \/ Top(s) = 0 THEN Top(s)
    ELSE LET j == IF Switch THEN RecAt(s, Top(s)) ELSE commit[s]
             e == log[s][j]
             \* The position the last committed offset holds in its batch.
             at == IF Switch THEN PosAt(s, j, Top(s)) ELSE e.pos
         IN IF e.kind = "cond" /\ e.kept /\ at + 1 < e.len
            THEN Top(s) - at - 1
            ELSE Top(s)

\* The committed entries on s at or below the read bound.
Below(s) ==
    IF Switch THEN {k \in 1..commit[s] : Off(s, k) <= ReadBound(s)} ELSE 1..ReadBound(s)

\* A reader on s sees the entry at k (a record, when it is plain or a kept
\* piece; anything else it skips).
Visible(s, k) ==
    /\ k \in Below(s)
    /\ KeptCond(s, k) =>
          CASE Hide = "whole" -> Whole(s, k)
            [] Hide = "kept" -> LastKept(s, k)
            [] OTHER -> TRUE

WholeBatchesOnly ==
    \A s \in Servers : \A k \in 1..commit[s] :
        (KeptCond(s, k) /\ Visible(s, k)) =>
            LET c == log[s][k].id IN
                \A p \in 0..(CondLen[c] - 1) :
                    /\ Expected[c] + p \in 1..Top(s)
                    /\ LET j == IF Switch THEN RecAt(s, Expected[c] + p) ELSE Expected[c] + p IN
                          /\ log[s][j].kind = "cond"
                          /\ log[s][j].id = c
                          /\ log[s][j].kept
                          /\ Visible(s, j)

ReadsStable ==
    [][\A s \in Servers :
          /\ ReadBound(s)' >= ReadBound(s)
          /\ \A k \in Below(s) : Visible(s, k)' = Visible(s, k)]_vars

----------------------------------------------------------------------------
\* Witness: says something never happens, and TLC must find it does.

\* One client is answered "ok" and another "mismatch".
NeverOkAndMismatch ==
    ~(\E c, d \in Clients : answer[c].r = "ok" /\ answer[d].r = "mismatch")

\* A cut batch is committed: a kept piece whose last index is committed but
\* holds something else.
NeverCutCommitted ==
    ~\E s \in Servers : \E k \in 1..commit[s] :
        KeptCond(s, k) /\ LastEnd(s, k) <= Top(s) /\ ~Whole(s, k)

\* A batch is cut before its last index commits: the bound passes a kept
\* piece whose last index is past the commit.
NeverEarlyCut ==
    ~\E s \in Servers : \E k \in 1..commit[s] :
        KeptCond(s, k) /\ LastEnd(s, k) > Top(s) /\ Off(s, k) <= ReadBound(s)

\* A conditional publish is answered "ok".
NeverOk == ~\E c \in Clients : answer[c].r = "ok"

\* A refusal by the precondition is answered.
NeverRefusalAnswered ==
    ~\E c \in Clients : answer[c].r = "mismatch" /\ refused[c].r

\* A retryable refusal, of a batch whose log ended right before its offset, is
\* answered.
NeverRetryableRefusalAnswered ==
    ~\E c \in Clients :
        answer[c].r = "mismatch" /\ refused[c].r /\ refused[c].why = "retry"
            /\ refused[c].off = Expected[c]

\* A reader sees a record of a batch of more than one.
NeverReadsBatch ==
    ~\E s \in Servers : \E k \in 1..commit[s] :
        KeptCond(s, k) /\ log[s][k].len > 1 /\ Visible(s, k)

\* Expected offsets for the configurations: two clients name offset 2, the
\* first index after the first leader's blank, and one names 3.
TwoAtTwo == <<2, 2, 3>>
\* One record each.
OneEach == <<1, 1, 1>>
\* Batches: the first client's three records name offsets 2..4, a single
\* record names 2, and two records name 3..4.
BatchLens == <<3, 1, 2>>
\* A batch of three naming 2..4 and one record naming 4: a cut of the batch
\* leaves a kept record at the batch's last index.
CutThenRecord == <<2, 4>>
CutThenRecordLens == <<3, 1>>
\* With the switch the leader's blank takes no offset, so the first record is
\* at offset 1: TwoAtTwo moved down by one.
TwoAtOne == <<1, 1, 2>>
\* A record naming 1 and a batch of two naming 1..2: once the record lands,
\* the batch's first piece misses and the second is at offset 2.
OneThenPair == <<1, 1>>
OneThenPairLens == <<1, 2>>
\* Two one-record publishes naming offset 1.
PairAtOne == <<1, 1>>
PairLens == <<1, 1>>

=============================================================================
