-------------------------- MODULE FelixRaftPlacement --------------------------
(***************************************************************************)
(* One Raft group whose voter set follows the control plane's placement,   *)
(* with disk loss, as docs/per-shard-raft.md decides it ("Membership",     *)
(* "Group and member identity") and as the metadata group does it today    *)
(* (docs/metadata-raft-design.md, "Rejoining after a lost volume").        *)
(*                                                                         *)
(* FelixRaftMembership.tla has one move with the write fence around it.    *)
(* FelixRaftIdentity.tla has the checks that decide when a copy lost what  *)
(* it promised. This module puts the two together and adds what neither    *)
(* has: the control plane as the proposer, changes of more than one seat,  *)
(* a smaller set, a removed copy's directory, and the offsets a subscriber *)
(* sees across all of it.                                                  *)
(*                                                                         *)
(* Placement. The control plane holds a target: the member ids the group   *)
(* should have. It moves a seat to another broker, removes a seat, and     *)
(* swaps a seat's id when the broker reports a new copy. The leader makes  *)
(* Raft follow the target it read, which may be an old one: it adds each   *)
(* missing member as a learner, then calls `change_membership` with the    *)
(* whole target. openraft writes a joint entry (old and new voters, both   *)
(* majorities needed) and, once that is committed, the entry that leaves   *)
(* it. One membership entry at a time. A new voter need not be level: the  *)
(* joint entry cannot commit without a majority of the new set holding the *)
(* log up to it.                                                           *)
(*                                                                         *)
(* Disk loss. A wipe empties a broker's directory: log, term and vote.     *)
(* Two rules bring such a broker back, and the model has both:             *)
(*                                                                         *)
(*   Rotate = TRUE   -- shard groups. The copy takes a new copy id. The    *)
(*                      old id is still in the membership and nothing      *)
(*                      answers for it. The control plane learns the new   *)
(*                      id and the leader swaps it in.                     *)
(*   Rotate = FALSE  -- the metadata group. The member keeps its id and    *)
(*                      withholds its vote: it grants none and does not    *)
(*                      campaign until it has applied up to an index a     *)
(*                      leader gave it after confirming its leadership     *)
(*                      with a quorum. Until then no leader counts what it *)
(*                      answers: it forgot the term it promised, so an old *)
(*                      leader could commit with it after a newer one was  *)
(*                      elected on its vote.                               *)
(*                                                                         *)
(* First start. With Forming the metadata group's first start is a step of *)
(* the model. A member with an empty directory withholds its vote and asks *)
(* every other member for its standing. It forms, which is to vote, only   *)
(* when every one of them answers and none holds a log entry. Silence is   *)
(* never read as empty, except from a slot the operator waived, and then   *)
(* only while the members that answer empty, this one included, are a      *)
(* majority. A waiver excuses silence only: a waived member that answers   *)
(* is counted like any other. Here a waived member that is up always       *)
(* answers, and Absent is the silent case. A member that lost its volume   *)
(* takes the same step, so wiped members cannot form a second group over   *)
(* one that holds the log, whether or not it answers. With FirstBoot every *)
(* member starts this way, so no leader exists until members have formed.  *)
(*                                                                         *)
(* An answer shows the log and not the vote. A volume lost after a vote and*)
(* before the first log entry meets only empty answers, so the answers     *)
(* alone let the member form again and vote a second time in the term it   *)
(* forgot (issue 2374). With FormRecord forming is three steps, each on    *)
(* disk before the next. Intend: the answers allow forming and none names  *)
(* this member, and it writes its own mark. Announce: another member       *)
(* records that this one set out to form. Form: it votes once every member *)
(* that answers holds the record. A wipe takes the mark and the records    *)
(* the directory held. A member that is named and holds no mark lost a     *)
(* volume that may have voted: it never forms, and votes again only by     *)
(* catching up. A group that starts formed starts with every mark and      *)
(* record written. EarlyWipes = FALSE keeps a wipe until the group has     *)
(* committed an entry, which is all the answers alone cover.               *)
(*                                                                         *)
(* The mark does not show the vote survived where the log is a directory   *)
(* of its own (issue 2407). With LogWipes a member may lose its log and    *)
(* vote and keep the rest of its directory: its mark, its records, its     *)
(* reached flag. With FormReached a member records, before it votes, that  *)
(* it reached the vote, whether it formed or caught up. One that holds the *)
(* flag does not form: its log was lost and it catches up.                 *)
(*                                                                         *)
(* Under fsync on commit a crash or a power cut loses nothing a peer       *)
(* counted, so an unclean restart is not a fault here. FelixRaft.tla has   *)
(* the adapter's fsync rules and FelixRaftIdentity.tla the restores.       *)
(*                                                                         *)
(* A removed copy. The control plane tells a broker to delete a copy that  *)
(* left the target. It decides on the brokers' membership reports, not on  *)
(* what it believes is committed. A report names every copy in the         *)
(* broker's committed membership and in every membership entry appended    *)
(* after it, and counts only once every broker has acknowledged the       *)
(* current incarnation. The doom waits until some broker reports a committed       *)
(* membership, not joint, made from a target newer than the last one       *)
(* naming the copy, and every member of it reports no entry naming the     *)
(* copy. A learner or joint entry still in a log keeps the copy. An id     *)
(* told to delete is never placed again while the control plane remembers. *)
(* A restore from a backup raises the incarnation, and a leader takes no   *)
(* target from an incarnation older than one it has seen                   *)
(* (FelixRaftPlacementStaleWipeRewind.cfg,                                 *)
(* FelixRaftPlacementRewindSpare.cfg).                                     *)
(*                                                                         *)
(* Versions. A target's version is <<incarnation, counter>>. It is written *)
(* into a membership entry only when the entry's voters are that target's: *)
(* a joint entry towards it, the entry that leaves the joint one, and a    *)
(* stamp. A learner entry and the leader's growth step keep the version    *)
(* they had. In openraft the version travels in the membership entry's     *)
(* node map, as part of the Node value, and a stamp is `change_membership` *)
(* with `ChangeMembers::SetNodes`, one entry with the same voters, so the  *)
(* version and the voters it describes are written atomically.             *)
(*                                                                         *)
(* A leader the target leaves out grows to the target plus itself, then    *)
(* hands leadership to a caught-up voter of the target. A live majority of *)
(* the target can finish a move even when the voters the old and new sets  *)
(* share are down. Liveness is not checked here; the rule makes the move   *)
(* possible from every such state.                                         *)
(*                                                                         *)
(* Not modelled: an offset here is the entry's index and a wipe empties    *)
(* the commit index, so the offset a subscriber resumes from after its     *)
(* broker lost a directory is issue 2402's, not this module's.             *)
(*                                                                         *)
(* Checked:                                                                *)
(*                                                                         *)
(*   OneLeaderPerTerm   -- no term elects two members.                     *)
(*   LogMatching        -- two logs that agree on an entry's term agree on *)
(*                         everything up to it.                            *)
(*   LeaderCompleteness -- a leader holds every entry committed in an      *)
(*                         earlier term.                                   *)
(*   StateMachineSafety -- every broker's committed prefix is the one      *)
(*                         committed sequence.                             *)
(*   AckedSurvive       -- no member that could still win an election      *)
(*                         lacks an acknowledged record.                   *)
(*   AckedOnDisk        -- some directory holds every acknowledged record. *)
(*   OffsetNeverReused  -- no offset is delivered with two records, and no *)
(*                         record at two offsets.                          *)
(*   DeliveredAgree     -- what subscribers were given is what is          *)
(*                         committed at those offsets. A broker's          *)
(*                         subscribers get a record when the broker learns *)
(*                         it is committed.                                *)
(*   AckedHeldSurvive   -- AckedSurvive for the records some directory still*)
(*                         holds. Losing every copy is quorum loss, which no*)
(*                         first-start rule can see.                       *)
(*   CommitNeverLowers  -- no step lowers a broker's commit index, except  *)
(*                         one that empties its directory.                 *)
(*                                                                         *)
(* What a configuration's bounds leave unchecked: with no client write     *)
(* the Acked, Offset and Delivered checks have nothing to hold, and        *)
(* with one term LeaderCompleteness has no earlier term.                   *)
(* OffsetNeverReused needs two writes.                                     *)
(*                                                                         *)
(* An offset is the entry's index. Blank and membership entries hold an    *)
(* index that readers skip, so a jump is not checked here.                 *)
(*                                                                         *)
(* Each knob removes one rule:                                             *)
(*                                                                         *)
(*   SkipJoint      -- `change_membership` writes the target in one entry. *)
(*   NoWithhold     -- Rotate = FALSE only: a wiped member votes at once.  *)
(*   WithheldCounts -- Rotate = FALSE only: a leader counts the appends    *)
(*                     and heartbeats a member answers while its vote is   *)
(*                     withheld. The metadata group does this, and alone   *)
(*                     it loses a committed entry (issue 2365). With the   *)
(*                     rule on, three members are safe and five are not:   *)
(*                     the member can vote twice in the term it forgot     *)
(*                     (FelixRaftPlacementSameIdFive.cfg). Floor closes it.*)
(*   Floor          -- adds the rule the metadata group has: a withheld    *)
(*                     member answers a leader only once every other       *)
(*                     member has answered, with its term or with word     *)
(*                     that it is withheld too, and only a leader at or    *)
(*                     above the highest term given. Silence blocks, and   *)
(*                     so does a set of withheld members that leaves some  *)
(*                     majority holding this one without a member that     *)
(*                     reported a term: past the failure tolerance.        *)
(*                     Read FALSE as "this rule removed".                  *)
(*   FloorWaiver    -- Floor only: an operator may waive that block, and   *)
(*                     the member takes its floor from whoever answered.   *)
(*   FloorVotersOnly -- Floor only: the floor takes the terms of voting    *)
(*                     members alone, and a withheld member's term, the    *)
(*                     term of a leader it follows, is dropped. Under a    *)
(*                     waiver that loses an acked write (issue 2824,       *)
(*                     FelixRaftPlacementTwoWipesFloorVotersOnly.cfg).     *)
(*   AnswerAnyId    -- Rotate = TRUE only: a copy answers a request that   *)
(*                     names an older copy id of its broker.               *)
(*   DeleteOnTarget -- a copy is deleted as soon as the target drops it.   *)
(*   PlaceDoomed    -- the control plane may place a member id it told to  *)
(*                     delete.                                             *)
(*   FormMajority   -- Forming only: a member forms on a majority of empty *)
(*                     answers and skips a member that does not answer,    *)
(*                     which is what the metadata group did before issue   *)
(*                     2371.                                               *)
(*   FormAlias      -- Forming only: an answer is counted for the address  *)
(*                     it came from, not for the member that gave it. Two  *)
(*                     addresses can reach one member, so a member that    *)
(*                     does not answer is counted as empty on another      *)
(*                     member's answer, or on the asking member's own.     *)
(*   FormRecord = FALSE  -- Forming only: no mark and no records, a member *)
(*                     forms on the answers alone, which is what the       *)
(*                     metadata group did before issue 2374                *)
(*                     (FelixRaftPlacementFormEarlyWipeUnrecorded.cfg).    *)
(*   FormReached = FALSE -- FormRecord only: no reached flag, so a member  *)
(*                     whose log alone was lost forms again on its mark,   *)
(*                     which is what the metadata group did before issue   *)
(*                     2407 (FelixRaftPlacementFormLogWipeUnreached.cfg).  *)
(*   WaiverExcusesAnswer -- a waived member's answer is skipped too.       *)
(*   WaiverAnyNumber     -- a waiver may name a majority of the slots.     *)
(*   DoomOnCommitted     -- a doom reads the committed history instead of  *)
(*                          the reports, and a learner entry takes the     *)
(*                          target's version                               *)
(*                          (FelixRaftPlacementRewindSpareCommitted.cfg).  *)
(*   PlacedLeaders       -- a settled leader hands its leadership to any   *)
(*                          caught-up voter, as it does to the broker      *)
(*                          placement names (FelixRaftPlacementPlaced.cfg, *)
(*                          FelixRaftPlacementReachPlaced.cfg).            *)
(*                                                                         *)
(* A stale process. With Ghosts a whole wipe may leave the old process     *)
(* running beside its successor, in the spare slot GhostSlot: it keeps the *)
(* old log, term, vote and role, and speaks for the same member id. That   *)
(* is two histories under one id, and without IncCheck it loses a          *)
(* committed write (FelixRaftPlacementSameIdGhostUnchecked.cfg).           *)
(*                                                                         *)
(*   IncCheck = TRUE -- the metadata group's member incarnation (#2911).   *)
(*                      A wipe gives the directory a new incarnation, the  *)
(*                      copy number here. A request names the target's    *)
(*                      incarnation from the sender's membership and only  *)
(*                      that process answers it; a receiver refuses a      *)
(*                      sender older than the incarnation it records.      *)
(*                      The new process claims its slot from a leader at   *)
(*                      or above its floor, which writes one entry with    *)
(*                      the same voters and the slot's incarnation         *)
(*                      replaced (`ChangeMembers::SetNodes`), and keeps    *)
(*                      its progress for the slot, as openraft does. The   *)
(*                      claimant answers no leader until the leader has    *)
(*                      committed that entry. A deposed leader's entry may *)
(*                      be cut, and the claimant claims again.             *)
(*   ClaimCounts     -- IncCheck only: the claimant answers appends before *)
(*                      its claim is committed, so the entry can commit on *)
(*                      the claimant while a member that missed it still   *)
(*                      counts the old process                             *)
(*                      (FelixRaftPlacementSameIdGhostClaimCounts.cfg).    *)
(*   Unrecorded      -- IncCheck only: these first voters' slots record no *)
(*                      incarnation, as after a fresh start or in a group  *)
(*                      formed before incarnations. A request to such a    *)
(*                      slot names none, and a voting process records its *)
(*                      own in a slot that holds none (RecordInc). The     *)
(*                      claim into an empty slot retires nothing, and the  *)
(*                      receiver still refuses the older process           *)
(*                      (FelixRaftPlacementSameIdGhostUnrecorded.cfg).     *)
(*   RetiredOnly     -- IncCheck only: the receiver refuses only an        *)
(*                      incarnation its membership retired. A slot claimed *)
(*                      while it recorded none retires nothing, so the old *)
(*                      process is still answered                          *)
(*                      (FelixRaftPlacementSameIdGhostRetiredOnly.cfg).    *)
(*                                                                         *)
(* FelixRaftMembership.tla has the twins for a change before the last one  *)
(* is committed and for a learner that counts.                             *)
(*                                                                         *)
(* Abstracted: storage, snapshots, the fence, the lease. A message is one  *)
(* atomic step between two brokers, so a record is written or not asked    *)
(* for. A leader counts the answers it has, whatever became of the copies  *)
(* that gave them.                                                         *)
(* The read-index round is one step that reads every broker's term at      *)
(* once, which is stricter than a round of answers collected over time.    *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Brokers,
    Nobody,
    InitBrokers,
    MaxTerm,
    MaxWrites,
    MaxCalls,       \* membership entries a leader may propose (leaving a joint one is free)
    MaxTargets,     \* target changes the control plane may make
    MaxWipes,
    MinVoters,      \* the control plane never shrinks the target below this
    Rotate,
    Retain,         \* `change_membership(.., retain)`: removed voters stay as learners
    StaleTargets,   \* a leader may act on a target the control plane has replaced
    SkipJoint,
    NoWithhold,
    WithheldCounts,
    Floor,          \* a withheld member answers no leader below its peers' terms
    FloorWaiver,    \* an operator may lift the floor's block past the failure tolerance
    FloorVotersOnly, \* the floor ignores a withheld member's term
    AnswerAnyId,
    DeleteOnTarget,
    PlaceDoomed,
    Forming,        \* a member whose vote is withheld may form from its peers' answers
    FormRecord,     \* forming is mark, record, vote
    FormReached,    \* a member records that it reached the vote before it votes
    FirstBoot,      \* the group has not formed: every member starts with its vote withheld
    FormMajority,
    FormAlias,
    WaiverExcusesAnswer,
    WaiverAnyNumber,
    Waived,         \* brokers a `form-without` waiver names: their silence does not block
    Absent,         \* brokers that never start
    EarlyWipes,     \* a directory may be lost before the group has committed an entry
    Direct,         \* openraft 0.10: one entry when every old majority meets every new one
    NoBarrier,      \* a leader proposes a membership before its blank entry commits
    NoVersion,      \* a leader acts on a target older than the membership in its log
    NoStamp,        \* no entry is written for a newer target with the same voters
    SelfRemove,     \* a leader writes a membership, not joint, that leaves itself out
    DoomAnyVersion, \* a doom ignores the last target version that named the copy
    MaxRewinds,     \* control-plane restores from a backup
    RewindSameInc,  \* a restore keeps the incarnation
    NoIncAck,       \* targets and dooms go out before every broker has the incarnation
    DoomOnCommitted,\* a doom reads the committed history, not reports, and a learner entry takes the target's version
    PlacedLeaders,  \* a settled leader may hand its leadership to any caught-up voter, as placement asks
    LogWipes,       \* a wipe may take the log and vote alone, keeping the rest
    Ghosts,         \* a whole wipe may leave the old process running in GhostSlot
    GhostSlot,      \* the broker slot a stale process runs in, or Nobody
    IncCheck,       \* requests name the member incarnation, and a rejoin claims a new one
    ClaimCounts,    \* the claimant answers appends before its claim commits
    RetiredOnly,    \* a receiver refuses only a sender incarnation its membership retired
    Unrecorded      \* the first voters whose slot records no incarnation yet

ASSUME FirstBoot => Forming
ASSUME FormRecord => Forming
ASSUME FormReached => FormRecord
ASSUME LogWipes => Forming /\ ~Rotate
ASSUME Absent # {} => FirstBoot
ASSUME Waived \subseteq InitBrokers /\ Absent \subseteq InitBrokers
ASSUME Ghosts => ~Rotate /\ GhostSlot \in Brokers \ InitBrokers
ASSUME IncCheck => ~Rotate
ASSUME ClaimCounts => IncCheck
ASSUME RetiredOnly => IncCheck
ASSUME Unrecorded \subseteq InitBrokers /\ (Unrecorded # {} => IncCheck)

VARIABLES
    role,       \* "follower", "candidate" or "leader"
    term,
    votedFor,
    granted,    \* the member ids that voted for a candidate
    elected,    \* history: every <<term, member id>> that won an election
    log,
    commitIdx,
    match,      \* a leader's view of each member id's matching prefix
    committed,  \* history: the committed sequence, each entry with the term that committed it
    copy,       \* the copy id in the broker's directory
    hold,       \* 0: votes. 1: vote withheld. n + 2: withheld until index n is applied
    floor,      \* -1: not learned. Otherwise the lowest term a leader must be in to be answered while withheld
    mark,       \* the directory holds this member's own mark that it set out to form
    rec,        \* the members this directory records as having set out to form
    reached,    \* the directory records that this member reached the vote
    who,        \* the broker a process speaks for: itself, a stale process its old broker, or Nobody
    claimed,    \* IncCheck: a leader has committed the membership naming this incarnation
    target,     \* control plane: the member ids the group should have
    known,      \* control plane: the copy id each broker last reported
    past,       \* history: targets the control plane replaced
    doomed,     \* control plane: member ids told to delete their directory
    tver,       \* control plane: the target's counter, risen on every target write
    inc,        \* control plane: the restore incarnation
    named,      \* control plane: the last version of a target that named each id
    ack,        \* each broker's durably acknowledged incarnation
    told,       \* history: every <<member id, incarnation>> told to delete
    rep,        \* control plane: each broker's last membership report
    xfer,       \* the voter a leader is transferring leadership to
    delivered,  \* history: every <<offset, record>> given to a subscriber
    used        \* budgets spent

election == <<role, term, votedFor, granted, elected, xfer>>
raft == <<log, commitIdx, match, committed>>
ident == <<copy, hold, floor, mark, rec, reached, who, claimed>>
plane == <<target, known, past, doomed, tver, inc, named, ack, told, rep>>
vars == <<election, raft, ident, plane, delivered, used>>

\* The spare broker is told apart from the first voters, so only those
\* permute, and not the ones a configuration names.
Symm == Permutations(InitBrokers \ (Waived \cup Absent \cup
                                    (IF Unrecorded = InitBrokers THEN {} ELSE Unrecorded)))

MaxCopy == MaxWipes + MaxTargets
Ids == Brokers \X (0..MaxCopy)
\* A constant, so TLC builds it once: under LiveView a row nothing reads is
\* never fingerprinted, and TLC cannot write an unevaluated one to its queue.
NoMatch == [m \in Ids |-> 0]

Min(a, b) == IF a <= b THEN a ELSE b
Max(a, b) == IF a >= b THEN a ELSE b
MaxOf(S) == CHOOSE x \in S : \A y \in S : y <= x

Me(s) == <<who[s], copy[s]>>
BrokersOf(S) == {m[1] : m \in S}

\* A version is <<incarnation, counter>>, compared in that order.
V0 == <<0, 0>>
VerGe(a, b) == a[1] > b[1] \/ (a[1] = b[1] /\ a[2] >= b[2])
VerGt(a, b) == VerGe(a, b) /\ a # b

\* unrec: IncCheck, the brokers whose slot records no incarnation. A request
\* to one names no target incarnation, so any process of the broker answers.
NoCfg == [old |-> {}, new |-> {}, learners |-> {}, ver |-> V0, unrec |-> {}]
\* No membership report yet.
NoRep == [clear |-> {}, ev |-> {}, mem |-> {}]
InitCfg == [old |-> InitBrokers \X {0}, new |-> InitBrokers \X {0}, learners |-> {}, ver |-> V0,
            unrec |-> Unrecorded]
Blank(t) == [term |-> t, kind |-> "blank", val |-> 0, cfg |-> NoCfg]
Record(t, v) == [term |-> t, kind |-> "record", val |-> v, cfg |-> NoCfg]
Member(t, c) == [term |-> t, kind |-> "member", val |-> 0, cfg |-> c]

LastIdx(s) == Len(log[s])
LastTerm(s) == IF log[s] = <<>> THEN 0 ELSE log[s][Len(log[s])].term
MemberIdxs(s) == {i \in 1..Len(log[s]) : log[s][i].kind = "member"}
LastMember(s) == IF MemberIdxs(s) = {} THEN 0 ELSE MaxOf(MemberIdxs(s))
\* The latest membership in the broker's own log, committed or not.
Cfg(s) == IF LastMember(s) = 0 THEN InitCfg ELSE log[s][LastMember(s)].cfg

Joint(c) == c.old # c.new
Voters(c) == c.old \cup c.new
Members(c) == Voters(c) \cup c.learners
Majority(Q, V) == 2 * Cardinality(Q \cap V) > Cardinality(V)
Quorum(Q, c) == Majority(Q, c.old) /\ Majority(Q, c.new)

\* Broker s answers a request sent to member id m.
Is(s, m) == m[1] = who[s] /\ (m[2] = copy[s] \/ (AnswerAnyId /\ m[2] <= copy[s]))

\* Broker s answers a request sent to m by a sender holding membership c:
\* with IncCheck, a slot c records no incarnation for names none.
Answers(s, m, c) == Is(s, m) \/ (IncCheck /\ m[1] = who[s] /\ m[1] \in c.unrec)

\* IncCheck: incarnation m[2] of broker m[1] was recorded in a membership
\* s holds or held.
EverRecorded(s, m) ==
    \/ m \in Members(InitCfg) /\ m[1] \notin InitCfg.unrec
    \/ \E k \in MemberIdxs(s) : m \in Members(log[s][k].cfg) /\ m[1] \notin log[s][k].cfg.unrec

\* IncCheck: s refuses what m sends. Its membership records a newer
\* incarnation for m's broker: copy numbers stand for the slot's claim
\* count, which the sender names. An older one is a claim s has not applied
\* yet, and is served. With RetiredOnly, s refuses only an incarnation its
\* membership once recorded: a slot claimed while it recorded nothing
\* retires nothing (FelixRaftPlacementSameIdGhostRetiredOnly.cfg).
Retired(s, m) ==
    /\ IncCheck
    /\ m[1] \notin Cfg(s).unrec
    /\ \E k \in 0..MaxCopy : k > m[2] /\ <<m[1], k>> \in Members(Cfg(s))
    /\ ~RetiredOnly \/ EverRecorded(s, m)

UpToDate(c, s) ==
    \/ LastTerm(c) > LastTerm(s)
    \/ LastTerm(c) = LastTerm(s) /\ LastIdx(c) >= LastIdx(s)

\* A subscriber of a broker is given each record as the broker learns it is
\* committed: the records of log l up to index n.
Given(l, n) ==
    delivered \cup {<<k, l[k].val>> : k \in {q \in 1..n : l[q].kind = "record"}}

\* Every broker has durably acknowledged the control plane's incarnation.
AllAcked == NoIncAck \/ \A s \in Brokers : ack[s] = inc

\* The current target with its version. It reaches the brokers only once
\* every broker has acknowledged the incarnation.
Cur == [set |-> target, ver |-> <<inc, tver>>]
Targets == (IF StaleTargets THEN past ELSE {}) \cup (IF AllAcked THEN {Cur} ELSE {})

\* The highest incarnation a broker has seen: acknowledged, or in a
\* membership in its log.
LogIncs(s) == {log[s][k].cfg.ver[1] : k \in MemberIdxs(s)}
Seen(s) == Max(ack[s], IF LogIncs(s) = {} THEN 0 ELSE MaxOf(LogIncs(s)))

\* A leader acts on a target no older than the membership it holds, and
\* not from an incarnation older than one it has seen.
VerOK(i, T) ==
    \/ NoVersion
    \/ VerGe(T.ver, Cfg(i).ver) /\ T.ver[1] >= Seen(i)

\* Leaders in S stop leading, and any transfer they started ends.
Deposed(S) ==
    /\ role' = [s \in Brokers |-> IF s \in S THEN "follower" ELSE role[s]]
    /\ xfer' = [s \in Brokers |-> IF s \in S THEN Nobody ELSE xfer[s]]

Init ==
    /\ role = [s \in Brokers |-> "follower"]
    /\ term = [s \in Brokers |-> 0]
    /\ votedFor = [s \in Brokers |-> Nobody]
    /\ granted = [s \in Brokers |-> {}]
    /\ elected = {}
    /\ log = [s \in Brokers |-> <<>>]
    /\ commitIdx = [s \in Brokers |-> 0]
    /\ match = [s \in Brokers |-> NoMatch]
    /\ committed = <<>>
    /\ copy = [s \in Brokers |-> 0]
    /\ hold = [s \in Brokers |-> IF FirstBoot THEN 1 ELSE 0]
    /\ floor = [s \in Brokers |-> -1]
    /\ mark = [s \in Brokers |-> FormRecord /\ ~FirstBoot /\ s \in InitBrokers]
    /\ rec = [s \in Brokers |->
                IF FormRecord /\ ~FirstBoot /\ s \in InitBrokers THEN InitBrokers \ {s} ELSE {}]
    /\ reached = [s \in Brokers |-> FormReached /\ ~FirstBoot /\ s \in InitBrokers]
    /\ who = [s \in Brokers |-> IF s = GhostSlot THEN Nobody ELSE s]
    /\ claimed = [s \in Brokers |-> TRUE]
    /\ target = InitBrokers \X {0}
    /\ known = [s \in Brokers |-> 0]
    /\ past = {}
    /\ doomed = {}
    /\ tver = 0
    /\ inc = 0
    /\ named = [m \in Ids |-> V0]
    /\ ack = [s \in Brokers |-> 0]
    /\ told = {}
    /\ rep = [s \in Brokers |-> NoRep]
    /\ xfer = [s \in Brokers |-> Nobody]
    /\ delivered = {}
    /\ used = [writes |-> 0, calls |-> 0, targets |-> 0, wipes |-> 0, wiped |-> Nobody,
               deleted |-> FALSE, rewinds |-> 0, early |-> FALSE, logOnly |-> FALSE]

----------------------------------------------------------------------------
\* Raft.

\* Only a voter of the configuration it holds campaigns, and not while its
\* vote is withheld.
Campaign(c) ==
    /\ role[c] # "leader"
    /\ Me(c) \in Voters(Cfg(c))
    /\ hold[c] = 0
    /\ term[c] < MaxTerm
    /\ term' = [term EXCEPT ![c] = @ + 1]
    /\ votedFor' = [votedFor EXCEPT ![c] = c]
    /\ role' = [role EXCEPT ![c] = "candidate"]
    /\ granted' = [granted EXCEPT ![c] = {Me(c)}]
    /\ UNCHANGED <<elected, xfer, raft, ident, plane, delivered, used>>

\* The candidate asks the voters of its own configuration, by member id.
GrantVote(s, c) ==
    /\ s # c
    /\ role[c] = "candidate"
    /\ hold[s] = 0
    /\ term[s] < term[c]
    /\ UpToDate(c, s)
    /\ ~Retired(s, Me(c))
    /\ \E m \in Voters(Cfg(c)) :
        /\ Answers(s, m, Cfg(c))
        /\ granted' = [granted EXCEPT ![c] = @ \cup {m}, ![s] = {}]
    /\ term' = [term EXCEPT ![s] = term[c]]
    /\ votedFor' = [votedFor EXCEPT ![s] = c]
    /\ Deposed({s})
    /\ UNCHANGED <<elected, raft, ident, plane, delivered, used>>

BecomeLeader(c) ==
    /\ role[c] = "candidate"
    /\ Quorum(granted[c], Cfg(c))
    /\ role' = [role EXCEPT ![c] = "leader"]
    /\ elected' = elected \cup {<<term[c], Me(c), c>>}
    /\ log' = [log EXCEPT ![c] = Append(@, Blank(term[c]))]
    /\ match' = [match EXCEPT ![c] = NoMatch]
    /\ UNCHANGED <<term, votedFor, granted, xfer, commitIdx, committed, ident, plane, delivered, used>>

\* Whether j answers leader i. With Floor, a member whose vote is withheld
\* answers only a leader at or above the floor it learned.
\* With IncCheck the receiver also refuses a leader its membership retired,
\* and a claimant answers nothing until its claim is committed.
Serves(i, j) ==
    /\ ~Floor \/ hold[j] = 0 \/ (floor[j] >= 0 /\ term[i] >= floor[j])
    /\ ~Retired(j, Me(i))
    /\ claimed[j] \/ ClaimCounts

\* A heartbeat: the receiver adopts the leader's term. A member whose vote
\* is withheld still follows.
Heartbeat(i, j) ==
    /\ i # j
    /\ role[i] = "leader"
    /\ Serves(i, j)
    /\ term[j] < term[i]
    /\ \E m \in Members(Cfg(i)) : Answers(j, m, Cfg(i))
    /\ term' = [term EXCEPT ![j] = term[i]]
    /\ votedFor' = [votedFor EXCEPT ![j] = i]
    /\ granted' = [granted EXCEPT ![j] = {}]
    /\ Deposed({j})
    /\ UNCHANGED <<elected, raft, ident, plane, delivered, used>>

\* The membership before the latest one in the broker's log.
PrevCfg(s) ==
    LET before == {k \in MemberIdxs(s) : k < LastMember(s)}
    IN IF before = {} THEN InitCfg ELSE log[s][MaxOf(before)].cfg

\* AppendEntries with one entry after the highest index the two logs agree
\* on, to a voter or a learner of the leader's configuration, by member id.
\*
\* With IncCheck a replication stream built under the previous membership
\* may still send entries up to the latest membership entry, addressed as
\* that membership addressed them: openraft rebuilds its streams once the
\* entry is in the log, and drops the old stream's answers. Only a receiver
\* the latest membership does not address takes that path here, such as the
\* old process of a slot the entry claimed. Any other receiver would get
\* the same entry from the new stream; the old stream differs only in the
\* answer it drops, and this spec never loses an answer anywhere else: a
\* lost answer only leaves the leader counting less, and no invariant reads
\* what it counts.
Replicate(i, j) ==
    /\ i # j
    /\ role[i] = "leader"
    /\ Serves(i, j)
    /\ term[j] <= term[i]
    /\ LET c == Cfg(i)
           p == MaxOf({q \in 0..Min(LastIdx(i), LastIdx(j)) :
                        q = 0 \/ log[i][q].term = log[j][q].term})
       IN /\ p < LastIdx(i)
          /\ \/ \E m \in Members(c) :
                  /\ Answers(j, m, c)
                  /\ match' = [match EXCEPT ![i][m] =
                                IF hold[j] # 0 /\ ~WithheldCounts THEN 0 ELSE p + 1]
             \/ /\ IncCheck
                /\ p + 1 <= LastMember(i)
                /\ \A m \in Members(c) : ~Answers(j, m, c)
                /\ \E m \in Members(PrevCfg(i)) : Answers(j, m, PrevCfg(i))
                /\ UNCHANGED match
          /\ log' = [log EXCEPT ![j] = Append(SubSeq(@, 1, p), log[i][p + 1])]
          /\ commitIdx' = [commitIdx EXCEPT ![j] = Max(Min(@, p), Min(commitIdx[i], p + 1))]
          /\ delivered' = Given(log'[j], commitIdx'[j])
    /\ term' = [term EXCEPT ![j] = term[i]]
    /\ votedFor' = [votedFor EXCEPT ![j] = IF term[j] < term[i] THEN i ELSE @]
    /\ granted' = [granted EXCEPT ![j] = {}]
    /\ Deposed({j})
    /\ UNCHANGED <<elected, committed, ident, plane, used>>

\* The leader counts copies under the latest configuration in its log, and
\* only for an entry of its own term.
AdvanceCommit(i) ==
    /\ role[i] = "leader"
    /\ LET can == {n \in (commitIdx[i] + 1)..LastIdx(i) :
                    /\ log[i][n].term = term[i]
                    /\ Quorum({Me(i)} \cup {m \in Ids : match[i][m] >= n}, Cfg(i))}
       IN /\ can # {}
          /\ LET n == MaxOf(can)
                 have == Len(committed)
             IN /\ commitIdx' = [commitIdx EXCEPT ![i] = n]
                /\ committed' =
                    IF have >= n THEN committed
                    ELSE committed \o [k \in 1..(n - have) |->
                                        [e |-> log[i][have + k], by |-> term[i]]]
                /\ delivered' = Given(log[i], n)
    /\ UNCHANGED <<election, log, match, ident, plane, used>>

\* The follower learns the commit index for the prefix it shares with the
\* leader.
LearnCommit(i, j) ==
    /\ i # j
    /\ role[i] = "leader"
    /\ term[j] = term[i]
    /\ \E m \in Members(Cfg(i)) :
        /\ Answers(j, m, Cfg(i))
        /\ LET n == Min(commitIdx[i], match[i][m])
           IN /\ commitIdx[j] < n
              /\ n <= LastIdx(j)
              /\ log[j][n].term = log[i][n].term
              /\ commitIdx' = [commitIdx EXCEPT ![j] = n]
              /\ delivered' = Given(log[j], n)
    /\ UNCHANGED <<election, log, match, committed, ident, plane, used>>

\* A member that votes again and is already level has nothing to be sent,
\* so the leader learns where it stands from a heartbeat's answer.
Probe(i, j) ==
    /\ i # j
    /\ role[i] = "leader"
    /\ term[j] = term[i]
    /\ hold[j] = 0
    /\ LastIdx(j) > 0
    /\ LastIdx(j) <= LastIdx(i)
    /\ log[j][LastIdx(j)].term = log[i][LastIdx(j)].term
    /\ \E m \in Members(Cfg(i)) :
        /\ Answers(j, m, Cfg(i))
        /\ match[i][m] < LastIdx(j)
        /\ match' = [match EXCEPT ![i][m] = LastIdx(j)]
    /\ UNCHANGED <<election, log, commitIdx, committed, ident, plane, delivered, used>>

AppendRecord(i) ==
    /\ role[i] = "leader"
    /\ xfer[i] = Nobody
    /\ used.writes < MaxWrites
    /\ log' = [log EXCEPT ![i] = Append(@, Record(term[i], used.writes + 1))]
    /\ used' = [used EXCEPT !.writes = @ + 1]
    /\ UNCHANGED <<election, commitIdx, match, committed, ident, plane, delivered>>

----------------------------------------------------------------------------
\* The leader follows the target.

\* The leader has committed an entry of its own term: its blank entry.
\* openraft refuses a membership change until then.
OwnCommitted(i) == \E k \in 1..commitIdx[i] : log[i][k].term = term[i]

\* openraft refuses a membership entry while the last one is uncommitted.
Settled(i) ==
    /\ role[i] = "leader"
    /\ commitIdx[i] >= LastMember(i)
    /\ ~Joint(Cfg(i))
    /\ NoBarrier \/ OwnCommitted(i)

Propose(i, c) ==
    /\ xfer[i] = Nobody
    /\ used.calls < MaxCalls
    /\ log' = [log EXCEPT ![i] = Append(@, Member(term[i], c))]
    /\ used' = [used EXCEPT !.calls = @ + 1]
    /\ UNCHANGED <<election, commitIdx, match, committed, ident, plane, delivered>>

\* Every majority of A meets every majority of B.
Intersects(A, B) ==
    \A Q1 \in SUBSET A : \A Q2 \in SUBSET B :
        (Majority(Q1, A) /\ Majority(Q2, B)) => Q1 \cap Q2 # {}

\* The membership `change_membership` writes from c towards the voters S,
\* made from a target of version v.
Toward(c, S, v) ==
    [old |-> IF SkipJoint \/ (Direct /\ Intersects(c.new, S)) THEN S ELSE c.new,
     new |-> S,
     learners |-> (c.learners \ S) \cup (IF Retain THEN c.new \ S ELSE {}),
     ver |-> v,
     unrec |-> c.unrec]

\* `add_learner` for a member the target names and the membership lacks.
CanLearn(i, T) == \E m \in T.set : m \notin Members(Cfg(i))

AddLearner(i, m) ==
    /\ Settled(i)
    /\ m \notin Members(Cfg(i))
    /\ \E T \in Targets :
        /\ m \in T.set
        /\ VerOK(i, T)
        /\ Propose(i, [Cfg(i) EXCEPT !.learners = @ \cup {m},
                                      !.ver = IF DoomOnCommitted THEN T.ver ELSE @])

\* `change_membership` with the whole target. Every new voter is already a
\* learner, which openraft requires. A leader never writes a membership that
\* leaves itself out: it transfers first.
Change(i, T) ==
    /\ Settled(i)
    /\ T \in Targets
    /\ VerOK(i, T)
    /\ T.set # Cfg(i).new
    /\ T.set \subseteq Members(Cfg(i))
    /\ SelfRemove \/ Me(i) \in T.set
    /\ Propose(i, Toward(Cfg(i), T.set, T.ver))

\* The target leaves the leader out, so the leader first grows to the target
\* plus itself, then transfers to a voter of the target. Growing first means
\* a live majority of the target can finish the move when the voters the
\* old and new sets share are down. Only a membership whose voters are the
\* target's carries its version, so this one keeps the old version.
GrowSelf(i, T) ==
    /\ Settled(i)
    /\ T \in Targets
    /\ VerOK(i, T)
    /\ Me(i) \notin T.set
    /\ T.set \cup {Me(i)} # Cfg(i).new
    /\ T.set \subseteq Members(Cfg(i))
    /\ Propose(i, Toward(Cfg(i), T.set \cup {Me(i)}, Cfg(i).ver))

\* The stamp: a newer target with the same voters is written as
\* the same membership at the new version, without learners it dropped.
CanStamp(i, T) ==
    /\ ~NoStamp
    /\ VerOK(i, T)
    /\ T.set = Cfg(i).new
    /\ VerGt(T.ver, Cfg(i).ver)

Stamp(i, T) ==
    /\ Settled(i)
    /\ T \in Targets
    /\ CanStamp(i, T)
    /\ Propose(i, [Cfg(i) EXCEPT !.learners = @ \cap T.set, !.ver = T.ver])

\* openraft leaves the joint configuration once its entry is committed. A
\* new leader that finds one does the same, after its barrier, and only if
\* it is in the new set; otherwise it transfers.
LeaveJoint(i) ==
    /\ role[i] = "leader"
    /\ xfer[i] = Nobody
    /\ Joint(Cfg(i))
    /\ commitIdx[i] >= LastMember(i)
    /\ NoBarrier \/ OwnCommitted(i)
    /\ SelfRemove \/ Me(i) \in Cfg(i).new
    /\ log' = [log EXCEPT ![i] = Append(@, Member(term[i], [Cfg(i) EXCEPT !.old = Cfg(i).new]))]
    /\ UNCHANGED <<election, commitIdx, match, committed, ident, plane, delivered, used>>

\* `transfer_leader` to a caught-up voter j: from a joint membership that
\* leaves the leader out, to a voter of its new set; from a settled one, to
\* a voter of both it and a target that leaves the leader out. With
\* PlacedLeaders, also from a settled one with an entry of its term
\* committed, to any voter: the hand-over to the broker placement names,
\* whose rule the model leaves free. Writes and membership calls stop until
\* the transfer ends.
Transfer(i, j) ==
    /\ i # j
    /\ role[i] = "leader"
    /\ xfer[i] = Nobody
    /\ match[i][Me(j)] = LastIdx(i)
    /\ \/ /\ Joint(Cfg(i))
          /\ commitIdx[i] >= LastMember(i)
          /\ Me(i) \notin Cfg(i).new
          /\ Me(j) \in Cfg(i).new
       \/ /\ Settled(i)
          /\ \E T \in Targets :
                /\ VerOK(i, T)
                /\ Me(i) \notin T.set
                /\ Me(j) \in Cfg(i).new \cap T.set
       \/ /\ PlacedLeaders
          /\ Settled(i)
          /\ OwnCommitted(i)
          /\ Me(j) \in Cfg(i).new
    /\ xfer' = [xfer EXCEPT ![i] = j]
    /\ UNCHANGED <<role, term, votedFor, granted, elected, raft, ident, plane, delivered, used>>

\* The successor has not taken over within an election timeout: the leader
\* steps down, and may campaign and win again.
XferExpire(i) ==
    /\ role[i] = "leader"
    /\ xfer[i] # Nobody
    /\ Deposed({i})
    /\ UNCHANGED <<term, votedFor, granted, elected, raft, ident, plane, delivered, used>>

\* A leader outside the committed new set stops leading. Without SelfRemove
\* no leader writes such a set, so this fires only in the SelfRemove twins.
StepDown(s) ==
    /\ Settled(s)
    /\ Me(s) \notin Voters(Cfg(s))
    /\ Deposed({s})
    /\ UNCHANGED <<term, votedFor, granted, elected, raft, ident, plane, delivered, used>>

----------------------------------------------------------------------------
\* The control plane.

\* A target write: the counter rises, and the replaced target stays
\* deliverable when leaders may act on old targets. Nothing goes out before
\* every broker has acknowledged the incarnation.
Retarget(T) ==
    /\ used.targets < MaxTargets
    /\ AllAcked
    /\ target' = T
    /\ tver' = tver + 1
    /\ named' = [m \in Ids |-> IF m \in T THEN <<inc, tver + 1>> ELSE named[m]]
    /\ past' = IF StaleTargets THEN past \cup {Cur} ELSE past
    /\ rep' = [t \in Brokers |-> NoRep]
    /\ used' = [used EXCEPT !.targets = @ + 1]
    /\ UNCHANGED <<election, raft, ident, known, doomed, inc, ack, told, delivered>>

\* A move, a drain or a replaced node: seat x goes to broker y. An id the
\* control plane told to delete is never placed again while it remembers.
CpMove(x, y) ==
    /\ x \in target
    /\ y \notin BrokersOf(target)
    /\ PlaceDoomed \/ <<y, known[y]>> \notin doomed
    /\ Retarget((target \ {x}) \cup {<<y, known[y]>>})

\* A node removed with nowhere to put its seat.
CpRemove(x) ==
    /\ x \in target
    /\ Cardinality(target) > MinVoters
    /\ Retarget(target \ {x})

\* A broker reports the copy id it holds. A seat on it follows the id, which
\* is a target write.
CpReport(s) ==
    /\ Rotate
    /\ known[s] # copy[s]
    /\ s \notin BrokersOf(target) \/ AllAcked
    /\ known' = [known EXCEPT ![s] = copy[s]]
    /\ IF s \in BrokersOf(target)
       THEN LET T == {m \in target : m[1] # s} \cup {Me(s)}
            IN /\ target' = T
               /\ tver' = tver + 1
               /\ named' = [m \in Ids |-> IF m \in T THEN <<inc, tver + 1>> ELSE named[m]]
               /\ past' = IF StaleTargets THEN past \cup {Cur} ELSE past
               /\ rep' = [t \in Brokers |-> NoRep]
       ELSE UNCHANGED <<target, tver, named, past, rep>>
    /\ UNCHANGED <<election, raft, ident, doomed, inc, ack, told, delivered, used>>

CommittedCfgs == {k \in 1..Len(committed) : committed[k].e.kind = "member"}
LastCommittedCfg ==
    IF CommittedCfgs = {} THEN InitCfg ELSE committed[MaxOf(CommittedCfgs)].e.cfg

\* A broker's membership report. The control plane dooms on these, never on
\* what it believes is committed. A report names every member id in the
\* broker's committed membership and in every membership entry appended
\* after it, committed or not, and gives the committed membership's version
\* when that membership is not joint. A broker reports only once every
\* broker has acknowledged the current incarnation, and a target write or a
\* restore throws away the reports the control plane has.
\* The committed membership is the last one at or below the broker's own
\* commit index. The implementation must report that one, not openraft's
\* `MembershipState::committed`, which may run ahead of the commit index,
\* nor the `membership_config` metric, the effective one alone. No
\* configuration yet pins either alternative (issue 2506).
ComIdx(t) ==
    LET ks == {k \in MemberIdxs(t) : k <= commitIdx[t]}
    IN IF ks = {} THEN 0 ELSE MaxOf(ks)
ComCfg(t) == IF ComIdx(t) = 0 THEN InitCfg ELSE log[t][ComIdx(t)].cfg
\* Copies the control plane is waiting to delete.
Cands == {Me(s) : s \in {b \in Brokers : Me(b) \notin target /\ Me(b) \notin doomed /\ LastIdx(b) > 0}}
Names(t) ==
    IF LastIdx(t) = 0 THEN {}
    ELSE Members(ComCfg(t)) \cup
         UNION {Members(log[t][k].cfg) : k \in {q \in MemberIdxs(t) : q > ComIdx(t)}}
\* What a report says about the copies waiting to be deleted: those no entry
\* names (clear), those the committed membership is evidence for (ev), and
\* the members of that membership, who must report too (mem).
Snap(t) ==
    LET ev == IF LastIdx(t) = 0 \/ Joint(ComCfg(t)) THEN {}
              ELSE {m \in Cands : m \notin Members(ComCfg(t))
                                  /\ (DoomAnyVersion \/ VerGt(ComCfg(t).ver, named[m]))}
    IN [clear |-> {m \in Cands : m \notin Names(t)},
        ev |-> ev,
        mem |-> IF ev = {} THEN {} ELSE BrokersOf(Names(t))]

\* The control plane asks for reports while it has a dropped copy to delete.
Report(t) ==
    /\ AllAcked
    /\ Cands # {}
    /\ rep[t] # Snap(t)
    /\ rep' = [rep EXCEPT ![t] = Snap(t)]
    /\ UNCHANGED <<election, raft, ident, target, known, past, doomed, tver, inc, named, ack,
                   told, delivered, used>>

\* When the control plane may tell s to delete its copy: the target dropped
\* it, and some broker reports a committed membership that is not joint,
\* has no place for it, and was made from a target newer than the last one
\* naming it. Every member of that membership has reported in the current
\* incarnation, and none names the copy anywhere in its log past what it
\* has committed. A copy still in an appended learner or joint entry is not
\* doomed. Brokers that membership left out are not asked: they cannot win
\* an election against it.
DoomGuard(s) ==
    /\ Me(s) \notin target
    /\ LastIdx(s) > 0
    /\ AllAcked
    /\ \/ DeleteOnTarget
       \/ /\ DoomOnCommitted
          /\ ~Joint(LastCommittedCfg)
          /\ Me(s) \notin Voters(LastCommittedCfg)
          /\ DoomAnyVersion \/ VerGt(LastCommittedCfg.ver, named[Me(s)])
       \/ /\ ~DoomOnCommitted
          /\ \E t0 \in Brokers \ {s} :
                /\ Me(s) \in rep[t0].ev
                /\ \A t \in (rep[t0].mem \cup {t0}) \ {s} : Me(s) \in rep[t].clear
\* The control plane tells a broker to delete a copy the target dropped. The
\* word carries the incarnation it was given in.
CpDoom(s) ==
    /\ ~IncCheck
    /\ Me(s) \notin doomed
    /\ DoomGuard(s)
    /\ doomed' = doomed \cup {Me(s)}
    /\ told' = told \cup {<<Me(s), inc>>}
    /\ UNCHANGED <<election, raft, ident, target, known, past, tver, inc, named, ack, rep,
                   delivered, used>>

\* The control plane's metadata is restored from a backup taken before any
\* target change: the first target, nothing doomed. Targets already sent
\* may still arrive. The restore raises the incarnation.
CpRewind ==
    /\ used.rewinds < MaxRewinds
    /\ target' = InitBrokers \X {0}
    /\ tver' = 0
    /\ inc' = IF RewindSameInc THEN inc ELSE inc + 1
    /\ named' = [m \in Ids |-> IF m \in InitBrokers \X {0} THEN <<inc', 0>> ELSE V0]
    /\ doomed' = {}
    /\ rep' = [t \in Brokers |-> NoRep]
    /\ past' = IF StaleTargets THEN past \cup {Cur} ELSE past
    /\ used' = [used EXCEPT !.rewinds = @ + 1]
    /\ UNCHANGED <<election, raft, ident, known, ack, told, delivered>>

\* A broker durably acknowledges the incarnation.
AckInc(s) ==
    /\ ack[s] < inc
    /\ ack' = [ack EXCEPT ![s] = inc]
    /\ UNCHANGED <<election, raft, ident, target, known, past, doomed, tver, inc, named, told,
                   rep, delivered, used>>

----------------------------------------------------------------------------
\* Losing a directory.

\* s's value set to v, and the stale process g, if any, given s's old one.
Moved(f, s, g, v) == [x \in DOMAIN f |-> IF x = s THEN v ELSE IF x = g THEN f[s] ELSE f[x]]

\* whole: the directory goes. Otherwise only the log and the vote in it.
\* g: Nobody, or the slot where the old process keeps running.
Emptied(s, whole, g) ==
    /\ log' = Moved(log, s, g, <<>>)
    /\ commitIdx' = Moved(commitIdx, s, g, 0)
    /\ term' = Moved(term, s, g, 0)
    /\ votedFor' = Moved(votedFor, s, g, Nobody)
    /\ granted' = Moved(granted, s, g, {})
    /\ role' = Moved(role, s, g, "follower")
    /\ xfer' = Moved(xfer, s, g, Nobody)
    /\ match' = Moved(match, s, g, match[s])
    /\ copy' = Moved(copy, s, g, IF Rotate \/ IncCheck THEN copy[s] + 1 ELSE copy[s])
    /\ hold' = Moved(hold, s, g, IF Rotate \/ NoWithhold THEN 0 ELSE 1)
    /\ floor' = Moved(floor, s, g, -1)
    /\ mark' = Moved(mark, s, g, mark[s] /\ ~whole)
    /\ rec' = Moved(rec, s, g, IF whole THEN {} ELSE rec[s])
    /\ reached' = Moved(reached, s, g, reached[s] /\ ~whole)
    /\ who' = Moved(who, s, g, s)
    /\ claimed' = Moved(claimed, s, g, ~IncCheck)
    /\ UNCHANGED <<elected, committed, delivered>>

Wipe(s, whole) ==
    /\ used.wipes < MaxWipes
    /\ EarlyWipes \/ committed # <<>>
    /\ whole \/ LogWipes
    /\ who[s] = s
    /\ \E g \in {Nobody} \cup (IF Ghosts /\ whole /\ who[GhostSlot] = Nobody THEN {GhostSlot} ELSE {}) :
        Emptied(s, whole, g)
    /\ used' = [used EXCEPT !.wipes = @ + 1, !.wiped = s,
                             !.early = @ \/ (Forming /\ committed = <<>>),
                             !.logOnly = ~whole]
    /\ UNCHANGED plane

\* A delete is void below the highest incarnation the broker has seen.
Delete(s) ==
    /\ \E k \in 0..MaxRewinds : <<Me(s), k>> \in told /\ k >= Seen(s)
    /\ LastIdx(s) > 0 \/ term[s] > 0
    /\ Emptied(s, TRUE, Nobody)
    /\ used' = [used EXCEPT !.deleted = TRUE]
    /\ UNCHANGED plane

\* The leader confirmed its leadership with a quorum in its term.
Confirmed(i) ==
    /\ role[i] = "leader"
    /\ Quorum({Me(j) : j \in {b \in Brokers :
                    term[b] = term[i] /\ (b = i \/ hold[b] = 0 \/ WithheldCounts)}}, Cfg(i))

\* `catch-up-target`: the leader's last log index, after a read-index round.
AskTarget(s, i) ==
    /\ hold[s] = 1
    /\ s # i
    /\ Confirmed(i)
    /\ hold' = [hold EXCEPT ![s] = LastIdx(i) + 2]
    /\ UNCHANGED <<election, raft, copy, floor, mark, rec, reached, who, claimed, plane, delivered,
                   used>>

\* Every majority holding s holds a member that holds its vote, so the
\* terms s promised are held by someone that reports one.
FloorProven(s) == ~Majority({t \in InitBrokers : hold[t] # 0} \cup {s}, InitBrokers)

\* A withheld member asks every other member for its term. Each must
\* answer. The floor is the highest term any of them gives, a withheld
\* member's included: its term is that of a leader it follows. Only voting
\* members count toward FloorProven. Past the failure tolerance it blocks
\* until a withheld member votes again, or an operator waives it.
LearnFloor(s) ==
    /\ Floor
    /\ hold[s] # 0
    /\ floor[s] = -1
    /\ \A k \in InitBrokers \ {s} : k \notin Absent
    /\ FloorProven(s) \/ FloorWaiver
    /\ floor' = [floor EXCEPT ![s] =
                    MaxOf({0} \cup {term[k] : k \in {t \in InitBrokers \ {s} :
                                                    hold[t] = 0 \/ ~FloorVotersOnly}})]
    /\ UNCHANGED <<election, raft, copy, hold, mark, rec, reached, who, claimed, plane, delivered,
                   used>>

\* The member votes again once it has applied that far, with the reached
\* flag written first.
VoteAgain(s) ==
    /\ hold[s] >= 2
    /\ commitIdx[s] >= hold[s] - 2
    /\ ~IncCheck \/ (claimed[s] /\ Me(s) \in Voters(ComCfg(s)))
    /\ hold' = [hold EXCEPT ![s] = 0]
    /\ reached' = [reached EXCEPT ![s] = @ \/ FormReached]
    /\ UNCHANGED <<election, raft, copy, floor, mark, rec, who, claimed, plane, delivered, used>>

\* IncCheck: the new process claims its slot from leader i, at or above its
\* floor. The leader writes one entry with the same voters and the slot's
\* incarnation replaced, and its progress for the slot carries over to the
\* new incarnation, as openraft keeps progress by node id. The leader
\* refuses a claim that is not newer than the incarnation it holds, and one
\* for its own slot.
Swap(S, old, new) == IF old \in S THEN (S \ {old}) \cup {new} ELSE S

Claim(s, i) ==
    /\ IncCheck
    /\ s # i
    /\ who[s] = s
    /\ who[i] # s
    /\ hold[s] # 0
    /\ ~claimed[s]
    /\ Settled(i)
    /\ xfer[i] = Nobody
    /\ ~Floor \/ (floor[s] >= 0 /\ term[i] >= floor[s])
    /\ \E k \in 0..MaxCopy :
        /\ k < copy[s]
        /\ <<s, k>> \in Members(Cfg(i))
        /\ LET c == Cfg(i)
               old == <<s, k>>
           IN /\ log' = [log EXCEPT ![i] = Append(@, Member(term[i],
                            [old |-> Swap(c.old, old, Me(s)), new |-> Swap(c.new, old, Me(s)),
                             learners |-> Swap(c.learners, old, Me(s)), ver |-> c.ver,
                             unrec |-> c.unrec \ {s}]))]
              /\ match' = [match EXCEPT ![i][Me(s)] = match[i][old]]
    /\ UNCHANGED <<election, commitIdx, committed, ident, plane, delivered, used>>

\* The claim's answer: a leader at or above the floor has committed a
\* membership naming this incarnation. A claim sent again to a later leader
\* that already holds such a membership is answered the same way.
Claimed(s, i) ==
    /\ IncCheck
    /\ s # i
    /\ who[s] = s
    /\ ~claimed[s]
    /\ role[i] = "leader"
    /\ ~Floor \/ hold[s] = 0 \/ (floor[s] >= 0 /\ term[i] >= floor[s])
    /\ Me(s) \in Members(ComCfg(i))
    /\ claimed' = [claimed EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<election, raft, copy, hold, floor, mark, rec, reached, who, plane, delivered,
                   used>>

\* IncCheck: a voting process whose own membership records no incarnation
\* for its slot asks leader i to record its own. The leader fills only a
\* slot its membership also records none for, so a stale process cannot
\* take back a slot its successor claimed.
RecordInc(s, i) ==
    /\ IncCheck
    /\ who[s] # Nobody
    /\ hold[s] = 0
    /\ who[s] \in Cfg(s).unrec
    /\ Settled(i)
    /\ xfer[i] = Nobody
    /\ who[s] \in Cfg(i).unrec
    /\ Me(s) \in Members(Cfg(i))
    /\ log' = [log EXCEPT ![i] =
                Append(@, Member(term[i], [Cfg(i) EXCEPT !.unrec = @ \ {who[s]}]))]
    /\ UNCHANGED <<election, commitIdx, match, committed, ident, plane, delivered, used>>

\* First start. A is the set of members that answer, and it holds every
\* waived member that is up. Every other member answers, bar those a
\* waiver names. Each answer says which member gave it, so none stands in
\* for a member that is silent (FormAlias drops that).
Asked(s, A) ==
    /\ A \subseteq (InitBrokers \ Absent) \ {s}
    /\ (Waived \ Absent) \ {s} \subseteq A
    /\ FormMajority \/ FormAlias \/ (InitBrokers \ {s}) \ A \subseteq Waived

\* The answers allow forming: none shows a log entry, and the members that
\* answer empty, this one included, are a majority. The member decided its
\* own directory was empty before it asked and does not look again.
Standing(s, A) ==
    LET empty == {t \in A : LastIdx(t) = 0} IN
    /\ Asked(s, A)
    /\ \A t \in A \ empty : WaiverExcusesAnswer /\ t \in Waived
    /\ WaiverAnyNumber \/ FormAlias \/ Majority({s} \cup empty, InitBrokers)

\* The member sets out to form and writes its mark. An answer that names
\* it, when it holds no mark, means its directory once held the mark: it
\* lost a volume that may have voted.
Intend(s, A) ==
    /\ FormRecord
    /\ hold[s] = 1
    /\ ~mark[s]
    /\ ~reached[s]
    /\ Standing(s, A)
    /\ \A t \in A : s \notin rec[t]
    /\ mark' = [mark EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<election, raft, copy, floor, hold, rec, reached, who, claimed, plane, delivered,
                   used>>

\* Another member records it, whatever that member's own state.
Announce(s, t) ==
    /\ FormRecord
    /\ s # t
    /\ t \in InitBrokers
    /\ hold[s] = 1
    /\ mark[s]
    /\ s \notin rec[t]
    /\ rec' = [rec EXCEPT ![t] = @ \cup {s}]
    /\ UNCHANGED <<election, raft, copy, floor, hold, mark, reached, who, claimed, plane, delivered,
                   used>>

\* The member votes. With FormRecord: once every member that answers holds
\* the record. It does not read the answers again, which allows more than
\* the metadata group does: the mark shows this directory has not been lost
\* since it found the group empty, and without the reached flag it has not
\* voted. Without FormRecord: on the answers alone.
Form(s, A) ==
    /\ Forming
    /\ hold[s] = 1
    /\ IF FormRecord
         THEN mark[s] /\ ~reached[s] /\ Asked(s, A) /\ \A t \in A : s \in rec[t]
         ELSE Standing(s, A)
    /\ hold' = [hold EXCEPT ![s] = 0]
    /\ reached' = [reached EXCEPT ![s] = @ \/ FormReached]
    /\ UNCHANGED <<election, raft, copy, floor, mark, rec, who, claimed, plane, delivered, used>>

Up == {s \in Brokers \ Absent : who[s] # Nobody}

Next ==
    \/ \E s \in Up : \E A \in SUBSET InitBrokers : Intend(s, A) \/ Form(s, A)
    \/ \E s, t \in Up : Announce(s, t)
    \/ \E s \in Up :
        \/ Campaign(s) \/ BecomeLeader(s) \/ AdvanceCommit(s) \/ AppendRecord(s)
        \/ LeaveJoint(s) \/ StepDown(s)
        \/ CpReport(s) \/ CpDoom(s) \/ Wipe(s, TRUE) \/ Wipe(s, FALSE) \/ Delete(s)
        \/ VoteAgain(s) \/ LearnFloor(s)
        \/ \E m \in Ids : AddLearner(s, m)
        \/ \E T \in Targets : Change(s, T)
        \/ \E T \in Targets : GrowSelf(s, T)
        \/ \E T \in Targets : Stamp(s, T)
        \/ XferExpire(s) \/ AckInc(s) \/ Report(s)
    \/ \E i, j \in Up :
        \/ GrantVote(i, j) \/ Heartbeat(i, j) \/ Replicate(i, j) \/ LearnCommit(i, j) \/ Probe(i, j)
        \/ AskTarget(i, j) \/ Transfer(i, j)
        \/ Claim(i, j) \/ Claimed(i, j) \/ RecordInc(i, j)
    \/ CpRewind
    \/ \E x \in target : CpRemove(x)
    \/ \E x \in target : \E y \in Brokers : CpMove(x, y)

Spec == Init /\ [][Next]_vars

\* The scope of the DirectTerms configurations, an ACTION_CONSTRAINT: the
\* control plane asks for no membership report and dooms no copy, so no
\* directory is deleted, and a term has one candidate, the first broker to
\* reach it. Reports, dooms and split votes have configurations of their
\* own; these check the direct entry and the barrier over three terms.
DirectScope ==
    /\ rep' = rep
    /\ doomed' = doomed
    /\ \A c \in Brokers : (term'[c] > term[c] /\ role'[c] = "candidate")
        => \A s \in Brokers \ {c} : term[s] < term'[c]

----------------------------------------------------------------------------

TypeOK ==
    /\ \A s \in Brokers :
        /\ role[s] \in {"follower", "candidate", "leader"}
        /\ term[s] \in 0..MaxTerm
        /\ commitIdx[s] <= LastIdx(s)
        /\ copy[s] \in 0..MaxCopy
        /\ hold[s] \in Nat
        /\ floor[s] \in -1..MaxTerm
        /\ mark[s] \in BOOLEAN
        /\ reached[s] \in BOOLEAN
        /\ rec[s] \subseteq InitBrokers \ {s}
        /\ known[s] <= copy[s]
    /\ target \subseteq Ids
    /\ doomed \subseteq Ids
    /\ used.writes \in 0..MaxWrites
    /\ used.calls \in 0..MaxCalls
    /\ used.targets \in 0..MaxTargets
    /\ used.wipes \in 0..MaxWipes

\* By member id and by process: a stale process that wins the term its
\* successor's broker also won is a second leader.
OneLeaderPerTerm == \A a, b \in elected : a[1] = b[1] => a[2] = b[2] /\ a[3] = b[3]

LogMatching ==
    \A s, t \in Brokers : \A i \in 1..Min(LastIdx(s), LastIdx(t)) :
        log[s][i].term = log[t][i].term =>
            \A k \in 1..i : log[s][k] = log[t][k]

LeaderCompleteness ==
    \A l \in Brokers : role[l] = "leader" =>
        \A i \in 1..Len(committed) : committed[i].by < term[l] =>
            i <= LastIdx(l) /\ log[l][i] = committed[i].e

StateMachineSafety ==
    \A s \in Brokers : \A i \in 1..commitIdx[s] :
        i <= Len(committed) /\ log[s][i] = committed[i].e

Acked == {committed[i].e.val : i \in {k \in 1..Len(committed) : committed[k].e.kind = "record"}}
Holds(s, v) == \E i \in 1..LastIdx(s) : log[s][i].kind = "record" /\ log[s][i].val = v

\* With the logs as they stand, a later term could elect this broker: it is
\* a voter of the configuration it holds, and the copies that would vote
\* for it make a majority of each voter set.
\* A stale process counts itself as its broker's slot, as openraft knows
\* members by id alone, and a member that refuses it does not vote for it.
Self(s) == IF IncCheck /\ who[s] # s THEN {m \in Voters(Cfg(s)) : m[1] = who[s]} ELSE {Me(s)}

Electable(s) ==
    /\ Self(s) \cap Voters(Cfg(s)) # {}
    /\ hold[s] = 0
    /\ Quorum({m \in Voters(Cfg(s)) :
                \/ m \in Self(s)
                \/ \E t \in Brokers :
                    /\ Answers(t, m, Cfg(s))
                    /\ (t = s \/ (hold[t] = 0 /\ UpToDate(s, t) /\ ~Retired(t, Me(s))))},
              Cfg(s))

AckedSurvive == \A s \in Brokers : Electable(s) => \A v \in Acked : Holds(s, v)

AckedHeldSurvive ==
    \A s \in Brokers : Electable(s) =>
        \A v \in Acked : (\E t \in Brokers : Holds(t, v)) => Holds(s, v)

AckedOnDisk == \A v \in Acked : \E s \in Brokers : Holds(s, v)

\* A leader never leads a settled membership it is not a voter of.
NeverLeadsRemoved ==
    \A s \in Brokers :
        (role[s] = "leader" /\ commitIdx[s] >= LastMember(s) /\ ~Joint(Cfg(s)))
            => Me(s) \in Voters(Cfg(s))

\* The leader has nothing left to do for the current target. The guards are
\* the actions' own, without the call budget.
Quiet(i) ==
    /\ Settled(i)
    /\ Cfg(i) = LastCommittedCfg
    /\ AllAcked
    /\ Cfg(i).new = target
    /\ ~CanLearn(i, Cur)
    /\ ~CanStamp(i, Cur)

\* Every member of the leader's membership holds just that membership and
\* has reported it since the last restore.
Reported(i) ==
    \A t \in BrokersOf(Members(Cfg(i))) \cup {i} :
        /\ rep[t] = Snap(t)
        /\ ack[t] = inc
        /\ LastIdx(t) = 0 \/ (ComCfg(t) = Cfg(i) /\ Cfg(t) = Cfg(i))

\* Once the group is quiet and its members have reported, every copy the
\* target dropped can be told to delete. Otherwise it leaks.
DroppedIsDoomable ==
    \A i \in Brokers : Quiet(i) /\ Reported(i) =>
        \A s \in Brokers :
            (Me(s) \notin target /\ Me(s) \notin doomed /\ LastIdx(s) > 0) => DoomGuard(s)

OffsetNeverReused ==
    \A a, b \in delivered : (a[1] = b[1] \/ a[2] = b[2]) => a = b

DeliveredAgree ==
    \A a \in delivered :
        /\ a[1] <= Len(committed)
        /\ committed[a[1]].e.kind = "record"
        /\ committed[a[1]].e.val = a[2]

\* Only an emptied directory lowers a commit index.
CommitNeverLowers ==
    [][\A s \in Brokers : commitIdx'[s] >= commitIdx[s] \/ log'[s] = <<>>]_vars

\* A VIEW that folds states differing only in what no step and no check
\* reads. votedFor is never read: a vote is granted only to a higher term.
\* match is read only for a leader, and BecomeLeader resets it. granted is
\* read only for a candidate, and Campaign resets it. A wipe moves all three
\* to the stale process together with the role, so the same holds there.
\* floor is read only while the vote is withheld, and a wipe resets it
\* before the vote is withheld again. A withheld vote waiting for index n
\* (hold = n + 2) reads only whether the commit index has reached n, and the
\* commit index does not fall without a CommitNeverLowers violation.
\* With MaxCalls = 0 a leader's membership changes only by a claim, which
\* swaps an id out for good and copies its progress to the new one, so a
\* leader reads match only for the members it holds.
LiveMatch(s) ==
    IF role[s] # "leader" THEN {}
    ELSE IF MaxCalls = 0 THEN {<<m, match[s][m]>> : m \in Members(Cfg(s))}
    ELSE match[s]

LiveView ==
    <<role, term,
      [s \in Brokers |-> IF role[s] = "candidate" THEN granted[s] ELSE {}],
      elected, xfer, log, commitIdx,
      [s \in Brokers |-> LiveMatch(s)],
      committed, copy,
      [s \in Brokers |-> IF hold[s] >= 2 /\ commitIdx[s] >= hold[s] - 2 THEN 2 ELSE hold[s]],
      [s \in Brokers |-> IF hold[s] = 0 THEN -1 ELSE floor[s]],
      mark, rec, reached, who, claimed, plane, delivered, used>>

----------------------------------------------------------------------------
\* Witnesses. Each says something never happens, and TLC must find it does.

IsMember(e) == e.kind = "member"

\* A write is acknowledged. With FirstBoot every vote starts withheld, so
\* this also says members formed.
NeverAcks == Acked = {}

\* A transfer hands leadership to its successor.
NeverTransfers == ~\E i \in Brokers : xfer[i] # Nobody /\ role[xfer[i]] = "leader"

\* A placed transfer lands mid-change: the leader stays in the target, so
\* no membership reason sends it away, and the target's new member is
\* already its learner while its voters are not yet the target's.
NeverTransfersOffTarget ==
    ~\E i \in Brokers :
        /\ xfer[i] # Nobody
        /\ role[xfer[i]] = "leader"
        /\ Me(i) \in target \cap Cfg(i).new
        /\ Cfg(i).new # target
        /\ target \subseteq Members(Cfg(i))

\* No member of a first boot forms.
NobodyForms == \A s \in Brokers : hold[s] = 1

\* The committed memberships that are not joint.
FinalCfgs == {committed[k].e.cfg : k \in {n \in CommittedCfgs : ~Joint(committed[n].e.cfg)}}

\* A seat moved to the spare broker.
NeverMoves == \A c \in FinalCfgs : BrokersOf(c.new) \subseteq InitBrokers

\* The voter set got smaller.
NeverShrinks == \A c \in FinalCfgs : Cardinality(c.new) >= Cardinality(InitBrokers)

\* A rotated copy was swapped in for its old id.
NeverReseats == \A c \in FinalCfgs : \A m \in c.new : m[2] = 0

\* A member that kept its id through a wipe votes again.
NeverVotesAgain == ~(~Rotate /\ used.wiped # Nobody /\ hold[used.wiped] = 0)

\* The wiped member claimed its slot and votes again while its old process
\* still runs, and a write is acknowledged.
NeverVotesBesideGhost ==
    ~(/\ used.wiped # Nobody
      /\ who[GhostSlot] = used.wiped
      /\ claimed[used.wiped]
      /\ hold[used.wiped] = 0
      /\ Acked # {})

\* The same, from a slot no membership in the member's log ever recorded:
\* its claim retired nothing.
NeverVotesBesideGhostUnrecorded ==
    NeverVotesBesideGhost \/ EverRecorded(used.wiped, <<used.wiped, 0>>)

\* A member that lost its volume before the group committed anything votes
\* again, and a write is acknowledged.
NeverEarlyWipedVotesAgain == ~(used.early /\ hold[used.wiped] = 0 /\ Acked # {})

\* A member that lost only its log before the group committed anything
\* votes again, and a write is acknowledged.
NeverLogWipedVotesAgain ==
    ~(used.early /\ used.logOnly /\ hold[used.wiped] = 0 /\ Acked # {})

\* A member that was wiped leads, under its old id or a new one.
NeverWipedLeads == ~(used.wiped # Nobody /\ role[used.wiped] = "leader")

\* A removed copy's directory was deleted.
NeverDeletes == ~used.deleted

=============================================================================
