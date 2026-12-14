# Pledged votes and horizon voting

Status: design, not built. Tracked in #3825. The TLA+ models are
`docs/formal/FelixRaftPledge.tla`, `FelixRaftHorizon.tla` and
`FelixRaftPledgeHorizon.tla`.

Two changes to per-shard Raft take the disk out of the two slowest recovery
paths:

- Pledged votes. While a voter follows leader L in term T, it records a
  vote for term T+1 for a designated successor S. The vote goes into a
  per-disk journal, one batched fsync for every group on the disk. When L's
  broker dies, S wins without anyone fsyncing a vote.
- Horizon voting. Under written-majority commit, a replica records a
  durable bound H = (term, index) before it vouches for an entry it has not
  fsynced. After a power cut it keeps its copy id and its vote. It votes
  against H instead of its shorter log and does not lead until its log
  catches up to H. Copies no longer rotate after a power cut.

Both share one journal: one record per changed group, one fsync per batch.

What CI checks. The registered horizon configurations run with leaders'
blank entries only and no client write, so no log holds two entries of one
term and no power cut takes part of a term. The configurations with a client
write run past the 60 minute job limit without a violation and are not
registered. Rules 2 and 6 go wrong only at three terms with a client write, and their
pass twins (`FelixRaftHorizonSlackLong.cfg`, `FelixRaftHorizonLong.cfg`) have
not finished: no violation in 60 minutes at 165M and 172M distinct states.
Until they do, CI checks those two rules correct only at two terms with no
write. `docs/formal/README.md` has the scope notes and
`scripts/tla_unregistered.txt` the measured runs.

## Pledged votes: the rules

1. Designate. The leader names a caught-up voter S(g) as its successor
   and sends it on heartbeats.
2. Pledge. A voter that follows L in term T writes the pledge
   (T+1, S(g)) to the journal. The pledge does not change `currentTerm`, so
   the voter keeps taking L's term-T appends. S writes a pledge for itself
   the same way.
3. Grant from a settled pledge. When S asks in T+1, the voter runs the
   normal up-to-date check and the normal lease check. It grants without a
   write only if its newest synced pledge names S *and* no newer pledge for
   the group is written but unsynced. Otherwise it takes the ballot path.
   Either way it moves to T+1 in memory and refuses term-T appends.
4. Anyone else pays the normal price. A grant to any other candidate
   writes the ballot first, and is refused if the voter has already granted S.
5. After an unclean stop, the vote is the ballot, unless the
   newest synced pledge has a strictly higher term. In that case the voter
   treats the pledge as a vote it gave. At equal terms the ballot wins.
6. A clean stop writes the vote it holds to the ballot, then
   voids unused pledges.
7. Leases still apply. The successor stands only after its own promise to
   L has lapsed. A voter grants only after its promise to L has lapsed (or L
   handed off). The start hold does not let an adopted pledge's candidate
   through, because that vote is not committed.

Why each rule is shaped this way, and the model configuration that drops it:

- Rule 3's "nothing in flight" check covers a designation refresh racing a
  vote. Say a voter's synced pledge names S and a refresh naming S2 is
  written but not synced. The voter grants S, then the refresh syncs and the
  voter crashes. The start adopts S2, so S and S2 both win T+1
  (`FelixRaftPledgeRefreshRace.cfg`). Freezing pledges once the voter enters
  T+1 is not enough, because a write already issued cannot be recalled.
- Rule 5's tie-break matters because the ballot and the journal are separate
  files, synced at different times. A voter can pledge S and then grant X
  through the ballot. If the pledge won the tie at restart, the voter would
  have voted for both (`FelixRaftPledgeJournalWinsTie.cfg`).
- Rule 6 matters once the committed-vote save is skipped (below). Then the
  vote for T+1 may live only in a pledge that the pledge for T+2 has
  replaced. Voiding that pledge sends the voter back to its term-T ballot,
  and it takes L's appends again (`FelixRaftPledgeLiteralSkipSave.cfg`).
- Rule 7: Felix leaders acknowledge `Leader` writes on their own log while
  their lease holds (`raft/lease.rs`). Each of the three relaxations elects S
  while L still holds its lease (`FelixRaftPledgeIgnoreLease.cfg`,
  `FelixRaftPledgeStandAtOnce.cfg`, `FelixRaftPledgeHoldLetsAdopted.cfg`).
  A follower's promise lasts `election_max` (2 s by default) after its last
  append from L, so a pledged failover takes about `election_max` plus a
  round trip, not `election_min`.

## Horizon voting: the rules

1. Horizon before vouching. Before a member reports an entry as written
   but not fsynced (a follower's written answer, or a leader counting its own
   unsynced write), the journal must durably hold H >= that entry's id, in
   (term, index) order.
2. Precise or slack. Precise: the report waits for the journal sync.
   Slack: reserve k entries ahead, at the member's current term. Each new term
   gets a fresh horizon before the first unsynced vouch in it. A horizon
   compared by index alone, as `raft-reserved` is, loses committed entries
   (`FelixRaftHorizonIndexOnly.cfg`).
3. Check on every start. A start whose last log id L is below H is in
   horizon mode. Run the check after clean stops too: a clean process stop
   leaves data unsynced, and a power cut while the broker is down loses it
   (`FelixRaftHorizonCleanNoCheck.cfg`).
4. Vote against the horizon. In horizon mode, grant a vote or pre-vote
   only to a candidate whose last log id is at least max(L, H).
5. Do not lead. In horizon mode, never stand, refuse `TimeoutNow` and
   leadership transfer, and skip leader restore.
6. Leave only at the horizon. Leave horizon mode once the last log id
   reaches H. An append from a later-term leader is not enough by itself.
   Take that leader's old-term entries up to an index below H, and the
   member would leave while still short. After a second power cut it can then
   elect a leader without an acknowledged entry that another copy still holds
   (`FelixRaftHorizonLeaveOnLaterTerm.cfg`).
7. When nothing qualifies, stop. If every survivor is below some member's
   horizon, no candidate can win. With precise horizons, that means an
   acknowledged entry was really lost everywhere. The group falls back to an
   operator re-form, which can read the horizons as loss bounds.

A leader may still count a report from a follower that has since lost the
entry to a power cut. That is safe: the follower's horizon covers the report,
so it will not elect a leader without the entry. `FelixRaftHorizonReachStale`
shows the case is reachable.

## Together

- One journal record holds a group's newest pledge and newest horizon. One
  sync makes both durable, and a start reads both in one pass.
- A horizon-mode member honours its pledge only if S's last log id is at
  least max(L, H) (`FelixRaftPledgeHorizonIgnoresHorizon.cfg`).
- A horizon-mode member is never a successor. It writes no self-pledge and
  does not stand on an old one (`FelixRaftPledgeHorizonSuccessorStands.cfg`).
- After a two-of-three power cut, the surviving copy usually holds the
  longest log and is often the designated successor. It then wins on pledged
  grants from the horizon-mode members, with no vote fsync and no operator
  (`FelixRaftPledgeHorizonReach`).

## Fitting it to openraft and Felix

### Where the fsync-free grant lives

openraft calls
`RaftLogStorage::save_vote` before it answers a vote. Felix's `save_vote` can
return at once when the vote equals the synced, settled pledge, and take the
ballot path otherwise. The settled check and the freeze share the journal
writer's lock. `read_vote` applies the restart rule. openraft keeps running
its own log check and lease check, so neither needs new code.

### The committed-vote save

A follower saves its vote again when it takes the
new leader's first append, because (T+1, S) becomes committed
(`disk_log/ballot.rs`). The new leader also saves its own committed vote.
Each is a ballot write per group, so a pledged failover is not free of vote
fsyncs unless these are deferred too. Skipping the same-term committed upgrade
is safe given rule 6 (`FelixRaftPledgeSkipSave.cfg`): an uncommitted
(T+1, S) already blocks every other candidate in T+1, and the committed bit
only records that S won. Two costs: a restarted follower with an
uncommitted vote on disk is held for a whole election timeout, and a
restarted leader goes through an election instead of leader restore. A term
raise from an append must still be written.

### Horizon voting without an openraft patch

- `Group::dispatch` sees every `Vote`, `PreVote` and `TransferLeader` before
  openraft does. It already refuses pre-votes while a leader seems live, and
  transfers while the broker is unregistered. In horizon mode it refuses a
  vote or pre-vote below max(L, H), and every transfer.
- Felix arms openraft's election timer itself (`enable_elect: false`), so it
  never arms it in horizon mode. `enable_leader_restore` is set per member at
  `Group::open`. It is already off for `stands_after`, and should be off in
  horizon mode too.
- H1 sits where `raft-reserved` sits today: under written-majority commit the
  log tells openraft an append is flushed only below a synced reservation.
- One config change: `allow_log_reversion: Some(false)` stops a leader when a
  voter comes back with a shorter log. That is the expected case once copies
  keep their id after a power cut. Either turn it on, or have a new member
  incarnation reset the leader's progress for that follower first.

### What identity rotation still does

Horizon mode replaces rotation
only for a power cut on a root that passed the restore gate (incarnation and
root sequence). A wiped directory, a lost root, or a root or directory
restored from backup still rotates. The journal cannot vouch for a log or a
vote that went back under it, and a restored root brings back an old journal
too.

### Journal keys

Key records by group, re-form epoch and copy id. A rotated
copy must not inherit pledges, and a pledge from an earlier epoch must not be
adopted after a re-form.

### Re-form and offsets

A re-form must start above every index counted
toward a commit, and above every offset given out. `raft-reserved` carries
both. If the journal replaces it, horizon records must carry the next offset
too, and a re-form must read every copy's horizon. Precise horizons are exact
loss bounds. Slack ones overstate the loss.

### Pre-vote

The models leave pre-vote out. It only removes behaviours, so
safety does not depend on it. A horizon-mode member still has to answer
pre-votes against max(L, H): otherwise a short candidate raises its term and
then loses the real vote.

## Open questions

- Should successors be chosen by placement (a function of the metadata
  snapshot) or by the leader?
- What slack k keeps reports from waiting while keeping recovery from a double
  fault automatic in practice? This needs measuring on a three-box layout.
- On `on_commit` brokers, each new leader's blank entry still needs a log
  fsync on a majority before the shard opens. Does the frame store's group
  commit cover many groups' logs in one sync, or is that the next per-group
  cost?
