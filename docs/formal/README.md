# Formal models

The TLA+ models in this directory check Felix's replication, storage and
client-facing protocols. Each spec is a `.tla` file, and each `.cfg` beside it
is one configuration: a set of bounds and knobs, and the invariants and
temporal properties it must hold or the one it must violate. `task tla:check`
runs TLC over every configuration, locally and in CI.

Prose about a safety interval is an argument; a model checker either finds the
interleaving that breaks it or runs out of interleavings to try. A
configuration that removes a rule and must fail is kept as the proof that the
rule is needed.

The models are one family per concern: `FelixRaft*` for the Raft engine on the
segment log (its log, elections, membership, leases, sleep, reads, sessions,
caches, idempotent and conditional publishes, and re-forming a group),
`FelixPlacementPacing` for the control plane's placement limits,
`FelixAtomicCommit` and `FelixHeadTrim` for what a Raft log
carries on top of its records, `FelixCrossShardCommit` for commits across
shards, and `FelixTenantKeyRetire` for retiring a tenant key version. The
hybrid engine's models are deleted; the v0.7.0 tag holds them. See
[hybrid-retirement.md](../hybrid-retirement.md).

[invariants.md](../invariants.md) lists each promise Felix makes with the
property here, the simulator check, the history rule and the test that hold it.

## What is checked

Most invariants are named in the spec and in the table of configurations
below. Two properties are liveness, not safety:

| Property | Says |
| --- | --- |
| `ElectionSettles` | In `FelixRaftElect.tla`: once a majority of the voters stays up and connected, a leader among them is elected that none of them has outvoted, and it stays. A temporal property, checked under `LiveSpec` in `FelixRaftElectLive.cfg`, `FelixRaftElectLiveFaults.cfg` and their `Slack` variants. See [Raft election liveness](#raft-election-liveness). |
| `EventuallyServes` | In `FelixRaftElect.tla`: the same leader's blank entry is committed, so the shard is open, and every member of that majority follows it. Checked with `ElectionSettles`. |

## The configurations, and what each must do

`scripts/check_tla.sh` holds each configuration to a declared outcome. A
configuration that must find a violation exists to show a check is
load-bearing, or to pin a finding the design has not acted on yet; a violation
that quietly became a pass would be a model that stopped saying anything.

A configuration too long for any CI job is listed in
`scripts/tla_unregistered.txt` with the reason, and `task docs:evidence` runs
`scripts/check_tla_registry.sh`, which fails on a `.cfg` that is neither
registered, run by a workflow, nor listed there.

| Configuration | Knobs | Must |
| --- | --- | --- |
| `FelixPlacementPacing.cfg` | `FelixPlacementPacing.tla`: moves and follower replacements across four shards, two copies at once, one per node, one planner | pass `CopiesWithinLimit` and `FencedOnlyInAMove` |
| `FelixPlacementPacingUncountedReplacement.cfg` | the same with a follower replacement invisible to the count, as it used to be written | violate `CopiesWithinLimit` |
| `FelixPlacementPacingTwoPlanners.cfg` | two planners over three shards and one slot, the lease changing hands at any step, one also reading without it as an operator does; every start fenced by the placement token | pass `CopiesWithinLimit` and `FencedOnlyInAMove` |
| `FelixPlacementPacingUnfenced.cfg` | the same with starts conditional only on their shard's generation | violate `CopiesWithinLimit` |
| `FelixAtomicCommit.cfg` | `FelixAtomicCommit.tla`: two atomic commits, each one record, applied whole by three views on every broker, across two promotions | pass `NoPartialCommit` and `CommitSurvives` (21.8K distinct states) |
| `FelixAtomicCommitSplitRecords.cfg` | the same with each part written as its own record, the mark stopping only at a commit's end | violate `NoPartialCommit` |
| `FelixAtomicCommitPartialApply.cfg` | the same with the views applying a record one part at a time | violate `NoPartialCommit` |
| `FelixHeadTrim.cfg` | `FelixHeadTrim.tla`: a conditional head trim as a replicated record, two lease holders, two writes and three trims or no-ops across one promotion, the deposed leader still taking writes and trims, followers rebuilt at the leader's base, a follower read after an acknowledged trim served once the follower reaches the leader's read index | pass `NoReadBelowAckedTrim`, `NothingLostAboveFloor`, `FloorRecordKept`, `NeverMoreThanAsked` and `StaleTrimRefused`. Not registered, run by dispatch: run 43870273108 in 30 shards passed 29, and shard 0 hit the six hour limit at depth 34 (1.75B states, 244M distinct) with no violation |
| `FelixHeadTrimCrash.cfg` | the same with one broker crash, its commit offset read back behind, and two trims or no-ops | pass the same |
| `FelixHeadTrimTwoPromotions.cfg` | the same across two promotions, with one trim or no-op | pass the same |
| `FelixHeadTrimCrashTwoPromotions.cfg` | one write, one trim or no-op, a crash and two promotions | pass the same |
| `FelixHeadTrimLocal.cfg` | the floor kept as the leader's own state, not a record | violate `NoReadBelowAckedTrim` |
| `FelixHeadTrimFloorFromBase.cfg` | a broker's readable start taken from where its segments start | violate `NoReadBelowAckedTrim` |
| `FelixHeadTrimApplyOnStore.cfg` | the floor applied when the record is stored, before it commits | violate `NothingLostAboveFloor` |
| `FelixHeadTrimDeleteAboveCommit.cfg` | deletion following the floor of every stored trim, committed or not | violate `NothingLostAboveFloor` |
| `FelixHeadTrimUnconditional.cfg` | the trim appended at whatever the tail is | violate `StaleTrimRefused` |
| `FelixHeadTrimHiddenTrims.cfg` | `CursorTooOld` without the floor-setting trim's tag, as first designed | violate `StaleTrimRefused` |
| `FelixHeadTrimNoOpUnchecked.cfg` | a no-op trim answered with the tail without checking it | violate `StaleTrimRefused` |
| `FelixHeadTrimRetention.cfg` | retention deleting past the floor, up to the commit offset | violate `StaleTrimRefused` |
| `FelixHeadTrimFollowerNoReadIndex.cfg` | a follower serving a read that could start below a floor without first applying the leader's read index | violate `NoReadBelowAckedTrim` |
| `FelixHeadTrimLeaderNoReadIndex.cfg` | a leader serving such a read without its own read-index round, so a deposed leader that never heard its successor serves below the successor's trim | violate `NoReadBelowAckedTrim` |
| `FelixHeadTrimTailNoReadIndex.cfg` | a follower behind a trim starting a tail read at its own committed tail without the leader's read index | violate `NoReadBelowAckedTrim` |
| `FelixRaft.cfg` | `FelixRaft.tla`: one Raft group on the segment log with the `raft_log` adapter's rules, three brokers, two terms, one write, one crash, the subscriber reading | pass every check in [One engine: Raft on the segment log](#one-engine-raft-on-the-segment-log) (1.2M distinct states) |
| `FelixRaftCrashes.cfg` | the same with two crashes and no subscriber | pass the same (1.6M distinct states) |
| `FelixRaftTerms.cfg` | three terms, no write, no crash, no subscriber | pass the same (1.1M distinct states) |
| `FelixRaftFourTerms.cfg` | four terms, no write, no crash, no subscriber | pass the same (40.9M distinct states) |
| `FelixRaftTermsFull.cfg` | three terms with one write | pass the same (26.0M distinct states, 59 min) |
| `FelixRaftSnapshot.cfg` | one snapshot, a purge up to it and a follower brought up by snapshot in three writes, one crash | pass the same (5.5M distinct states) |
| `FelixRaftSnapshotReplace.cfg` | two snapshots, no crash: a broker replaces a snapshot it stored | pass the same (5.8M distinct states) |
| `FelixRaftSnapshotCrashes.cfg` | `FelixRaftSnapshot.cfg` with two crashes | pass the same (9.4M distinct states, 21 min) |
| `FelixRaftOffsets.cfg` | one term, two writes and a membership entry, the subscriber reading, no crash | pass the same (0.4M distinct states) |
| `FelixRaftOffsetsFailover.cfg` | two terms, two writes, the subscriber reading across a change of leader, no crash | pass the same (5.7M distinct states) |
| `FelixRaftOffsetsFailoverCrash.cfg` | the same with one crash | pass the same (16.1M distinct states, 41 min) |
| `FelixRaftOffsetsFull.cfg` | two terms, one write and a membership entry, the subscriber reading | pass the same (8.9M distinct states, 20 min) |
| `FelixRaftEntries.cfg` | batch entries (`ZeroTakesOffsetOff`, `MaxBatchTwo`): two terms, one write of one or two records, one crash, the subscriber reading | pass the same and `BatchWhole` (2.3M distinct states, 7 min) |
| `FelixRaftEntriesFailover.cfg` | the same with two writes and no crash, the subscriber reading across a change of leader | pass the same (21.6M distinct states, 85 min) |
| `FelixRaftEntriesSnapshot.cfg` | batch entries of one record, two writes, a snapshot and an install, no crash, no subscriber | pass the same (26.3M distinct states, 62 min) |
| `FelixRaftEntriesSnapshotCrash.cfg` | the same with one write of one or two records and one crash: a broker restarts from its snapshot's next offset | pass the same (10.8M distinct states, depth 41, 25 min) |
| `FelixRaftEntriesSnapNextIsLast.cfg` | the same with the snapshot carrying its last record's offset and followers that take the leader's stamp | violate `OffsetNeverReused` (depth 29) |
| `FelixRaftEntriesSnapNextIsLastChecked.cfg` | the same bug with the follower's check: a follower refuses the leader's append, and the bounded run ends with that leader's record uncommitted | violate `QuiescentServed` (depth 25) |
| `FelixRaftEntriesSplitBatch.cfg` | a batch appended as one entry per record | violate `BatchWhole` (depth 13) |
| `FelixRaftAckBeforeFlush.cfg` | the flush callback fires before the fsync | violate `AckedSurvive` |
| `FelixRaftRecoveredTailUnsynced.cfg` | entries found at the open are reported flushed without an fsync | violate `AckedSurvive` |
| `FelixRaftVoteNotDurable.cfg` | `save_vote` returns before the vote is on disk | violate `OneLeaderPerTerm` |
| `FelixRaftLeaderResumes.cfg` | a restarted leader leads again in its stored term | violate `LogMatching` |
| `FelixRaftTornTailKept.cfg` | recovery reads a torn record as an entry | violate `LogMatching` |
| `FelixRaftTruncateNotDurable.cfg` | `truncate_after` returns before the cut is on disk; the next flush makes it durable | violate `StateMachineSafety` |
| `FelixRaftSaveCommittedUnflushed.cfg` | the committed or applied index read back is past the recovered log, the subscriber reading | violate `AckedDelivered` |
| `FelixRaftPurgeBeforeSnapshot.cfg` | purge runs before the snapshot covering it is stored | violate `AckedSurvive` |
| `FelixRaftSnapshotTwoRenames.cfg` | the snapshot's data and id are replaced by two renames | violate `StateMachineSafety` |
| `FelixRaftCommitPriorTerm.cfg` | a leader commits an earlier term's entry by counting copies, four terms | violate `LeaderCompleteness` |
| `FelixRaftDeliverUncommitted.cfg` | a subscriber is given entries above the commit index | violate `OffsetNeverReused` |
| `FelixRaftDeliverUncommittedDense.cfg` | the same with two writes: the next leader's skipped count covers an offset the subscriber already holds a record at | violate `OffsetsDense` |
| `FelixRaftSkipsNotCounted.cfg` | a batch does not report the offsets blank and membership entries hold | violate `OffsetsDense` |
| `FelixRaftReachFailover.cfg` | witness: an acknowledged record held by a later leader after a crash | violate `NeverFailover` |
| `FelixRaftReachTruncate.cfg` | witness: a follower cuts off a conflicting tail | violate `NeverTruncates` |
| `FelixRaftReachLostTail.cfg` | witness: a crash loses an unflushed tail | violate `NeverLosesTail` |
| `FelixRaftReachSkips.cfg` | witness: a blank entry between two delivered records | violate `NeverSkipsBetweenRecords` |
| `FelixRaftReachInstall.cfg` | witness: a follower brought up by snapshot | violate `NeverInstallsSnapshot` |
| `FelixRaftReachInstallCrash.cfg` | witness: a crash between an install's second and third write | violate `NeverCrashesMidInstall` |
| `FelixRaftReachSnapshotReplace.cfg` | witness: a broker replaces a snapshot it stored | violate `NeverReplacesSnapshot` |
| `FelixRaftReachDeliverFailover.cfg` | witness: two deliveries in a row from leaders of different terms | violate `NeverDeliversAcrossFailover` |
| `FelixRaftElectLive.cfg` | `FelixRaftElect.tla`: three voters, one crash or cut, one timeout while a round is open, five terms, under weak fairness (`LiveSpec`, no symmetry) | pass `ElectionSettles` and `EventuallyServes` (33k distinct states, seconds) |
| `FelixRaftElectLiveFaults.cfg` | the same with two faults and eight terms. At six it fails on the bound: a pre-vote that passed before a new leader's heartbeat arrived stands anyway, deposes that leader, and the last term goes to a candidate with the shorter log | pass the same and `TermsLeft` (587k distinct states, about a minute) |
| `FelixRaftElectLiveSlack.cfg` | `FelixRaftElectLive.cfg` with six terms | pass the same and `TermsLeft`, no member reaches the sixth term (the same 33k states) |
| `FelixRaftPipeline.cfg` | `FelixRaftPipeline.tla`: three brokers, two terms, one write, two appends in flight per lane, three sends, a network that loses, duplicates and reorders | pass `OneLeaderPerTerm`, `LogMatching`, `LeaderCompleteness`, `StateMachineSafety`, `AckedSurvive`, `MatchTrue`, `ConflictAboveMatch` (157M distinct, 3 h 25 min on a CI runner; checked nightly, not on pull requests) |
| `FelixRaftPipelineSmall.cfg` | the same with two sends | pass the same |
| `FelixRaftPipelineSmallAcceptGap.cfg` | `FelixRaftPipelineSmall.cfg` with a follower that takes an append it cannot place | violate `LogMatching` |
| `FelixRaftPipelineSmallEveryConflict.cfg` | `FelixRaftPipelineSmall.cfg` with a client that passes every refusal on | violate `ConflictAboveMatch` |
| `FelixRaftPipelineWide.cfg` | the same with three in flight | pass the same (165M distinct, 3 h 37 min on a CI runner); checked nightly, not on pull requests |
| `FelixRaftPipelineAcceptGap.cfg` | a follower takes an append whose previous entry it does not hold | violate `LogMatching` |
| `FelixRaftPipelineEveryConflict.cfg` | the client passes on a refusal behind an acknowledgement | violate `ConflictAboveMatch` |
| `FelixRaftPipelineReachTwo.cfg` | reachability: two appends in flight on one lane | violate `NeverTwoInFlight` |
| `FelixRaftPipelineReachQuiet.cfg` | reachability: a session ends on a refusal that openraft is not given | violate `NeverQuietEnd` |
| `FelixRaftPipelineCrash.cfg` | three sends and one crash that drops a broker's unsynced entries and the answers waiting on them | no violation in five hours, 460M distinct, unfinished; CI checks the two below instead |
| `FelixRaftPipelineCrashSmall.cfg` | the crash configuration with one term | pass the same (7.8M distinct, 10 minutes) |
| `FelixRaftPipelineCrashBlank.cfg` | the crash configuration with no client write | pass the same (103M distinct, 1 h 12 min on a CI runner); checked nightly, not on pull requests |
| `FelixRaftPipelineCrashSmallAckUnsynced.cfg` | `FelixRaftPipelineCrashSmall.cfg` with a follower that answers before its sync | violate `AckedSurvive` |
| `FelixRaftPipelineCrashAckUnsynced.cfg` | a follower answers an append before its sync, and a crash drops the entry | violate `AckedSurvive` |
| `FelixRaftElectLiveFaultsSlack.cfg` | `FelixRaftElectLiveFaults.cfg` with nine terms | pass the same and `TermsLeft` (the same 587k states) |
| `FelixRaftElectLiveSplits.cfg` | no faults, three terms, timeouts not staggered (`Staggered = FALSE`) | violate `ElectionSettles` (7k distinct states): all three pass their pre-vote before any stands, stand in one term, and do it again until no term is left |
| `FelixRaftElectLiveNoOpen.cfg` | no faults, two terms, the commit of the blank entry not owed (`NoOpenSpec`) | violate `EventuallyServes` (535 distinct states): a leader is elected and never opens |
| `FelixRaftMembership.cfg` | `FelixRaftMembership.tla`: three voters and a newcomer, two terms, one write, two membership calls (a whole move), every rule on | pass `OneLeaderPerTerm`, `LogMatching`, `LeaderCompleteness`, `StateMachineSafety`, `AckedSurvive`, `NeverStops` (4.5M distinct states) |
| `FelixRaftMembershipFailover.cfg` | the newcomer already a learner, two terms, no write, three calls: a joint change and a new leader's repeat of it | pass the same (7.1M distinct states) |
| `FelixRaftMembershipTerms.cfg` | the newcomer already a learner, three terms, one write, one joint change | pass the same (91.4M distinct states, 109 min in CI) |
| `FelixRaftMembershipSkipJoint.cfg` | a move swaps one voter for the learner in one entry | violate `OneLeaderPerTerm` |
| `FelixRaftMembershipChangeBeforeCommit.cfg` | the leader leaves the joint configuration before the joint entry is committed | violate `StateMachineSafety` |
| `FelixRaftMembershipLearnerCounts.cfg` | a learner counts toward a majority | violate `AckedSurvive` |
| `FelixRaftMembershipClaimRaces.cfg` | the membership call is made with the fence open and a claim outstanding | violate `NeverStops` |
| `FelixRaftMembershipReopenOnReturn.cfg` | the fence reopens with the call's entry still queued | violate `NeverStops` |
| `FelixRaftMembershipReachMove.cfg` | witness: a whole move commits and an old voter is out | violate `NeverMoves` |
| `FelixRaftMembershipReachStepDown.cfg` | witness: a leader moved out of the voter set steps down | violate `NeverRemovedLeaderStepsDown` |
| `FelixRaftMembershipReachFailoverInJoint.cfg` | witness: a joint entry commits under one leader and the next term's leader leaves the joint configuration | violate `NeverFailoverInJoint` |
| `FelixRaftWritten.cfg` | `FelixRaftWritten.tla`: three voters, one term, two writes, one process crash, one power cut, every rule on | pass `OneLeaderPerTerm`, `LogMatching`, `LeaderCompleteness`, `StateMachineSafety`, `CommittedHeld`, `AckedHeld` (4.3M distinct states) |
| `FelixRaftWrittenCrash.cfg` | two process crashes and no power cut | pass the same and `AckedNeverLost` (0.6M distinct states) |
| `FelixRaftWrittenFailover.cfg` | two terms, one write, one power cut | pass the same as `FelixRaftWritten.cfg` (56.0M distinct states, 46 minutes with 8 workers on a 32-core machine); not registered for pull requests, runs nightly (`tla-walk.yml`) |
| `FelixRaftWrittenTerms.cfg` | two terms, two writes and no crash: a deposed leader's tail at or past the new leader's record | pass the same and `AckedNeverLost`; not registered: no violation in 206M distinct states and 2 hours 13 minutes with 8 workers on a 32-core machine, unfinished |
| `FelixRaftWrittenJoint.cfg` | three voters and a learner, one swap through a joint configuration, one write | pass the same and `AckedNeverLost` (111.2M distinct states, 2 hours 10 minutes with 8 workers on a 32-core machine); not registered: too long for a hosted runner, so only that run checks it. `FelixRaftWrittenJointOneHalf.cfg` and `FelixRaftWrittenLearnerCounts.cfg` violate within seconds on the same model |
| `FelixRaftWrittenJointFailover.cfg` | the same across a change of leader | pass the same and `AckedNeverLost`; not registered: no violation in 217M distinct states and 2 hours 13 minutes with 8 workers on a 32-core machine, unfinished |
| `FelixRaftWrittenLearnerCounts.cfg` | a learner's written report counts | violate `AckedHeld` |
| `FelixRaftWrittenOtherTermCounts.cfg` | a report counts whatever term its log id carries | violate `AckedHeld` |
| `FelixRaftWrittenJointOneHalf.cfg` | a majority of either half of a joint configuration is enough | violate `AckedHeld` |
| `FelixRaftWrittenCommits.cfg` | the commit index counts written reports | violate `CommittedHeld` |
| `FelixRaftWrittenPowerCut.cfg` | every rule on and one power cut that rotates the cut broker's copy (`CutRotates`), as a broker whose copy vouched for an unsynced record does | pass the same and `AckedNeverLost` (16.8k distinct states) |
| `FelixRaftWrittenFailoverPowerCut.cfg` | `CutRotates` at failover bounds: two terms, one write, one process crash, two power cuts | pass the same and `AckedNeverLost` (32.3M distinct states, depth 35, finished in 15 minutes with 8 workers on a 32-core machine); not registered for pull requests |
| `FelixRaftWrittenPowerCutKeeps.cfg` | the same with the copy kept: the loss the early acknowledgement would leave open | violate `AckedNeverLost` |
| `FelixRaftWrittenReachEarly.cfg` | witness: a record acknowledged on the written count before it commits | violate `NeverAcksEarly` |
| `FelixRaftWrittenReachEarlyInJoint.cfg` | witness: the same under a joint configuration | violate `NeverAcksEarlyInJoint` |
| `FelixRaftWrittenReachCommitsAfterFailover.cfg` | witness: a record acknowledged early is committed by the next term's leader | violate `NeverCommitsAfterFailover` |
| `FelixRaftWrittenCommitsPowerCut.cfg` | the proposal to commit on a written majority on relaxed brokers: `WrittenCommits`, `CutRotates` and `Reserve`, one term, two writes, one process crash, one power cut | pass `OneLeaderPerTerm`, `LogMatching`, `LeaderCompleteness`, `StateMachineSafety`, `CommittedHeld`, `AckedHeld`, `AckedNeverLost` (11.4M distinct states, 24 minutes on a CI runner) |
| `FelixRaftWrittenCommitsFailoverPowerCut.cfg` | the same at failover bounds: two terms, one write, one process crash, two power cuts, with `Reserve` off (without a re-form a reservation only holds back counts and reports, so this checks more behaviours) | pass the same (71.2M distinct states, 17 minutes with 30 workers on a 32-core machine; not registered, a box run checks it) |
| `FelixRaftWrittenCommitsPowerCutKeeps.cfg` | the proposal with the cut copy kept | violate `AckedNeverLost` |
| `FelixRaftWrittenCommitsReform.cfg` | the proposal, two power cuts and the operator's re-form, padded up to the highest reservation | pass `OneLeaderPerTerm`, `LogMatching`, `StateMachineSafety`, `CommittedHeld`, `AckedNeverLost`, `OffsetNeverReused` (781k distinct states) |
| `FelixRaftWrittenCommitsReformTrailing.cfg` | the same without the reservation: the re-form pads up to the trailing floor only | violate `OffsetNeverReused` |
| `FelixRaftWrittenCommitsReformLoses.cfg` | witness: under the proposal a power cut of a majority loses a committed record | violate `NeverLosesCommitted` |
| `FelixRaftWrittenReformOnCommit.cfg` | the design as built (commit on fsynced copies), two power cuts and a re-form with the trailing floor alone | pass `OneLeaderPerTerm`, `LogMatching`, `StateMachineSafety`, `OffsetNeverReused`, `NeverLosesCommitted` (58k distinct states) |
| `FelixRaftWrittenCommitsReformTerms.cfg` | the proposal across two terms with the re-form's vouch rule (saved commit, the floor's entry, the whole log only when its last entry has the highest term of any vote read), two power cuts and one broker declared dead | `OffsetNeverReused`, `LossNeedsLostDiskAtTop` (no record a read copy holds is lost while the group is unmarked and no vote is above every entry) and the safety checks above: expected to pass. Before the dead-broker voter-set rule it passed (1,752,892,374 distinct states, 16,415,841,106 generated, depth 45, 6 hours 53 minutes on a 32-core build box); a run under that rule is still owed. Not registered, past a runner's six hours |
| `FelixRaftWrittenCommitsReformTermsFloorHolder.cfg` | the same with the shortcut the rule replaces: the copy with the highest last log id is the base when some copy holds the floor's entry | violate `OffsetNeverReused` (73.0M distinct states, depth 26, 9 minutes 16 seconds on a 32-core build box) |
| `FelixRaftWrittenCommitsReformTermsHappens.cfg` | witness, with no broker dead: a re-form after a term-2 election cuts the longest copy read | violate `NeverCutsAcrossTerms` (21.8k distinct states, 1 second) |
| `FelixRaftWrittenCommitsReformTermsVoteOnly.cfg` | witness: a vote in a term that wrote nothing cuts every copy, so a committed entry a read copy holds is lost (reported as "cut by a vote", needs `--accept-loss`) | violate `LossNeedsLostDisk` (387k distinct states, 4 seconds) |
| `FelixRaftWrittenReformVouchDead.cfg` | the vouch rule with the commit on fsynced copies (`WrittenCommits` off), `Reserve`, one term and one broker declared dead | pass (#2661): a leads term 1, a and b fsync and reserve its first entry, a commits it, a is declared dead and c loses power. The dead broker is a minority of the voters, so b still vouches for its whole log and the base keeps the entry |
| `FelixRaftWrittenReformVouchDeadFive.cfg` | the vouch rule with five voters, two terms and two brokers declared dead | violate `NeverLosesCommitted` (#3023): the dead are a minority, so T stands, but a term-2 candidacy that wins nothing raises T above every entry, so no copy vouches past its saved commit and the committed blank is cut. This is the cut by a vote that `FelixRaftWrittenCommitsReformTermsVoteOnly.cfg` shows; the planner reports it as `cut_by_vote` and a start needs `--accept-loss`. Under `ReformScope` with `MaxWrites = 0`: 3,967,898 distinct states, 44 min 24 s on a CI runner (run 45176967426); with a record, 3 h 56 min (run 45097934400) |
| `FelixRaftWrittenCommitsReformJointDead.cfg` | a joint change from {a, b, c} to {a, b, d}, two brokers declared dead | `BaseAgrees` (no base entry differs from the committed one): expected to pass (#2661). Not registered. A known limit in 0.8 (see [Known limits in 0.8](#known-limits-in-08)): no violation in 383M distinct states at depth 23, with 196M queued, when a CI runner's six hours ran out (run 47530602224); 335M at depth 21 under `JointReformScope` in run 45097934400 |
| `FelixRaftWrittenCommitsReformJointDeadOneSet.cfg` | the same, with the gate counting the first voter set only | expected to violate `BaseAgrees` (#2661); a trace is reachable with these constants (c leads term 1 past the joint exit, writes the record to b and loses power; a and d commit in term 2 and die). Not registered: under `JointReformScope`, a known limit in 0.8 (see [Known limits in 0.8](#known-limits-in-08)): no violation in 242M distinct states, depth 21, before a CI runner's six hours ran out (run 45097934400; 210M in run 47530602224); checked nightly, reported only (`tla-walk.yml`). `FelixRaftWrittenCommitsReformJointDeadOneSetDirected.cfg` is the registered witness |
| `FelixRaftWrittenCommitsReformJointDeadOneSetDirected.cfg` | the same scenario under `DirectedScope`, which keeps one trace: the leaving voter leads term 1 and loses power, a staying or joining voter leads term 2 and commits, and the dead come from those two | violate `BaseAgrees` (registered; see the run for its size) |
| `FelixRaftWrittenCommitsReformJointDeadNoGateDirected.cfg` | the twin of `JointDead`: the same scenario under `DirectedScope` with the vouch gate removed | violate `BaseAgrees` (registered) |
| `FelixRaftWrittenCommitsReformJointCutDeadNoReserve.cfg` | the twin of `JointCutDead` without the reservation | violate `OffsetNeverReused` (registered) |
| `FelixRaftWrittenCommitsReformJointCutDead.cfg` | five voters move to {a, b, c} on c's unsynced write; c is cut, a and b die | `BaseAgrees`, `OffsetNeverReused`: expected to pass (#2661). Not registered. A known limit in 0.8 (see [Known limits in 0.8](#known-limits-in-08)): no violation in 169M distinct states, depth 23, when a CI runner's six hours ran out (run 45097934400; 165M in run 47530602224); still runs nightly (`tla-walk.yml`), where a cancel at six hours is expected |
| `FelixRaftWrittenReformGate.cfg` | three voters, two declared dead, two terms, one crash | pass (#2729): c leads term 1, holds a tail and crashes, so the tail is still term 1 at the re-form; a and b elect in term 2, commit and die. The dead are a majority, so the group is marked and c vouches only for its saved commit. Under `ReformScope`: 11,888,341 distinct states, depth 38, 19 min 30 s on a CI runner (run 45176967426) |
| `FelixRaftWrittenReformGateOpen.cfg` | the same with the gate forced open | violate `BaseAgrees` (#2729): the crashed term-1 leader vouches for its term-1 tail over the term-2 commit the dead made. 39 s on a CI runner (run 45176967426), depth 20 |
| `FelixRaftWrittenReformReplaced.cfg` | voters a1, b1, c1 with b2 a learner; b1's disk is replaced with nothing kept, c1 is declared dead, and a1, deposed, appends its term-1 tail to b2 | `BaseAgrees`: pass (#2671): voters are keyed by copy id, so b1's vote is unknown, {b1, c1} is a majority and the group is marked. Not registered, run by dispatch |
| `FelixRaftWrittenReformReplacedHappens.cfg` | witness: the same scope, a re-form after b2 saved the deposed term 1 while term 2 committed | violates `NoDeposedAppend` (184k distinct states, 3 s) |
| `FelixRaftWrittenReformReplacedFull.cfg` | `FelixRaftWrittenReformReplaced.cfg` without `ReplacedScope` and with reservations | `BaseAgrees`: pass. Not registered, run by dispatch |
| `FelixRaftWrittenReformReplacedByBroker.cfg` | the same with voters keyed by broker: b2's vote stands in for b1's | violates `BaseAgrees` (#2671): a1 vouches for x at the index where c1 committed f (226k distinct states, depth 19, 7 s) |
| `FelixRaftBatchWhole.cfg` | batch entries (`WholeFrom <- WholeFromFirst`): every leader writes a new batch as one entry holding every record, which takes one offset per record. Two members, two producers, two changes of leader, two purges and installs that can fall at or past a batch entry; each snapshot holds the next offset at its base beside the table | pass `BatchExactlyOnce`, `BatchInOrder`, `ProducerPlaceAgrees`, `BatchWhole` (no other entry holds part of a batch written as one entry), `OffsetNeverReused` (two members never give one offset to two records). 474,762 distinct states, 54 s (run 49135603605) |
| `FelixRaftBatchWholeTrim.cfg` | `FelixRaftBatchWhole.cfg` with one producer, a trim floor that can rise inside a batch entry, and one crash inside an install's reset; a purge removes only entries whose every offset is below the floor | pass the same and `PurgeKeepsFloor` (26,314 distinct states, 4 s, run 49135603605) |
| `FelixRaftBatchWholeSnapOffByEntry.cfg` | a purge advances the snapshot's next offset by one per record entry | violate `OffsetNeverReused`: past a batch of two, the member numbers the next entry one low |
| `FelixRaftBatchWholeTrimByIndex.cfg` | a purge reads the trim floor as an index | violate `PurgeKeepsFloor`: a floor inside a batch of two at index 1 removes the whole entry |
| `FelixRaftBatchWholeInstallWithoutTable.cfg` | an install past a batch entry gives the base and not the table | violate `ProducerPlaceAgrees`: the member places the re-send as new |
| `FelixRaftBatchWholeReachPurge.cfg` | witness: a member purges or installs past a batch entry | violate `NeverPurgesPastBatch` |
| `FelixRaftBatchWholeTrimReachInside.cfg` | witness: the trim floor falls inside a batch entry a member holds | violate `NeverTrimsInsideBatch` |
| `FelixRaftBatchWholeTableAtApply.cfg` | the leader's table reads committed entries only; no change of leader | violate `BatchExactlyOnce`: a send that arrives while the first is in flight is written too (13 distinct states, run 49156029661) |
| `FelixRaftBatchWholeHeldBeforeCommit.cfg` | a send is answered as held while its batch entry is uncommitted | violate `BatchExactlyOnce`: a batch is acknowledged with nothing committed (4 distinct states, run 49156029661) |
| `FelixRaftBatchWholeResetCrashDropsTable.cfg` | the install taken in the code's two durable steps with one crash between them, and the save does not keep the carried table | violate `BatchExactlyOnce`: a reset finished after the crash leaves the member with the base and no table, and it writes an unanswered batch again (114 distinct states, run 49156029661) |
| `FelixRaftGroups.cfg` | `FelixRaftGroups.tla`: two members, one group over two records, one change of leader, four entries; every rule on | pass `NoSkip`, `RedrivenOwed`, `IfNewKeepsServed`, `TrackerHeard`, `AckedStaysSettled` (28,282,982 distinct states, 62.4M generated, 10 minutes on a four-core CI runner) |
| `FelixRaftGroupsTwoChanges.cfg` | the same with two changes of leader, so a member leads, loses the term and leads again | pass the same (71,877,830 distinct states, 192.0M generated, 26 minutes on a four-core CI runner) |
| `FelixRaftGroupsNoCreationIndex.cfg` | apply ignores the creation token | violate `NoSkip`: an advance decided before a seek lands after it and moves the cursor over a record the new incarnation never read |
| `FelixRaftGroupsNoDeleteWatermark.cfg` | an entry naming an absent group is never dropped | violate `NoSkip`: an advance decided before a delete lands after it and recreates the group past a record |
| `FelixRaftGroupsStaleByHydrateIndex.cfg` | the earlier rule: drop any entry whose tracker hydrated before the shard's last delete | violate `RedrivenOwed`: another group's delete silences this group's tracker, so its dead letter of a redriven record is dropped and nothing owes the record |
| `FelixRaftGroupsNoRefreshOnDrop.cfg` | the leader keeps a tracker whose entries apply drops | violate `TrackerHeard`: a group with nothing committed hydrates, another group's delete commits, and the tracker's dead letter lands after it and is dropped while the tracker serves on |
| `FelixRaftGroupsNoRedrivenSet.cfg` | a redrive deletes the dead letter and owes the record in memory only | violate `NoSkip`: a record below the cursor is in no set |
| `FelixRaftGroupsDeadAfterAdvance.cfg` | a dead letter is proposed in any order with the advance over it | violate `NoSkip`: the advance commits first and the record is in no set |
| `FelixRaftGroupsAckAheadInMemory.cfg` | an ack above a gap is kept in the leader's tracker and answered at once | violate `AckedStaysSettled`: after a change of leader the new tracker hydrates from a table that never heard of the ack and hands the record out again |
| `FelixRaftGroupsIfNewTableOnly.cfg` | if_new checks the table only | violate `IfNewKeepsServed`: a new group with a record handed out and nothing committed is moved |
| `FelixRaftGroupsTrackerAcrossTerms.cfg` | a member keeps its tracker across terms; two changes of leader | violate `RedrivenOwed`: a member leading again serves from a tracker that misses a redrive committed in between |
| `FelixRaftGroupsHydrateBeforeApply.cfg` | the leader decides from a prefix of the committed log it has applied | violate `RedrivenOwed`: the tracker misses a committed redrive |
| `FelixRaftGroupsUserOpsBeforeOwnApply.cfg` | hydrate, redrive and seek do not wait for the leader's own entries in flight | violate `RedrivenOwed`: a seek's tracker misses a redrive the leader proposed just before it |
| `FelixRaftGroupsLeaderClaims.cfg` | claims on, setting `leader`: two members, two records, one change of leader, one refusal, two ack retries, seeks to 1 or 3, four entries | pass the five above and `OneHolderPerTerm`, `DurableExclusive`, `AttemptsKept`, `DeliveriesBounded`. Not run on pull requests: no violation in three hours on a CI runner (at least 186,356,294 distinct states at depth 23, 64M queued, run 47207121536). It finishes on a 16-core box: pass, 282,847,997 distinct states, depth 39, 1 h 34 min (c2d-highmem-16, 2026-12-13, #3697) |
| `FelixRaftGroupsLeaderClaimsThreeEntries.cfg` | the same with three entries and one ack retry, the scope pull requests check | pass the same (3,548,633 distinct states, 9.1M generated, 4 minutes on a four-core CI runner). Every refusal stays in scope. A retry answered OK before the first ack is durable does not fit in three entries: it needs a redrive of a record below the cursor, four entries and depth 19, so `AckRetry` checks it |
| `FelixRaftGroupsDurableClaims.cfg` | `LeaderClaims` with setting `durable` and one ack retry | pass the same (846,589 distinct states, 2.1M generated, 32 seconds) |
| `FelixRaftGroupsDurableClaimsTwoChanges.cfg` | `durable`, two changes of leader, seek and delete only | pass the same (417,900 distinct states, 35 seconds) |
| `FelixRaftGroupsSwitchToLeader.cfg` | starts `durable`, switches to `leader` once, five entries | pass the same (190,491 distinct states, 15 seconds) |
| `FelixRaftGroupsSwitchToDurable.cfg` | starts `leader`, switches to `durable` once | pass the same (193,846 distinct states, 17 seconds) |
| `FelixRaftGroupsHandOverAttempts.cfg` | `leader`, one planned transfer that writes the standing claims and the counts of records delivered and no longer held, two changes | pass the same (182,904 distinct states, 12 seconds) |
| `FelixRaftGroupsHandOver.cfg` | the hand-over writes the standing claims only (#3542) | violate `DeliveriesBounded`: a first delivery lapses before the fence, the next leader delivers it as attempt 1 again, and the planned change is not counted |
| `FelixRaftGroupsDropTrackerInTerm.cfg` | a refused proposal drops the tracker while the term lasts | violate `OneHolderPerTerm`: the next poll hydrates from a table that has none of its claims and hands a held record out again |
| `FelixRaftGroupsNoUntrackOnSeek.cfg` | apply leaves the tracker alone when a seek answered unsettled lands | violate `OneHolderPerTerm`: it serves the old incarnation, its next write is dropped, and a fresh tracker hands out a record it still holds |
| `FelixRaftGroupsAnswerBeforeClaim.cfg` | `durable` answers a poll before its claim applies | violate `DurableExclusive`: a change of leader drops the claim and the next leader hands the record out while the first claim stands |
| `FelixRaftGroupsAttemptsFromEntriesOnly.cfg` | after a switch to `leader`, hydrate counts from attempts entries only | violate `AttemptsKept`: a retry counted in a durable claim is forgotten |
| `FelixRaftGroupsFlushBeforeDrain.cfg` | the hand-over writes claims before the polls in flight are done | violate `DeliveriesBounded`: a poll hands a record out after the write and the next leader delivers it as attempt 1 again |
| `FelixRaftGroupsUnfenceInMemory.cfg` | the leader holds claims in memory again after the fence times out | violate `DeliveriesBounded`: the transfer completes and the next leader delivers a record as attempt 1 again |
| `FelixRaftGroupsLeaderClaimsTwoChanges.cfg` | `leader`, two records, two unplanned changes of leader, two attempts, four entries | pass the same (30,516,869 distinct states, 98.1M generated, 38 minutes on a four-core CI runner) |
| `FelixRaftGroupsLeaderClaimsTwoChangesSmall.cfg` | the same over one record | pass the same (390,290 distinct states, 18 seconds) |
| `FelixRaftGroupsLeaderClaimsRounds.cfg` | `leader`, one record, six entries and redrives: retried, dead-lettered, redriven, retried again | pass the same (4,495 distinct states, 3 seconds) |
| `FelixRaftGroupsDurableClaimsRounds.cfg` | the same with setting `durable` | pass the same (2,661 distinct states, 2 seconds) |
| `FelixRaftGroupsReachSecondRound.cfg` | witness: in `LeaderClaimsRounds`' scope a redriven record's retry writes its count again | violate `NeverSecondRound` |
| `FelixRaftGroupsTransferOps.cfg` | `leader`, two records, two attempts, one switch, one planned transfer and seeks, six entries | not registered: no violation in six hours on a CI runner (263M distinct states, queue still growing) |
| `FelixRaftGroupsTransferOpsSmall.cfg` | the same over one record and five entries | pass the same (501,393 distinct states, 23 seconds) |
| `FelixRaftGroupsTransferOpsTwoChanges.cfg` | `TransferOpsSmall` with two changes of leader, so a switch, a planned transfer and an unplanned change meet in one run | pass the same (3,147,706 distinct states, 9.2M generated, 3 minutes on a four-core CI runner) |
| `FelixRaftGroupsTransferOpsTwoChangesRefusals.cfg` | the same with one refused proposal | pass the same with one ack retry (41,376,152 distinct states, 127.1M generated, 52 minutes on a four-core CI runner) |
| `FelixRaftGroupsAckRetry.cfg` | `AckRefusedSettled` with every rule on: one record, redrives, one refusal, one ack retry, four entries | pass the same. It is the passing side of `AckRefusedSettled`, which violates `AckedStaysSettled` at depth 19 under the same one-retry bound. One retry is enough for that trace; more only repeat the same interleaving with further `ack` entries, which the fold applies idempotently |
| `FelixRaftGroupsAckRefusedSettled.cfg` | a refused ack leaves the tracker settled | violate `AckedStaysSettled`: a redriven record below the cursor is acked and refused, the retry has nothing to write and is answered, and the next leader hands the record out again |
| `FelixRaftGroupsAckDeadLetter.cfg` | an ack of a dead letter is answered OK with nothing written | violate `AckedStaysSettled`: the cursor passes a dead letter, an ack of it is taken as a duplicate, and a redrive hands it out again |
| `FelixRaftGroupsDurableFirstCountLost.cfg` | a `durable` hydrate ignores a claim's count of 1 | violate `DeliveriesBounded`: the next leader delivers a first delivery as attempt 1 again although its claim was committed |
| `FelixRaftGroupsStaleAckFinishesRedrive.cfg` | an ack of a redriven record not delivered since the redrive is taken | violate `RedriveDelivered`: an ack from before the dead letter finishes the redrive |
| `FelixRaftGroupsRestoredClaimDelivers.cfg` | a restored claim or count counts as a delivery since the redrive; one record, `durable`, one poll that gives up after its claim is appended, six entries | violate `RedriveDelivered`: the poll gives up, its claim commits, the next leader restores it and takes an ack from before the dead letter |
| `FelixRaftGroupsPollGivesUp.cfg` | the same with only the tracker's own hand-outs counting | pass every invariant but `IfNewKeepsServed` (no seeks) |
| `FelixRaftGroupsPollGivesUpRetry.cfg` | `PollGivesUp` with two attempts and seven entries, so the restored claim lapses and the record goes out again at a count above the rebuilt one | pass the same |
| `FelixRaftGroupsPollGivesUpLeader.cfg` | `PollGivesUp` for a `leader` group with two attempts, so the poll that gives up writes an attempts entry | pass the same |
| `FelixRaftGroupsSwitchClaimsOnly.cfg` | `TransferOpsSmall` with a switch to `durable` writing the standing claims only | violate `DeliveriesBounded`: a first delivery lapses under `leader`, the switch writes nothing for it, the durable leader's hand-over writes nothing, and after the transfer the record goes out as attempt 1 again |
| `FelixRaftStreamPurge.cfg` | `FelixRaftStreamPurge.tla`: three voters, four entries, two trims, one change of leader, one restart, one re-form; every rule on | pass `NoReadBelowFloor`, `NoAckedLoss`, `PurgeBelowFloor`, `AppliedCoversPurge`, `TablesAgree`, `HeadersAgree`, `OffsetNeverReused`, `CatchUpPossible`. Not registered, run by dispatch: over 80M distinct states and unfinished after 45 minutes on a build box |
| `FelixRaftStreamPurgeSmall.cfg` | the same with three entries | pass the same (13,827,652 distinct states, 69.2M generated, 3.6 minutes with 10 workers on a shared 32-core box) |
| `FelixRaftStreamPurgeLearner.cfg` | three voters and a learner, four entries, one change of leader, one restart, no re-form | pass the same. Not registered, run by dispatch: over 60M distinct states and unfinished after 45 minutes |
| `FelixRaftStreamPurgeLearnerSmall.cfg` | the same with three entries | pass the same (7,979,726 distinct states, 55.8M generated, 100 seconds) |
| `FelixRaftStreamPurgeLearnerReform.cfg` | three voters and a learner, three entries, two trims, one change of leader, one restart, one re-form | pass the same. Not registered, run by dispatch: over 68M distinct states and unfinished after 45 minutes |
| `FelixRaftStreamPurgeLearnerReformSmall.cfg` | the same with one trim and no change of leader | pass the same (45,082,276 distinct states, 261.8M generated, 5.6 minutes) |
| `FelixRaftStreamPurgeNoCap.cfg` | the leader purges past a member's match | pass the same: the cap is not a safety rule. Not registered, run by dispatch: over 84M distinct states and unfinished after 45 minutes |
| `FelixRaftStreamPurgeNoCapSmall.cfg` | the same with three entries | pass the same (16,369,637 distinct states, 81.9M generated, 3.5 minutes) |
| `FelixRaftStreamPurgeFive.cfg` | three voters, five entries, one restart, no change of leader, no re-form, no cap | pass the same. Not registered, run by dispatch: over 67M distinct states and unfinished after 45 minutes |
| `FelixRaftStreamPurgeFourSmall.cfg` | the same with four entries | pass the same (4,526,442 distinct states, 26.8M generated, 47 seconds) |
| `FelixRaftStreamPurgeFiveReform.cfg` | three voters, five entries, one re-form, no restart, no cap | pass the same. Not registered, run by dispatch: over 84M distinct states and unfinished after 45 minutes |
| `FelixRaftStreamPurgeFourReformSmall.cfg` | the same with four entries | pass the same (43,521,359 distinct states, 200.7M generated, 4.2 minutes) |
| `FelixRaftStreamPurgeTwoReforms.cfg` | three voters and a learner, three entries, one restart, two re-forms: the floor a re-form carries is read by the next | pass the same. Not registered, run by dispatch: out of heap on a build box |
| `FelixRaftStreamPurgeTwoReformsSmall.cfg` | the same with two entries | pass the same (9,235,335 distinct states, 45.3M generated, 2.6 minutes on a loaded box) |
| `FelixRaftStreamPurgeTwoReformsWrite.cfg` | three voters, no learner, four entries, two trims, no restart, two re-forms: a write and a trim fit between the re-forms | pass the same. Not registered, run by dispatch: over 88M distinct states and unfinished after 13 minutes on a build box |
| `FelixRaftStreamPurgeLearnerReformInstall.cfg` | `LearnerReformSmall` without the leader's cap and without a restart, so the learner installs before the re-form | pass the same (10,979,767 distinct states, depth 32, 14 minutes on a hosted runner). Not registered, run by dispatch |
| `FelixRaftStreamPurgePastFloor.cfg` | a purge bounded by the applied entry, not by floor - 1 | violate `NoAckedLoss`: a record at or above the floor is purged |
| `FelixRaftStreamPurgeInstallAboveFloor.cfg` | the snapshot at the applied entry, and a member installs any snapshot ahead of it | violate `NoAckedLoss`: the member skips records it was never sent |
| `FelixRaftStreamPurgeSnapAtApplied.cfg` | the snapshot at the applied entry, install rule kept, leader cap kept | violate `CatchUpPossible`: a follower purges past a slow member, leads, and the member refuses every snapshot |
| `FelixRaftStreamPurgePastMatch.cfg` | the same without the cap and with no change of leader | violate `CatchUpPossible` |
| `FelixRaftStreamPurgeTablesAtApplied.cfg` | the snapshot at the purge point carries the current tables | violate `TablesAgree`: entries above the purge point are applied twice |
| `FelixRaftStreamPurgeReformEntries.cfg` | a re-form reads a copy's last entry only | violate `OffsetNeverReused`: a copy that just installed a snapshot reads as empty |
| `FelixRaftStreamPurgeReformNoFloorTwice.cfg` | two re-forms, the second reads a floor only from a copy that installed or whose log reaches it, not from one the first re-form carried it into | violate `OffsetNeverReused`: the second re-form gives out offsets below the carried floor again. One re-form passes at these bounds (`FelixRaftStreamPurgeReformNoFloorOnce.cfg`) |
| `FelixRaftStreamPurgeReformNoFloor.cfg` | a re-form reads the last entry and the purged id, not the floor | violate `OffsetNeverReused`: offsets below an installed floor are given out again |
| `FelixRaftStreamPurgeReformKeepsOwnFloor.cfg` | a re-form leaves each copy its own floor; a learner installs | violate `NoReadBelowFloor`: the new leader serves below the learner's floor |
| `FelixRaftStreamPurgeReformFloorNotStored.cfg` | the re-form raises the floor in memory, not in the snapshot; learner, restart | violate `NoReadBelowFloor`: after a restart the copy serves below the floor |
| `FelixRaftStreamPurgeReachInstall.cfg` | witness: a member that installed a snapshot leads and serves | violate `NeverServesAfterInstall` |
| `FelixRaftStreamPurgeReachPurge.cfg` | witness: a member purges past a record | violate `NeverPurgesARecord` |
| `FelixRaftStreamPurgeReachTrimPurge.cfg` | witness at the bounds of `FelixRaftStreamPurgeFive.cfg`: a purge drops a trim entry | violate `NeverPurgesATrim` |
| `FelixRaftStreamPurgeReachWriteAfterReform.cfg` | witness at the bounds of `FelixRaftStreamPurgeFiveReform.cfg`: a write follows a re-form | violate `NeverWritesAfterReform` |
| `FelixRaftStreamPurgeReachPurgeAfterReform.cfg` | witness at the same bounds: a purge follows a re-form | violate `NeverPurgesAfterReform` |
| `FelixRaftStreamPurgeReformNoFloorOnce.cfg` | the bounds of `ReformNoFloorTwice` with one re-form: the control | pass the same. Not registered, run by dispatch: about 43 minutes in CI, too long for a PR shard |
| `FelixRaftStreamPurgeReachTrimPurgeFour.cfg` | witness at the bounds of `FourSmall.cfg`: a purge drops a trim entry | violate `NeverPurgesATrim` |
| `FelixRaftStreamPurgeReachWriteAfterReformFour.cfg`, `...ReachPurgeAfterReformFour.cfg` | witnesses at the bounds of `FourReformSmall.cfg`: a write, and a purge, follow a re-form | violate `NeverWritesAfterReform`, `NeverPurgesAfterReform` |
| `FelixRaftStreamPurgeReachWriteAfterReformTwo.cfg`, `...ReachPurgeAfterReformTwo.cfg` | witnesses at the bounds of `TwoReformsWrite.cfg`: a write, and a purge, follow a re-form | violate `NeverWritesAfterReform`, `NeverPurgesAfterReform` |
| `FelixRaftStreamPurgeReachWriteAndTrimBetweenReforms.cfg` | witness at the same bounds: a write and a trim land between the two re-forms | violate `NeverWriteAndTrimBetweenReforms` |
| `FelixRaftStreamPurgeReachRaiseBetweenReforms.cfg` | witness at the same bounds: a member applies a floor above the carried one before the second re-form | violate `NeverRaiseBetweenReforms` |
| `FelixRaftStreamPurgeReachTrimPurgeTwoReforms.cfg` | witness at the same bounds: a trim entry is purged in a history with two re-forms | violate `NeverPurgesATrimAfterTwoReforms` |
| `FelixRaftStreamPurgeReachInstallThenReform.cfg` | witness at the bounds of `LearnerReformInstall.cfg`: a learner installs a snapshot, then the group re-forms | violate `NeverInstallsThenReforms` |
| `FelixRaftStreamPurgeInstallLowersFloor.cfg` | `NoCap`'s bounds, the install storing the leader's snapshot as it is, steered by `FloorDropPath` to trims naming 3 then 4 | violate `OffsetNeverReused`: an install lowers a member's floor from 4 to 3, a restart keeps 3, and a re-form gives out offset 4 again (9,502,017 distinct states, 2.5 minutes with 4 workers) |
| `FelixRaftStreamPurgeInstallKeepsFloor.cfg` | the same history, the install keeping the higher floor | pass every invariant (30,733,729 distinct states, 16 minutes with 4 workers on a shared box). Not registered, run by dispatch |
| `FelixRaftStreamPurgeInstallKeepsFloorSmall.cfg` | `InstallKeepsFloor`'s bounds, steered by `LowerFloorPath`: two records, then trims naming 3 and 4 at offsets 3 and 4, and no restart or re-form before a lower-floor install | pass every invariant (112,075 distinct states, 1.75M generated, 42 seconds with 4 workers) |
| `FelixRaftStreamPurgeReachLowerFloorInstall.cfg` | witness at the same bounds: a member installs a snapshot carrying a floor below its own | violate `NeverInstallsLowerFloor` (9 seconds with 4 workers) |
| `FelixRaftStreamPurgeInstallLowersFloorSmall.cfg` | `InstallKeepsFloorSmall` with the install storing the leader's snapshot as it is | violate `OffsetNeverReused` (14 seconds with 4 workers) |
| `FelixRaftStreamPurgeInstallKeepsFloorLong.cfg` | `InstallKeepsFloorSmall` with a learner, five entries and two changes of leader, steered by `LowerFloorPath` | pass every invariant. Not registered, run by dispatch |
| `FelixRaftStreamPurgeReachRewrittenInstall.cfg` | witness at the same bounds: the installer leads and a member behind it installs the snapshot a lower-floor install rewrote | violate `NeverInstallsRewrittenSnap` (5 minutes with 8 workers, 1.29M distinct states) |
| `FelixRaftStreamPurgeInstallRefusesLowerFloor.cfg` | the same history, the member refusing a snapshot carrying a lower floor | violate `CatchUpPossible`: the new leader's snapshot is refused, so the member is stuck (1.7 minutes with 4 workers) |
| `FelixRaftStreamPurgeInstallRefusesLowerFloorSafe.cfg` | the same without `CatchUpPossible` | pass the safety invariants (30,733,729 distinct states, 18 minutes with 4 workers). Not registered, run by dispatch |
| `FelixRaftStreamPurgeNoCapSmallRefuse.cfg` | `NoCapSmall` with the refusal, without `CatchUpPossible` | pass the safety invariants (16,369,637 distinct states, 81.9M generated, 6 minutes with 4 workers) |
| `FelixRaftStreamPurgeNoCapRefuse.cfg`, `...TwoReformsRefuse.cfg` | `NoCap` and `TwoReforms` with the refusal, without `CatchUpPossible` | pass the safety invariants. Not registered, run by dispatch |
| `FelixRaftCond.cfg` | `FelixRaftCond.tla`: three members, three terms, logs up to five entries, one plain publish, one membership entry, three conditional publishes (two naming offset 2, one offset 3); each member decides `kept` from the entry and its index | pass `CondKeptAtExpected`, `OneKeptPerOffset`, `MembersAgree`, `AnswersHold` (169,456,277 distinct states, depth 34, 24 minutes with 12 workers on a 32-core machine, recorded for an earlier version of the model). Not registered: it has since outgrown a CI runner's six hours (350,740,196 distinct states at depth 31 when cut off, run 48457207252), so `FelixRaftCondTwoTerms.cfg` is the check CI runs |
| `FelixRaftCondTwoTerms.cfg` | the same with two terms | pass the same (18,646,633 distinct states, depth 30, 3 minutes with 12 workers on a 32-core machine) |
| `FelixRaftCondLeaderDecides.cfg` | the leader decides `kept` from its guess of the next index when the publish arrives, and followers copy it | violate `CondKeptAtExpected`: a membership entry lands between the guess and the append, and the record is kept one index past its offset |
| `FelixRaftCondLeaderDecidesNoMembers.cfg` | the same with no membership entry | pass the same as `FelixRaftCond.cfg` (101,575,424 distinct states, depth 36, 23 minutes with 8 workers on a 32-core machine): the membership entry is what breaks the guess |
| `FelixRaftCondReachAnswers.cfg` | witness, one term: one conditional publish is answered "ok" and another "mismatch" | violate `NeverOkAndMismatch` |
| `FelixRaftCondPrecondition.cfg` | `Pre = "on"`, backstop off (#3498, `docs/raft-conditional-precondition-design.md`): a conditional publish waits in the leader's queue and, at its head, is appended only if the log ends right before its expected offset in the leader's term, else dropped with nothing appended and answered "mismatch" once the refusing leader has committed the log it checked; two terms, otherwise as `FelixRaftCond.cfg` | pass `CondKeptAtExpected`, `OneKeptPerOffset`, `MembersAgree`, `AnswersHold`, `RefusedNeverAppended`, `RefusedOnlyOnMismatch`, `MismatchCommitted` (145,145,540 distinct states, 2 h 42 min on a CI runner, run 46948651525) |
| `FelixRaftCondPreconditionMerged.cfg` | a plain publish queued just ahead of a conditional one shares its write, checked before the plain entry | violate `CondKeptAtExpected`: the plain entry takes the expected offset and the record is kept one past it |
| `FelixRaftCondPreconditionEarlyAnswer.cfg` | a refusal is answered at once | violate `MismatchCommitted`: a publish expecting 3 is refused behind a new leader's uncommitted blank and answered with the commit index at 0 |
| `FelixRaftCondPreconditionReachRefused.cfg` | witness, one term: a refusal by the precondition is answered | violate `NeverRefusalAnswered` |
| `FelixRaftCondPreconditionReachOk.cfg` | witness, one term: a conditional publish is answered "ok" under the precondition | violate `NeverOk` |
| `FelixRaftCondPreconditionNever.cfg` | the check never matches | violate `RefusedOnlyOnMismatch`: a publish whose log ends right before its offset is refused |
| `FelixRaftCondPreconditionStale.cfg` | three terms, no `expect_leader`: a leads term 1 with log [b1] and queues a publish expecting 3, b campaigns in term 2, a wins term 3 with log [b1, b3], and the publish is checked against a log id in term 1 | violate `RefusedOnlyOnMismatch`: refused although the log ends right before its offset. It breaks only that invariant: the harm is a wrong refusal, and no record lands off its offset. The queue keeps each write's admission term across a change of term |
| `FelixRaftCondPreconditionThreeTerms.cfg` | `FelixRaftCondPrecondition.cfg` with three terms, so a write admitted in term 1 can reach RaftCore after its member wins term 3; no plain publish, no membership entry, logs up to four entries | pass the same: 15,532,381 distinct states in 14 min on a CI runner (run 47011085189). At five entries with a membership entry it did not finish in 7 h |
| `FelixRaftCondPreconditionThreeTermsStale.cfg` | the same size with `Pre = "stale"` | violate `RefusedOnlyOnMismatch`, so the small model still reaches a write admitted in term 1 meeting RaftCore in term 3 |
| `FelixRaftIdempotentReachHeld.cfg` | witness: a re-send to the next leader is answered as held from the earlier leader's entries | violate `NeverHeldByLaterLeader` |
| `FelixRaftIdempotentWhole.cfg` | `FelixRaftIdempotent.tla`: three members, three terms, logs up to five entries, one producer with two batches of one or two records, the second started once the first is written, either re-sent to any leader at any time; every leader writes a new batch as one entry (`WholeFrom = 1`) and places a send by the producer table read from its whole log | pass `NoDuplicate`, `AckedWhole`, `InOrder`, `MembersAgree`(32,578,344 distinct states, depth 41, 24 min 52 s, run 49156029661) |
| `FelixRaftIdempotentWholeMemory.cfg` | `FelixRaftIdempotentWhole.cfg` with the table kept in the leader's memory | violate `NoDuplicate`: whole entries do not make a forgotten table safe |
| `FelixRaftIdempotentWholeSnapshot.cfg` | `FelixRaftIdempotentWhole.cfg` with two terms and one purge (`MaxPurges <- MaxPurgesOne`): a member purges at or past a batch entry and writes its producer table there, and a leader that purged what a follower needs installs its snapshot, table included | pass the same and `TableFromSnapshot` (each member's table, read from its snapshot and what it holds above it, is the table of its whole committed prefix). 7,892,917 distinct states, 7 min 40 s on a CI runner (run 49135603605) |
| `FelixRaftIdempotentWholeSnapshotNoTable.cfg` | one term, an install that gives the base and not the table | violate `TableFromSnapshot` |
| `FelixRaftReads.cfg` | `FelixRaftReads.tla`: `FelixRaft.tla` with one `Quorum` read, three brokers, two terms, one write, one crash; the read takes the open term, a read-index round fixes its bound at max(the term's blank entry, the commit index), the broker applies the bound, then takes its value | pass `NoStaleRead`, `LeaderCompleteness`, `StateMachineSafety` (5.7M distinct states, 8 min) |
| `FelixRaftReadsWritten.cfg` | the same with writes answered on a written majority before their commit, no crash, one term (two terms passed 83M distinct states without finishing); the read bound also covers the newest answered write | pass `NoStaleRead` (0.1M distinct states, 9 s) |
| `FelixRaftReadsNoRound.cfg` | the round skipped | violate `NoStaleRead`: a deposed leader answers without its successor's write |
| `FelixRaftReadsNoBlankBarrier.cfg` | a read served before the term opened, its bound the commit index alone | violate `NoStaleRead`: a new leader reads before it learned what its predecessor committed |
| `FelixRaftReadsSkipsAnswered.cfg` | written-majority answers, the bound left at the read index; one term | violate `NoStaleRead`: an answered write above the commit index is missed |
| `FelixRaftSessionsSubscriber.cfg` | `FelixRaftSessions.tla`: a subscriber reading up to what any broker that believes it leads applied, resuming by offset; checked against the open leader no broker has outvoted; two terms, two writes, one crash | pass `NoLostDelivery`, `OffsetNeverReused` (16.1M distinct states, 24 min) |
| `FelixRaftSessionsPastCommit.cfg` | the subscriber reads past the commit index | violate `NoLostDelivery` |
| `FelixRaftSessionsGroup.cfg` | one group commit, proposed in the term its coordinator has open and answered once applied as the entry that term wrote; two terms, one crash | pass `NoStaleGroupCommit` (1.7M distinct states, 2 min) |
| `FelixRaftSessionsGroupAckOnWrite.cfg` | the commit answered once in the coordinator's own log | violate `NoStaleGroupCommit` |
| `FelixRaftSessionsGroupIgnoresTerm.cfg` | the commit answered once applied past its index, whatever entry holds it | violate `NoStaleGroupCommit`: the next leader's entry took the offset |
| `FelixRaftIdentity.cfg` | `FelixRaftIdentity.tla`: three brokers, two terms, one write, one membership change, one fault that empties the shard directory or loses the root | pass `OneLeaderPerTerm`, `LeaderCompleteness`, `StateMachineSafety`, `AckedSurvive`, `AckedHeldByLeader` (0.2M distinct states) |
| `FelixRaftIdentityBatched.cfg` | the same faults plus the relaxed-fsync crash, with the batched log mark the broker ships; no restore, so the mark never moves | pass the same (0.2M distinct states) |
| `FelixRaftIdentityRelaxedCrash.cfg` | the fault is a relaxed-fsync crash: the storage id rotates and the directory rotates its copy when opened | pass the same (0.1M distinct states) |
| `FelixRaftIdentityRootRestore.cfg` | the whole root goes back to a backup from an earlier run; the incarnation check catches it | pass the same (0.8M distinct states) |
| `FelixRaftIdentityRootRestoreSameRun.cfg` | the same, and the backup may be from the run the restore interrupts. The machine stayed up, so the run witness holds the root sequence | pass the same (1.6M distinct states) |
| `FelixRaftIdentityRootRestoreNoWitness.cfg` | the same after a machine restart, so no witness is left: the root goes back after the control plane heard its last sequence | pass the same (8.7M distinct states) |
| `FelixRaftIdentityRootRestoreBatched.cfg` | the same-run restore with a witness and the batched log mark, a mark interval after the last append | pass the same (11.8M distinct states) |
| `FelixRaftIdentityWipeThenRootRestore.cfg` | two faults on one broker: the directory is emptied, then the root goes back to a backup taken in the same run, before the wipe or after it. The new copy stays a learner, so this shows the votes since the backup are caught, not the new copy's own mark write | pass the same (7.4M distinct states) |
| `FelixRaftIdentityRootRestoreNoSequence.cfg` | the gate does not compare the root sequence: a backup of the current run reads as a crash and its copy votes twice in a term | violate `OneLeaderPerTerm` (issue #2303) |
| `FelixRaftIdentityRootRestoreUnheard.cfg` | no witness, and the root goes back before the control plane heard its last sequence | violate `OneLeaderPerTerm`: the residual the design names (issue #2303, Questions, 12) |
| `FelixRaftIdentityRootRestoreYoung.cfg` | a witness, the batched log mark, and the root goes back inside the mark interval | violate `AckedHeldByLeader`: the residual the design names (Questions, 11) |
| `FelixRaftIdentityDirRestore.cfg` | one shard directory goes back, older log or vote or both, a mark interval after the last append, batched mark | pass the same (2.2M distinct states) |
| `FelixRaftIdentityMarkExact.cfg` | one shard directory goes back at any time, exact mark (still selectable, not the default) | pass the same (0.6M distinct states) |
| `FelixRaftIdentityMarkBatched.cfg` | the same bounds with the batched mark: the copy votes for a candidate that lacks an acknowledged record | violate `AckedHeldByLeader`: the residual the design accepts (Questions, 11) |
| `FelixRaftIdentityWipeThenRestore.cfg` | two faults on one broker: the directory is emptied, then an older directory with the old copy id is put back | pass the same (3.0M distinct states) |
| `FelixRaftIdentityWipeKeepsId.cfg` | a member made in an empty directory takes the old id | violate `LeaderCompleteness` |
| `FelixRaftIdentityNoRestoreCheck.cfg` | a restored root keeps its storage id, so the copy keeps its id with an older log and vote | violate `LeaderCompleteness` |
| `FelixRaftIdentityNoStorageIdCheck.cfg` | a copy cut short by a relaxed-fsync crash keeps its id | violate `LeaderCompleteness` |
| `FelixRaftIdentityNoVoteMark.cfg` | a directory restored to an older vote with the same log votes twice in a term | violate `OneLeaderPerTerm` |
| `FelixRaftIdentityVoteBeforeMark.cfg` | the vote is answered before its mark is synced, and the directory goes back in between | violate `OneLeaderPerTerm` |
| `FelixRaftIdentityMarkForgetsCopy.cfg` | the marks are reset at a rotation and the old directory, put back, passes them | violate `LeaderCompleteness` (issue #2303) |
| `FelixRaftIdentityRejoins.cfg` | witness: a rotated copy is swapped in by a committed membership change | violate `NeverRejoins` |
| `FelixRaftIdentityRejoinLeads.cfg` | witness: a rotated copy, a voter again, wins an election | violate `NeverRotatedLeads` |
| `FelixRaftIdentityRestoreCaught.cfg` | witness: a restored directory is caught and rotated | violate `NeverRotates` |
| `FelixRaftIdentityRootRestoreCaught.cfg` | witness: a restored root is caught and rotated | violate `NeverRotates` |
| `FelixRaftIdentityRootRestoreSameRunCaught.cfg` | witness: with no restart, a root restored in its own run is caught by the root sequence and rotated | violate `NeverRotates` |
| `FelixRaftIdentityRootRestoreNoWitnessCaught.cfg` | witness: the same with no run witness, so the control plane's copy of the sequence caught it | violate `NeverRotates` |
| `FelixRaftPledge.cfg` | `FelixRaftPledge.tla`: three voters, two terms, logs of up to two entries, one unclean and one clean stop, two designations, every rule on | pass `OneLeaderPerTerm`, `OneVotePerTerm`, `GrantDurable`, `NoStaleAppend`, `LeaderCompleteness`, `StateMachineSafety`, `LeaseExclusive` (17 min) |
| `FelixRaftPledgeSkipSave.cfg` | the same with the committed-vote save skipped; a clean stop writes the vote it holds to the ballot | pass the same (39 min, a job of its own) |
| `FelixRaftPledgeLiteral.cfg` | a clean stop voids unused pledges and writes no ballot, with the committed-vote save kept | pass the same (18 min) |
| `FelixRaftPledgeReachGrant.cfg` | witness: a voter grants from its pledge, with no fsync | violate `NeverPledgedGrant` |
| `FelixRaftPledgeReachFree.cfg` | witness: a leader wins on pledged grants alone | violate `NeverFreeElection` |
| `FelixRaftPledgeReachAdopt.cfg` | witness: an unclean start adopts a pledge as a vote it gave | violate `NeverAdopts` |
| `FelixRaftPledgeFromPending.cfg` | a grant rests on a pledge that is written but not synced | violate `GrantDurable` |
| `FelixRaftPledgeRefreshRace.cfg` | a grant rests on the synced pledge while a refresh naming another successor is still unsynced | violate `GrantDurable` |
| `FelixRaftPledgeRestartIgnores.cfg` | an unclean start does not adopt its pledge | violate `NoStaleAppend` |
| `FelixRaftPledgeJournalWinsTie.cfg` | at one term the pledge beats the ballot at a start | violate `OneVotePerTerm` |
| `FelixRaftPledgeVoidGranted.cfg` | a clean stop voids the pledge its vote came from and writes no ballot | violate `GrantDurable` |
| `FelixRaftPledgeLiteralSkipSave.cfg` | three terms: a clean stop voids unused pledges and writes no ballot, with the committed-vote save skipped | violate `GrantDurable` |
| `FelixRaftPledgeIgnoreLease.cfg` | a pledged grant ignores the voter's lease promise | violate `LeaseExclusive` |
| `FelixRaftPledgeStandAtOnce.cfg` | the successor stands while it still promises its leader | violate `LeaseExclusive` |
| `FelixRaftPledgeHoldLetsAdopted.cfg` | the start hold lets an adopted pledge's candidate through | violate `LeaseExclusive` |
| `FelixRaftHorizon.cfg` | `FelixRaftHorizon.tla`: three relaxed voters, two terms, two writes, two power cuts, precise horizons, every rule on | `OneLeaderPerTerm`, `LogMatching`, `LeaderCompleteness`, `StateMachineSafety`, `CommittedHeld`, `VouchCovered`, `HorizonNeverLeads`: no violation in 60 min at 85M distinct states, unfinished; not registered |
| `FelixRaftHorizonSmall.cfg` | the same with no client write, under `PassView`: only each term's blank entry, so no log holds two entries of one term | pass the same (32 s) |
| `FelixRaftHorizonSlack.cfg` | slack horizons, one entry ahead | the same: no violation in 60 min at 76M distinct states, unfinished; not registered |
| `FelixRaftHorizonSlackSmall.cfg` | slack horizons with no client write, under `PassView`; gives up what `FelixRaftHorizonSmall.cfg` does | pass the same (7 min) |
| `FelixRaftHorizonMixed.cfg` | member c strict: it fsyncs before it reports | the same: no violation in 60 min at 56M distinct states, unfinished; not registered |
| `FelixRaftHorizonMixedSmall.cfg` | member c strict, no client write, under `PassView`; gives up what `FelixRaftHorizonSmall.cfg` does | pass the same (16 s) |
| `FelixRaftHorizonClean.cfg` | one power cut and one clean stop that lost unsynced data while down | the same: no violation in 60 min at 85M distinct states, unfinished; not registered |
| `FelixRaftHorizonCleanSmall.cfg` | the clean-stop case with no client write, under `PassView`; gives up what `FelixRaftHorizonSmall.cfg` does | pass the same (48 s) |
| `FelixRaftHorizonLong.cfg` | three terms, two writes: the pass twin of `FelixRaftHorizonLeaveOnLaterTerm.cfg` | the same: no violation in 60 min at 172M distinct states, unfinished; not registered |
| `FelixRaftHorizonSlackLong.cfg` | slack horizons (K=1), three terms, one write, under `PassView`: the pass twin of `FelixRaftHorizonIndexOnly.cfg` | the same: no violation in 60 min at 165M distinct states, unfinished; not registered |
| `FelixRaftHorizonReachEnter.cfg` | witness: a member starts in horizon mode | violate `NeverEntersHorizon` |
| `FelixRaftHorizonReachLeave.cfg` | witness: a member catches up and leaves horizon mode | violate `NeverLeavesHorizon` |
| `FelixRaftHorizonReachGrant.cfg` | witness: a member in horizon mode grants a vote | violate `NeverHorizonGrant` |
| `FelixRaftHorizonReachStale.cfg` | witness: a leader counts a report whose sender has since lost the entry | violate `NeverStaleCount` |
| `FelixRaftHorizonReachRecover.cfg` | witness: after two of three members lost power, a leader holding every commit is elected with a horizon-mode vote | violate `NeverAutoRecovers` |
| `FelixRaftHorizonNoHorizon.cfg` | `FelixRaftHorizonSmall.cfg` with no horizons, and no rotation after a power cut | violate `CommittedHeld` |
| `FelixRaftHorizonAfterReport.cfg` | `FelixRaftHorizonSmall.cfg`, but a member reports before its horizon covers the entry | violate `CommittedHeld` |
| `FelixRaftHorizonAgainstL.cfg` | `FelixRaftHorizonSmall.cfg`, but a member in horizon mode votes against its log alone | violate `CommittedHeld` |
| `FelixRaftHorizonMayLead.cfg` | `FelixRaftHorizonSmall.cfg`, but a member in horizon mode may stand | violate `HorizonNeverLeads` |
| `FelixRaftHorizonCleanNoCheck.cfg` | `FelixRaftHorizonCleanSmall.cfg`, but a start after a clean stop skips the horizon check | violate `CommittedHeld` |
| `FelixRaftHorizonSlackAgainstL.cfg` | `FelixRaftHorizonSlackSmall.cfg`, but a member in horizon mode votes against its log alone | violate `CommittedHeld` |
| `FelixRaftHorizonMixedAgainstL.cfg` | `FelixRaftHorizonMixedSmall.cfg`, but a member in horizon mode votes against its log alone | violate `CommittedHeld` |
| `FelixRaftHorizonIndexOnly.cfg` | three terms: a slack horizon covers by index alone | violate `CommittedHeld` |
| `FelixRaftHorizonLeaveOnLaterTerm.cfg` | three terms: any append from a later-term leader ends horizon mode | violate `CommittedHeld` |
| `FelixRaftPledgeHorizon.cfg` | `FelixRaftPledgeHorizon.tla`: both on one journal, three relaxed voters, two terms, one write, two power cuts, one designation, every rule on | `OneLeaderPerTerm`, `OneVotePerTerm`, `GrantDurable`, `NoStaleAppend`, `LeaderCompleteness`, `StateMachineSafety`, `CommittedHeld`, `VouchCovered`, `HorizonNeverLeads`: no violation in 60 min at 47M distinct states, unfinished; not registered |
| `FelixRaftPledgeHorizonSmall.cfg` | the same with no client write, the first term already won (`BootSpec`), no log fsync (`NoFlush`), under `PassView` | pass the same (7 min) |
| `FelixRaftPledgeHorizonReach.cfg` | witness: after two of three members lost power, the survivor wins on pledged grants alone, one from a member in horizon mode; constrained to the trace's shape (no flush, cuts after a commit, no second term before both cuts) | violate `NeverPledgedRecovery` |
| `FelixRaftPledgeHorizonIgnoresHorizon.cfg` | `FelixRaftPledgeHorizonSmall.cfg`, but a member in horizon mode honours its pledge against its log alone | violate `CommittedHeld` |
| `FelixRaftPledgeHorizonSuccessorStands.cfg` | `FelixRaftPledgeHorizonSmall.cfg`, but a successor in horizon mode stands on its own pledge | violate `HorizonNeverLeads` |
| `FelixRaftPlacement.cfg` | `FelixRaftPlacement.tla`: three voters and a spare broker, one term, one write, one move by the control plane (a learner entry and a `change_membership` call), no lost disk, every rule on. The change is openraft 0.10's direct one (`Direct`): growing or shrinking the voters is one entry behind the leader's barrier, a seat swap is joint | pass `OneLeaderPerTerm`, `LogMatching`, `LeaderCompleteness`, `StateMachineSafety`, `AckedSurvive`, `AckedOnDisk`, `OffsetNeverReused`, `DeliveredAgree`, `CommitNeverLowers` (439K distinct states, 2.5 minutes on a CI runner). With one term `LeaderCompleteness` has no earlier term to check, and with one write `OffsetNeverReused` has one record |
| `FelixRaftPlacementFailover.cfg` | the same with two terms and no write: a new leader finishes the move or acts on the target again | pass the election, log and commit checks (7.8M distinct states). With no write the Acked, Offset and Delivered checks have nothing to hold |
| `FelixRaftPlacementFull.cfg` | the same with two terms and the write | pass the same (39.3M distinct states, 160 minutes on a CI runner when it was written; 118,259,159 distinct states, depth 48, 3 h 43 min on a c2d-highmem-16, 2026-12-12, #3697); not registered, checked nightly, and the hosted six-hour limit now falls short of it. It still checks every change as joint (`Direct = FALSE`): with the direct change it did not finish in six hours (62.4M distinct states) |
| `FelixRaftPlacementFullC1.cfg` | `...Full.cfg` with one call instead of two | pass the same (11.3M distinct states, depth 37, 52 min on a CI runner); not registered, checked nightly |
| `FelixRaftPlacementReseat.cfg` | three brokers, two terms: one directory is wiped, the copy takes a new copy id and the leader swaps it in | pass the same (347K distinct states) |
| `FelixRaftPlacementShrink.cfg` | three brokers, two terms: a seat is removed, three voters become two, and the removed copy is deleted under the rule | pass the same (314K distinct states) |
| `FelixRaftPlacementMoveWipe.cfg` | the move in one term with one lost directory and the moved copy deleted under the rule | pass the same (5.7M distinct states) |
| `FelixRaftPlacementMoveWipeFull.cfg` | the same with two terms | not registered and not checked yet: unfinished after three hours on a CI runner, at 98M distinct states with 18.5M queued |
| `FelixRaftPlacementStale.cfg` | three brokers, one term, two target changes, and a leader that may act on the replaced target | pass the same (154K distinct states) |
| `FelixRaftPlacementStaleFull.cfg` | the same with two terms | pass the same (6.4M distinct states, an hour on a CI runner) |
| `FelixRaftPlacementSameId.cfg` | the metadata group's rejoin: three members, three terms, one write, one wipe; the member keeps its id, withholds its vote, answers no leader until every other member has given its term and then none below the highest, and votes again once caught up | pass the same |
| `FelixRaftPlacementSameIdCounted.cfg` | `SameId` without the floor: the wiped member answers a leader of any term | violate `AckedSurvive`: an acknowledged write is lost (#2365) |
| `FelixRaftPlacementSameIdFive.cfg` | five members, two terms, no write, with a rule the code does not use: a withheld member is not counted and there is no floor. A candidate holds the wiped member's vote and is one short, the member catches up with the older leader, votes again, and votes a second time in that term | violate `OneLeaderPerTerm`: not counting the member is not enough for five (1.65M distinct states, 7 min on a laptop) |
| `FelixRaftPlacementSameIdFiveFloor.cfg` | `SameIdFive` with the floor the code has | pass: the candidate gives its term, so the member never follows the older leader. Not registered: unfinished in 60 min on a CI runner (#2825) |
| `FelixRaftPlacementSameIdFiveFloorTwoWipes.cfg` | `SameIdFiveFloor` with a write and two lost volumes; each wiped member is told the other is withheld | expected to pass `OneLeaderPerTerm` and `AckedSurvive`: the rest of the quorum holds every term the pair promised. Not registered: unfinished after 2 h on a CI runner (14.4M distinct states, depth 20, dispatch 44442468320) |
| `FelixRaftPlacementFormFiveFloor.cfg` | five members on a first start with the floor, a write and a lost volume; late members are still withheld and empty | pass `OneLeaderPerTerm` and `AckedSurvive`: a withheld member's answer proves nothing, and only the members that vote prove the floor. Not registered: unfinished after 3 h 30 min on a CI runner (dispatch 44581623665) |
| `FelixRaftPlacementTwoWipesFloor.cfg` | three members with the floor and two lost volumes, past what three survive, with an operator waiver; the floor takes every term given, a withheld member's included | pass `AckedHeldSurvive`; `OneLeaderPerTerm` and `AckedSurvive` are not listed, since under the waiver the third alone may not hold the term the pair promised |
| `FelixRaftPlacementTwoWipesFloorVotersOnly.cfg` | the same with the floor taken from voting members only, dropping the term a withheld member follows | violate `AckedHeldSurvive`: the waived member serves a deposed leader, which acks a record the next leader drops (#2824) |
| `FelixRaftPlacementTwoWipesFloorBlock.cfg` | the same group with no waiver: each wiped member blocks past the tolerance | pass `OneLeaderPerTerm`, `AckedSurvive`, `AckedHeldSurvive` |
| `FelixRaftPlacementFormWaiverFloor.cfg` | `FormWaiver` with the floor: the waived slot never starts | pass: its silence is not an answer, so a wiped member never learns a floor |
| `FelixRaftPlacementSkipJoint.cfg` | `change_membership` writes the target in one entry | violate `OneLeaderPerTerm` |
| `FelixRaftPlacementNoWithhold.cfg` | a wiped member that keeps its id votes at once | violate `LeaderCompleteness` |
| `FelixRaftPlacementAnswerAnyId.cfg` | a wiped copy answers a request that names the copy id it replaced | violate `LeaderCompleteness` |
| `FelixRaftPlacementDeleteOnTarget.cfg` | a copy is deleted as soon as the target drops it, with one lost disk | violate `AckedOnDisk` |
| `FelixRaftPlacementTwoWipes.cfg` | two lost directories in a group of three: the bound, not a rule | violate `AckedOnDisk` |
| `FelixRaftPlacementReachMove.cfg` | witness: a seat moves to the spare broker | violate `NeverMoves` |
| `FelixRaftPlacementReachShrink.cfg` | witness: the voter set gets smaller | violate `NeverShrinks` |
| `FelixRaftPlacementReachDelete.cfg` | witness: a removed copy's directory is deleted | violate `NeverDeletes` |
| `FelixRaftPlacementReachReseat.cfg` | witness: a rotated copy is swapped in for its old id | violate `NeverReseats` |
| `FelixRaftPlacementReachWipedLeads.cfg` | witness: a wiped broker leads again under its new copy id | violate `NeverWipedLeads` |
| `FelixRaftPlacementReachVotesAgain.cfg` | witness: a member that kept its id through a wipe votes again | violate `NeverVotesAgain` |
| `FelixRaftPlacementReseatWrites.cfg` | `FelixRaftPlacementReseat.cfg` with two writes, so `OffsetNeverReused` has two records to compare | pass the same (2.2M distinct states) |
| `FelixRaftPlacementSameIdGhost.cfg` | `FelixRaftPlacementSameId.cfg` with the wiped member's old process still running in a spare slot under the same id; member incarnations on, so the new process claims the slot and the old one is refused | expected to pass. Not registered: unfinished at seven hours on a 4-worker box (97.2M distinct states, 12.8M queued, no violation); needs a longer run |
| `FelixRaftPlacementSameIdGhostTwoTerms.cfg` | `SameIdGhost` with two terms | pass (3.2M distinct states, depth 33, 44 minutes on 2 workers) |
| `FelixRaftPlacementSameIdGhostUnchecked.cfg` | `SameIdGhost` without incarnations: the old process and its successor both speak for the member | violate `AckedSurvive`: a committed write is lost |
| `FelixRaftPlacementSameIdGhostClaimCounts.cfg` | `SameIdGhost` where the claimant answers appends before its claim commits | violate `AckedSurvive`: a member that missed the claim still counts the old process |
| `FelixRaftPlacementSameIdGhostUnrecorded.cfg` | `SameIdGhost` from slots that record no incarnation; a receiver refuses every incarnation but the recorded one | expected to pass. Not registered: unfinished at seven hours on a 4-worker box (144M distinct states, 65.8M queued, no violation); needs a longer run |
| `FelixRaftPlacementSameIdGhostUnrecordedTwoTerms.cfg` | `SameIdGhostUnrecorded` with two terms | expected to pass. Not registered: unfinished at seven hours on a 4-worker box (58.1M distinct states, 21M queued, no violation); needs a longer run |
| `FelixRaftPlacementSameIdGhostRetiredOnly.cfg` | `SameIdGhostUnrecorded` where a receiver refuses only incarnations its membership retired; the slot retired nothing, so the old process votes | violate `AckedSurvive`. Not registered: no violation at 9M distinct states after 27 minutes on a CI runner |
| `FelixRaftPlacementSameIdGhostRetiredOnlyTwoTerms.cfg` | `SameIdGhostRetiredOnly` with two terms | violate `AckedSurvive` (6.7M distinct states, depth 19, 48 minutes on 2 workers) |
| `FelixRaftPlacementSameIdWrites.cfg` | `FelixRaftPlacementSameId.cfg` with two terms and two writes | pass the same (364K distinct states) |
| `FelixRaftPlacementNoWithholdOffsets.cfg` | the same with a wiped member that votes at once: a leader elected on its vote gives a delivered record's offset to another record | violate `OffsetNeverReused` |
| `FelixRaftPlacementShrinkRetain.cfg` | `FelixRaftPlacementShrink.cfg` with `retain = true`: the removed voter stays as a learner | pass the same (277K distinct states) |
| `FelixRaftPlacementMoveWipeFailover.cfg` | `FelixRaftPlacementMoveWipe.cfg` with two terms and no write: a leader change during a move with one lost disk | not registered and not checked yet: 14M distinct states and unfinished after ten minutes on a laptop; run through the dispatch |
| `FelixRaftPlacementReturnWipe.cfg` | three brokers, one term, one lost disk: a seat is removed and one is moved back, the leader on the current target only; the id told to delete is not placed again | pass the same (2.2M distinct states) |
| `FelixRaftPlacementPlaceDoomed.cfg` | the same where the control plane may place an id it told to delete | violate `AckedOnDisk` |
| `FelixRaftPlacementStaleWipe.cfg` | `FelixRaftPlacementStale.cfg` with one lost disk, every rule on: a leader may act on a replaced target and the control plane tells a removed copy's broker to delete it. The version rule keeps a stale target from giving a deleted copy its vote back (#2385) | pass the same (4.5M distinct states, 27 minutes on a CI runner) |
| `FelixRaftPlacementStaleWipeNoVersion.cfg` | the same where a leader acts on a target older than the membership in its log | violate `AckedOnDisk`: the copy gets its vote back, a write is acknowledged with it, the other disk is lost and the deletion takes the last copy (9.2M distinct states, 60 minutes on a CI runner) |
| `FelixRaftPlacementStampDoomable.cfg` | three voters, one term: a seat is removed, placed back and removed again. The stamp writes the last target's version into the log, so once the group is quiet the removed copy can be told to delete | pass `DroppedIsDoomable` and the safety checks (64K distinct states) |
| `FelixRaftPlacementStampDoomableNoStamp.cfg` | the same without the stamp: the log keeps the first removal's version, below the last target that named the copy | violate `DroppedIsDoomable`: the copy can never be deleted |
| `FelixRaftPlacementSingleMove.cfg` | a group of one moves: voter `a`, spare `b`, two terms, one write. `a` grows to `{a, b}`, transfers to `b`, and `b` shrinks to `{b}` | pass the safety checks and `NeverLeadsRemoved` (1.3K distinct states) |
| `FelixRaftPlacementSingleMoveSelfRemove.cfg` | the same where `a` changes `{a}` to `{b}` itself | violate `NeverLeadsRemoved`: `a` leads a settled membership it is not a voter of |
| `FelixRaftPlacementTransferMove.cfg` | three voters and a spare, two terms, no write: a seat moves to the spare, and when it is the leader's seat the leader grows, then transfers leadership to a voter of the target | pass the election, log and commit checks and `NeverLeadsRemoved` (8.0M distinct states, 51 minutes on a CI runner) |
| `FelixRaftPlacementTransferMoveSelfRemove.cfg` | the same where the leader writes a target without itself | violate `NeverLeadsRemoved` |
| `FelixRaftPlacementReachTransfer.cfg` | witness: in `FelixRaftPlacementTransferMove.cfg` a transfer hands leadership over | violate `NeverTransfers` |
| `FelixRaftPlacementPlaced.cfg` | `FelixRaftPlacement.cfg` with leaders that follow placement (`PlacedLeaders`) and no target change: a settled leader with an entry of its term committed may hand its leadership to any caught-up voter | pass every safety invariant |
| `FelixRaftPlacementReachPlaced.cfg` | witness: with no target change a placement hand-over still lands | violate `NeverTransfers` |
| `FelixRaftPlacementPlacedTarget.cfg` | `Placed.cfg` with one target change, so a placed transfer may race a membership change | not registered: a CI dispatch (run 43773912279) ran past six hours |
| `FelixRaftPlacementPlacedTargetNoWrite.cfg` | `PlacedTarget.cfg` without the client write: the target change still takes both calls (`AddLearner`, then `Change`) and a placed transfer may race it. With no write the ack invariants hold trivially; the membership invariants carry the check | expected to pass every safety invariant; registered once its dispatch finishes |
| `FelixRaftPlacementReachPlacedTargetNoWrite.cfg` | witness at the bounds of `PlacedTargetNoWrite.cfg`: a transfer lands while the target's new member is a learner and the voters are not yet the target's, with the leader in both, so only the placed rule can have sent it (`NeverTransfersOffTarget`) | violate `NeverTransfersOffTarget`, so the bounded twin reaches the race |
| `FelixRaftPlacementTransferMoveFull.cfg` | `FelixRaftPlacementTransferMove.cfg` with one write | not registered and not checked yet: unfinished after six hours on a CI runner (issue #2497) |
| `FelixRaftPlacementRewindSpare.cfg` | `FelixRaftPlacementMoveWipe.cfg` with one restore of the control plane's metadata from a backup while a leader's appended joint entry names the spare broker's copy. The doom waits for every member's report, and a report names the copies in appended entries too | pass the safety checks (30.5M distinct states, 176 minutes on a CI runner); not registered, checked nightly |
| `FelixRaftPlacementRewindSpareCommitted.cfg` | the same where the doom reads the committed history instead of the reports, and a learner entry takes the target's version | violate `AckedOnDisk`: the spare's copy is told to delete while an appended joint entry still gives it a vote (114 minutes on a CI runner after the incarnation changes, 57 before; 26.3M distinct states, depth 28, 3 h 29 min on a 4-worker box) |
| `FelixRaftPlacementStaleWipeTwoTerms.cfg` | `FelixRaftPlacementStaleWipe.cfg` with two terms and no write: a new leader can find a stale target's entry | pass the election, log and commit checks (17.3M distinct states, 40 minutes on a build box). With no write the Acked, Offset and Delivered checks have nothing to hold |
| `FelixRaftPlacementMoveWipeTwoMoves.cfg` | `FelixRaftPlacementMoveWipe.cfg` with a second target change, which can land while the first move's joint entry is uncommitted | expected to pass the same; not registered yet: past 30M distinct states and 45 minutes on a build box, and unfinished after six hours on a CI runner |
| `FelixRaftPlacementTransferMoveWipe.cfg` | `FelixRaftPlacementTransferMove.cfg` with one lost directory, no write | expected to pass the election, log and commit checks and `NeverLeadsRemoved`; not registered yet: past 34M distinct states and 45 minutes on a build box, and unfinished after six hours on a CI runner. The same with a write is issue #2497 |
| `FelixRaftPlacementDirectTerms.cfg` | four voters, three terms, two target changes, at least three voters, and openraft 0.10's direct change: one membership entry when every old majority meets every new one. A leader waits for its blank entry to commit before a membership call. No membership report or doom, and one candidate per term (`DirectScope`) | pass the election, log and commit checks (47.2M distinct states, 4 h 49 min on a CI runner); not registered, checked nightly. Without the one-candidate bound it did not finish in six hours |
| `FelixRaftPlacementDirectTermsNoBarrier.cfg` | the same where a leader proposes a membership before its blank entry commits | violate `StateMachineSafety`: an older leader's direct entry overwrites a committed one (5.0M distinct states, 19 minutes on a CI runner) |
| `FelixRaftPlacementStaleWipeRewind.cfg` | `FelixRaftPlacementStaleWipe.cfg` with one restore of the control plane's metadata from a backup and two target changes. The restore raises the incarnation, every broker acknowledges it before any target or doom, and a delete is void below the highest incarnation the broker has seen | pass the safety checks (46,897,862 distinct states, depth 54, 1 h 49 min on a 16-core VM at 390a9bb54); not registered. It is too long for a hosted runner, so `scripts/tla-long-gcp.sh` runs it on a GCP VM before each release tag and the release-gate row records the last result. A hosted runner stopped at six hours with 39.9M of about 47M distinct states (run 46961334861). The implementation does not have these rules yet (issue #2529) |
| `FelixRaftPlacementStaleWipeRewindC2.cfg` | the same with two membership calls instead of three | pass the safety checks (15.1M distinct states, depth 46, 1 h 53 min on the self-hosted runner). It checks every interleaving of at most two calls, so a rule broken within two calls shows up in a pull request. It does not reach the three-call sequence of the same-incarnation hole below: its same-incarnation twin finds no violation (10.8M distinct states, depth 44), so only the full configuration covers that |
| `FelixRaftPlacementStaleWipeRewindSameInc.cfg` | the same where the restore keeps the incarnation | violate `AckedOnDisk` at depth 36: a delete told before the restore takes a copy a later target placed again (25.2M distinct states, 3 h 11 min on a CI runner). With one target change it passes, so the bound is two. Issue #2529 tracks the rules the code still lacks |
| `FelixRaftPlacementStaleWipeRewindNoAck.cfg` | the same where targets and dooms go out before every broker has acknowledged the new incarnation | expected to violate `AckedOnDisk`; not registered yet: unfinished after six hours on a CI runner |
| `FelixRaftPlacementStaleReturnWipe.cfg` | three brokers, one term, one lost disk: a seat is removed, placed back and removed again, and a leader may act on a replaced target. The doom rule is the report rule above | expected to pass the safety checks; not registered yet: unfinished in a CI dispatch so far |
| `FelixRaftPlacementStaleReturnWipeAnyVersion.cfg` | the same where a doom ignores the last target version that named the copy | expected to violate `AckedOnDisk` (not registered yet): a leader on the target that placed the copy back gives it its vote again, and the deletion takes a copy that holds an acknowledged write |
| `FelixRaftPlacementReachAck.cfg` | witness: three brokers whose membership is given at the start elect a leader and acknowledge a write | violate `NeverAcks` |
| `FelixRaftPlacementForm.cfg` | a first start of the metadata group: three empty members withhold their votes and each forms only when every other member answers empty and has recorded it; two terms, one write, one volume lost after the first commit | pass every check but `OffsetNeverReused`, which one write cannot fail (379K distinct states) |
| `FelixRaftPlacementFormWaiver.cfg` | the same with one slot waived (`form-without`) and its machine never started: two members form and run as two of three | pass the same (345 distinct states) |
| `FelixRaftPlacementFormSilent.cfg` | a member never starts and no waiver names it | pass `NobodyForms`. One state, since the rule's guard is what is checked |
| `FelixRaftPlacementFormWaiverMany.cfg` | the waiver names two of three slots and neither machine starts | pass `NobodyForms`: the empty answers are not a majority. One state |
| `FelixRaftPlacementFormWaiverAnyNumber.cfg` | the same where a waiver may name a majority | violate `NobodyForms` |
| `FelixRaftPlacementFormWaiverAnswers.cfg` | a group that exists, two terms, one write, one lost volume, while a waiver names a slot whose member is up and answers | pass the same checks as `Form` (195K distinct states) |
| `FelixRaftPlacementFormWaiverExcuses.cfg` | the same where a waived member's answer is skipped like its silence | violate `AckedHeldSurvive` |
| `FelixRaftPlacementFormAfterWipes.cfg` | a group that exists, three terms, one write, one volume lost after the first commit: the wiped member takes the first-start step again and cannot form over a member that holds the log | pass the same checks (1.9M distinct states) |
| `FelixRaftPlacementFormTwoWipes.cfg` | the same with two terms and two lost volumes: two wiped members do not form over a third that holds the log | pass `AckedHeldSurvive` only, since two lost volumes of three is past what the group survives (1.3M distinct states) |
| `FelixRaftPlacementFormMajority.cfg` | the same where a majority of empty answers is enough and silence is skipped, the rule before #2371 | violate `AckedHeldSurvive` |
| `FelixRaftPlacementFormAlias.cfg` | `FormAfterWipes` where an answer is counted for the address it came from, so two addresses that reach one member count it twice and a silent member reads as empty | violate `AckedHeldSurvive` |
| `FelixRaftPlacementFormEarlyWipe.cfg` | a group that exists, two terms, one write, one volume lost at any time, also before the first commit (#2374): the other members hold a record that the wiped member set out to form, so it does not form again | pass the same checks as `Form` (105K distinct states) |
| `FelixRaftPlacementFormEarlyWipeUnrecorded.cfg` | the same without the record (`FormRecord = FALSE`): every answer is empty, the member forms again and votes in a term it forgot | violate `AckedHeldSurvive` |
| `FelixRaftPlacementFormEarlyWipeFirstBoot.cfg` | `FormEarlyWipe` from a first start, so the volume can be lost between a member's mark, the others' records and its first vote | pass the same checks (991K distinct states) |
| `FelixRaftPlacementFormEarlyWipeTwo.cfg` | `FormEarlyWipe` with two lost volumes: the third member names both, and neither forms again | pass `OneLeaderPerTerm`, `LogMatching`, `AckedHeldSurvive`, `DeliveredAgree` (568K distinct states) |
| `FelixRaftPlacementFormEarlyWipeTwoUnrecorded.cfg` | the same without the record | violate `OneLeaderPerTerm` |
| `FelixRaftPlacementReachForm.cfg` | witness: three empty members form under the rule, elect a leader and acknowledge a write | violate `NeverAcks` |
| `FelixRaftPlacementReachFormWaiver.cfg` | witness: two members form with the third waived and never started | violate `NeverAcks` |
| `FelixRaftPlacementReachEarlyWipeVotesAgain.cfg` | witness: a member that lost its volume before the first commit catches up and votes again, and a write is acknowledged | violate `NeverEarlyWipedVotesAgain` |
| `FelixRaftReform.cfg` | `FelixRaftReform.tla`: three intact voters, the command plans, stops them, reads them again and writes epoch 1; two writes, one restart, one late append, no disk lost | pass `OneLeaderPerTerm`, `AckedSurvive`, `StateMachineSafety`, `NothingLost`, `OffsetNeverReused`, `ElectedGroupLeftAlone` (6.0M distinct states) |
| `FelixRaftReformCommits.cfg` | the same as a witness: a re-form completes and the new epoch commits | violate `NeverCommitsAfterReform` |
| `FelixRaftReformTwoRotated.cfg` | two of three disks lost or restored, each copy left with any prefix of its log, one write; rotated copies are listed and read | pass `OneLeaderPerTerm`, `AckedSurvive`, `StateMachineSafety` (2.4M distinct states) |
| `FelixRaftReformTwoRotatedFull.cfg` | the same with two writes | pass the same (40.55M distinct states, depth 32, 47 min on a CI runner); a pull request checks it in a job of its own |
| `FelixRaftReformTwoRotatedOneVoter.cfg` | a witness: the group re-forms with one voter, which commits | violate `NeverOneVoterCommits` |
| `FelixRaftReformTwoRotatedOffsets.cfg` | the offset floor: two disks lost with acknowledged records on them, two writes, one term, the floor exact. When no copy holds the floor's entry, a copy whose saved commit index lags keeps its whole log, since its last log id has the floor's term | pass `AckedSurvive`, `OffsetNeverReused`, `LossNeedsLostDisk` (0.27M distinct states) |
| `FelixRaftReformTwoRotatedOffsetsCutToCommit.cfg` | the same where every log is cut to its saved commit index when no copy holds the floor's entry: a follower holds two acknowledged records with a lagging commit index and the base loses one, though no disk lost it | violate `AckedSurvive` (#2402) |
| `FelixRaftReformTwoRotatedOffsetsPads.cfg` | a witness: a base ends below the floor and is padded with a gap | violate `NeverPads` |
| `FelixRaftReformTwoRotatedOffsetsTrailing.cfg` | the same with the floor of the design, the last offset a leader reported | violate `OffsetNeverReused`: the accepted residual, pinned (issue #2305, Questions 13) |
| `FelixRaftReformTwoRotatedOffsetsNoFloor.cfg` | the same with no floor | violate `OffsetNeverReused` |
| `FelixRaftReformTwoRotatedOffsetsTerms.cfg` | the exact floor with two terms: the copy left ends in an uncommitted entry of the older term, at an offset the floor's term acknowledged with another record. The floor is a log id, no copy holds its entry, and the base is what the copy can vouch for | pass `OneLeaderPerTerm`, `AckedSurvive`, `StateMachineSafety`, `OffsetNeverReused` (17.0M distinct states) |
| `FelixRaftReformTwoRotatedOffsetsTermsIndexOnly.cfg` | the same with the floor an offset with no term, and the base never cut | violate `OffsetNeverReused` (#2402) |
| `FelixRaftReformTwoRotatedOffsetsTermsCuts.cfg` | a witness: no copy holds the floor's entry and the base is cut | violate `NeverCuts` |
| `FelixRaftReformTwoRotatedOffsetsTermsUnvouched.cfg` | a witness: the copy left holds a committed record of the older term above its saved commit index, cannot tell it from an uncommitted one, and the record is lost | violate `LossNeedsLostDisk` |
| `FelixRaftReformRejoin.cfg` | an apply stops one copy and does not finish, the group elects, and the copy rejoins as a learner under a new id; two disks lost, a second plan, one term per epoch | pass `OneLeaderPerTerm`, `AckedSurvive`, `StateMachineSafety`, `ElectedGroupLeftAlone` (0.25M distinct states) |
| `FelixRaftReformRejoinFull.cfg` | the same with two terms per epoch | pass `OneLeaderPerTerm`, `AckedSurvive`, `StateMachineSafety` (14.4M distinct states) |
| `FelixRaftReformRejoinHappens.cfg` | a witness: a stopped copy rotates and takes an append as a learner | violate `NeverRetiredRejoins` |
| `FelixRaftReformStaleMembershipIntact.cfg` | four brokers, {a, b, c} to {a, b, d} through a joint configuration, d placed before the leader proposes, no disk lost | pass `OneLeaderPerTerm`, `AckedSurvive`, `StateMachineSafety`, `NothingLost`, `OffsetNeverReused` (0.08M distinct states) |
| `FelixRaftReformStaleMembership.cfg` | the same with one disk lost or restored to any prefix | pass `OneLeaderPerTerm`, `AckedSurvive`, `StateMachineSafety` (1.4M distinct states) |
| `FelixRaftReformStaleMembershipHappens.cfg` | a witness: the change commits and the group then re-forms | violate `NeverReformsAfterChange` |
| `FelixRaftReformStaleMembershipTwoRotated.cfg` | the same with two disks lost: no copy of the old voters names d, and the command lists d because it is placed; once the change completes, c is still listed because it was placed in the epoch | pass `OneLeaderPerTerm`, `AckedSurvive`, `StateMachineSafety` (12.4M distinct states) |
| `FelixRaftReformStaleMembershipTwoMoves.cfg` | the same with a move and the move back: {a, b, c} to {a, b, d} and back to {a, b, c}; d is unplaced and can hold every entry while the copies of a, b and c are empty; not registered, run by dispatch | expected to pass the same. Not shown yet: no violation in the first 6.7M distinct states on the build box |
| `FelixRaftReformStaleMembershipTwoMovesForgotten.cfg` | the same with the list cut to the brokers placed now: d drops off when the move back commits, the empty copies name {a, b, c}, and the group re-forms from an empty base while d's disk holds the acknowledged entries | violate `AckedSurvive` |
| `FelixRaftReformStaleMembershipTwoRotatedUnlisted.cfg` | the same with d left off the list | violate `AckedSurvive` (issue #2311) |
| `FelixRaftReformStaleMembershipFull.cfg` | `FelixRaftReformStaleMembershipTwoRotated.cfg` with a client write; not registered, run by dispatch | expected to pass the same. Not shown yet: no violation in the first 59M distinct states of a run on the build box, which stopped under it |
| `FelixRaftReformStaleMembershipFullUnlisted.cfg` | the same with d left off the list | violate `AckedSurvive` (issue #2311). Its passing side is the row above, which is not shown yet |
| `FelixRaftReformLearnerWaited.cfg` | three voters and a placed learner d that no membership names; d holds a record that a and b lose with their disks | pass `OneLeaderPerTerm`, `AckedSurvive`, `StateMachineSafety` (1.3M distinct states) |
| `FelixRaftReformLearnerHolds.cfg` | the same with d left off the list | violate `AckedSurvive` (issue #2311) |
| `FelixRaftReformLearnerHoldsHappens.cfg` | a witness: the learner holds a record | violate `NeverLearnerHolds` |
| `FelixRaftReformOneReplica.cfg` | one voter whose disk is restored: with records it starts by itself, empty it is re-formed by the command; twice, with a restart and a late append | pass `OneLeaderPerTerm`, `AckedSurvive`, `StateMachineSafety` (7.6M distinct states) |
| `FelixRaftReformOneReplicaCommits.cfg` | a witness: the re-formed single voter commits | violate `NeverCommitsAfterReform` |
| `FelixRaftReformOneReplicaSelfStarts.cfg` | a witness: the restored copy starts by itself, with no plan, and commits | violate `NeverSelfStarts` |
| `FelixRaftReformOneReplicaLearner.cfg` | one voter and a placed learner d: the restored copy does not start by itself, and the command reads both | pass `OneLeaderPerTerm`, `AckedSurvive`, `StateMachineSafety` (0.02M distinct states) |
| `FelixRaftReformOneReplicaSoloPlacedTwo.cfg` | the same where the restored copy starts by itself although d is placed | violate `AckedSurvive` |
| `FelixRaftReformDead.cfg` | one broker declared dead and gone, one more disk may be lost; the command re-forms from the two it reaches | pass `OneLeaderPerTerm`, `AckedSurvive`, `StateMachineSafety` (1.8M distinct states) |
| `FelixRaftReformDeadReforms.cfg` | a witness: the group re-forms without the dead broker and commits | violate `NeverReformsWithoutDead` |
| `FelixRaftReformDeadLoses.cfg` | a witness: a record only the dead broker held is lost | violate `NothingLost` |
| `FelixRaftReformAbandon.cfg` | `Abandon`: one replica, its broker a declared dead, the log abandoned in one store step: the next epoch starts on b with an empty base, its first index above the floor, every earlier first index and the restore time line (an oracle here). Before that a's copy may rotate and re-form or start by itself; a can come back with its copy afterwards and does not open. The floor is exact: with the trailing one, a plain re-form of the rotated copy reuses an offset, the accepted residual `FelixRaftReformTwoRotatedOffsetsTrailing.cfg` pins (#2305) | pass `OneLeaderPerTerm`, `AbandonedNotLed`, `AckedSurvive`, `StateMachineSafety`, `OffsetNeverReused` |
| `FelixRaftReformAbandonHappens.cfg` | a witness: the abandoned epoch elects b and commits | violate `NeverAbandonCommits` |
| `FelixRaftReformAbandonOutside.cfg` | the dead check in a step before the write; a comes back and leads its old group in between | violate `AbandonedNotLed` |
| `FelixRaftReformAbandonAtFloor.cfg` | the first index just above the floor, with no time line; the floor trails the commits | violate `OffsetNeverReused` |
| `FelixRaftReformAbandonFromZero.cfg` | the blank copy forms the group from index 0 | violate `OffsetNeverReused` |
| `FelixRaftReformAbandonOpen.cfg` | a copy behind the abandoned epoch opens: a comes back and leads its old group | violate `AbandonedNotLed` |
| `FelixRaftReformAbandonEarlier.cfg` | `Abandon` with three writes and `EarlierBound`: every start is at or above every earlier epoch's first index, as `raft_copy/vouch.rs` plans it and the control plane's start requires (#3410) | pass `OneLeaderPerTerm`, `AbandonedNotLed`, `AckedSurvive`, `StateMachineSafety`, `OffsetNeverReused` |
| `FelixRaftReformAbandonNoEarlier.cfg` | without that bound: a's copy rotates below the base epoch 1 served, the group starts by itself from it, and the next write takes an index epoch 1 served | violate `OffsetNeverReused` |
| `FelixRaftReformWrongDeclaration.cfg` | two brokers declared dead are alive, and elect and acknowledge in the old epoch after the third re-formed | violate `AckedSurvive`: what the command cannot protect against, pinned |
| `FelixRaftReformBeforeAll.cfg` | the command goes on while a placed broker has not answered and is not declared dead | violate `AckedSurvive` |
| `FelixRaftReformEpochNotChecked.cfg` | a member takes a late append from the old epoch. It cannot cut the base out of the log: a member starting the new epoch saves the end of the base as its commit index before it takes any append (#2419), and the log refuses a cut below that | pass `AckedSurvive` (3.0M distinct states). It rests on that save alone, so the epoch check on appends is a second guard |
| `FelixRaftReformReportNotPromise.cfg` | the copies are read without being stopped, and the old epoch acknowledges a record the base lacks | violate `AckedSurvive` (issue #2304) |
| `FelixRaftReformPlanNotRechecked.cfg` | apply stops the copies and uses what the plan read instead of reading them again | violate `AckedSurvive` (issue #2304) |
| `FelixRaftReformRetireNotDurable.cfg` | two stopped voters restart, elect and acknowledge in the old epoch | violate `AckedSurvive` |
| `FelixRaftReformTwoRestarts.cfg` | the same bounds with the marker durable: one write, two restarts, two stopped voters restart and stay stopped | pass `OneLeaderPerTerm`, `AckedSurvive`, `StateMachineSafety`, `NothingLost`, `OffsetNeverReused`, `ElectedGroupLeftAlone` (0.13M distinct states) |
| `FelixRaftReformStopNotRechecked.cfg` | the group elects after the plan and apply stops its leader | violate `ElectedGroupLeftAlone` |
| `FelixRaftReformBaseNotHighest.cfg` | the base is a shorter log | violate `AckedSurvive` |
| `FelixRaftReformRotatedNotWaited.cfg` | a rotated copy is not read, and its disk holds the record | violate `AckedSurvive` (issue #2304) |
| `FelixRaftReformNoCas.cfg` | one replica; epoch 1 is written twice from epoch 0 with two bases | violate `StateMachineSafety` |
| `FelixRaftReformTwoReformsTrailingFloor.cfg` | `Kept`, two re-forms, one write per epoch (`TwoReformsShape`): an epoch-1 record committed by a leader and one follower, cut from both by power cuts, the floor trailing and the leader dead | pass `OneLeaderPerTerm`, `AckedSurvive`, `StateMachineSafety`, `OffsetNeverReused`, `KeptLossBound` (6.53M distinct states, depth 40, 8 min 40 s on 2 cores of a build box) |
| `FelixRaftReformTwoReformsTrailingFloorHappens.cfg` | witness: after both power cuts, the second re-form pads past its base and the floor by a power-cut copy's reservation alone, above its log and at an epoch-1 committed record | violate `NeverPadsByReserve` (9.5k distinct states, depth 18, 2 seconds) |
| `FelixRaftReformTwoReformsTrailingFloorLeaderReserve.cfg` | the same with only the leader reserving | violate `OffsetNeverReused` (396k distinct states, 36 seconds) |
| `FelixRaftReformTwoReformsTrailingFloorAllDead.cfg` | the same with both copies that counted the record dead: the documented residual of a trailing floor | violate `OffsetNeverReused` (408k distinct states, 31 seconds) |
| `FelixRaftReformTwoReformsEpochMark.cfg` | witness: an epoch-0 restore and a dead epoch-0 voter leave the second re-form unmarked, and it keeps an epoch-1 record | violate `NeverKeepsAcrossOldRestore` (84k distinct states, 6 seconds) |
| `FelixRaftReformTwoReformsOldRestore.cfg` | the same bounds as a pass, with a second write so epoch 2 writes too | pass the same as `...TrailingFloor.cfg` (380.6M distinct states, depth 43, 4 h 16 min on a CI runner when it was written; 444,290,549 distinct states, depth 43, 2 h 45 min on a c2d-highmem-16, 2026-12-13, #3697); not registered for pull requests, runs nightly (`tla-walk.yml`) |
| `FelixRaftReformTwoReformsOldRestoreCut1.cfg` | the same with one cut instead of two | pass the same (30.5M distinct states, depth 40, 40 min on a CI runner); not registered, checked nightly |
| `FelixRaftReformAlone.cfg` | `Kept` with `Alone = "whole"`: a standalone broker's group of one, one power cut that rotates the copy as a restore with a saved commit that can lag what was synced, and one self re-form | pass `OneLeaderPerTerm`, `AckedSurvive`, `StateMachineSafety`, `OffsetNeverReused`, `KeptLossBound` |
| `FelixRaftReformAloneCutToCommit.cfg` | the same with the usual vouch rule, which cuts the base at the lagging saved commit | violate `KeptLossBound` |
| `FelixRaftReformAloneTwoCuts.cfg` | the same as `FelixRaftReformAlone.cfg` with two power cuts, two re-forms and three plans: a cut can fall between the plan, the stop, the epoch write and the start, or after a finished re-form | pass the same as `FelixRaftReformAlone.cfg` (#3048) |
| `FelixRaftReformAloneTwoCutsHappens.cfg` | witness: a second power cut after a finished self re-form, and a second re-form that keeps an epoch-1 record and commits in epoch 2 | violate `NeverReformsAloneTwice` |
| `FelixRaftReformAloneCutBeforeStart.cfg` | witness: a power cut after the self re-form wrote epoch 1 and before its copy started, and the group re-forms again and commits | violate `NeverRecoversFromCutBeforeStart` |
| `FelixRaftReformAloneCluster.cfg` | `FelixRaftReformAlone.cfg` in a cluster: a second broker d can be placed (`MaxPlace = 1`) before the plan, between the plan and the write, or after the epoch is written. The epoch is written only while the group is alone on its broker, in the same step as the compare and swap (the control plane's `StartAloneEpoch`); once d is placed the command refuses and the group re-forms from both copies | pass the same as `FelixRaftReformAlone.cfg` (#3001) |
| `FelixRaftReformAloneClusterUnchecked.cfg` | the same with no placement check at all (`ReformBeforeAll` drops it from the plan and the write): the broker plans alone and the epoch is written although d is placed and holds a record the power-cut copy lost. A check from the plan's snapshot alone is not modelled | violate `LossNeedsLostDisk` |
| `FelixRaftReformBatchAlone.cfg` | `FelixRaftReformAlone.cfg` with `Batch` and two records per entry | pass the same, `LossReported` and `ReservedCovers` (9.3M distinct states, 7 min) |
| `FelixRaftReformBatchAloneIndexOne.cfg` | the same with one record per entry and step 4's rule (`OffsetBounds = "index"`) | pass the same (1.6M distinct states, 1 min) |
| `FelixRaftReformBatchAloneBase.cfg` | step 4's relaxed-crash example: the epoch's offsets start at the base's next offset | violate `OffsetNeverReused` (depth 13) |
| `FelixRaftReformBatchAloneIndex.cfg` | step 4's rule with two records per entry | violate `ReservedCovers` (depth 6) |
| `FelixRaftReformBatchAloneIndexReuse.cfg` | the same, checked for reuse | violate `OffsetNeverReused` (depth 14) |
| `FelixRaftReformBatchAloneLostNotReported.cfg` | the whole jump reported as skipped by re-form | violate `LossReported` (depth 9) |
| `FelixRaftReformBatchAloneStep.cfg` | `FelixRaftReformBatchAlone.cfg` with `raft-reserved` raised as the code raises it: only when a write passes the reservation, then `ReserveStep` (here one) past the entry's index and past its end offset | pass the same |
| `FelixRaftReformBatchAloneStepIndex.cfg` | the same with the offset bound taken from the index, index + STEP, and no raise once the index is covered (`ReserveFromIndex`, as `Reservation::through_index` in `raft_log.rs` `raised` does) | violate `OffsetNeverReused`: a batch of two counted at offsets 3 and 4 under a reservation through offset 3 is cut, and the new epoch gives out offset 4 again |
| `FelixRaftReformBatchAloneTwoCuts.cfg` | `FelixRaftReformBatchAlone.cfg` with two power cuts, two re-forms, three plans, two writes and one term per epoch | pass the same (8.6M distinct states, depth 28, 7 min) |
| `FelixRaftReformBatchKept.cfg` | `Batch` with three brokers and kept copies: one term, one write, one late append, one power cut, one re-form | pass the same as `FelixRaftReformBatchAlone.cfg` (34.9M distinct states, depth 32, 48 min on a CI runner) |
| `FelixRaftReformBatchAbandon.cfg` | `FelixRaftReformAbandon.cfg` with `Batch` and two records per entry | pass the same and `LossReported` (54.1M distinct states, depth 27, 43 min on a CI runner) |
| `FelixRaftReformBatchKeptTwoReforms.cfg`, `FelixRaftReformBatchKeptOldKept.cfg` | `FelixRaftReformTwoReformsTrailingFloor.cfg` and `FelixRaftReformKeptOldKept.cfg` with `Batch`: three brokers with kept copies, two power cuts, two re-forms | not registered: neither finished in three hours on a CI runner, with no violation at 196M and 165M distinct states |
| `FelixRaftReformBatchKeptTwoReformsNoEarlier.cfg`, `FelixRaftReformBatchKeptOldKeptNoEarlier.cfg` | the same without the earlier epochs bound, to learn whether kept copies need it | not registered: neither finished in six hours (run 46120653980). Neither can answer it: under `TwoReformsShape` epoch 0 is empty, so epoch 1's base is empty and starts at offset 1, and the bound adds nothing, and under `OldKeptShape` every copy that started epoch 1 is read again, and its reservation already reaches epoch 1's first index and offset |
| `FelixRaftReformBatchKeptEarlierOneDeadNoEarlier.cfg` | the question of #3423 at a bound that ends (`EarlierShape`): batch entries, kept copies, no earlier epochs bound; epoch 0 writes one entry, its dead broker (declared before any election) returns in epoch 1, one more can be declared dead there, and one rotation falls in epoch 1. Nothing runs after the last re-form is written, where `StartAboveEarlier` decides, and the search stops at depth 22 (`EarlierDepth`) | pass: a copy that started epoch 1 is read (`StartedReservesFirst`). 5.1M distinct states, 9 min on a CI runner (run 46177863342) |
| `FelixRaftReformBatchKeptEarlierAllDeadNoEarlier.cfg` | the same with two dead: every copy that started epoch 1 is declared dead, and the re-form reads only the returned broker's epoch-0 copy | violate `StartAboveEarlier` (depth 14, 14 s, run 46177863342) |
| `FelixRaftReformBatchKeptEarlierAllDead.cfg` | the same with the earlier epochs bound | pass (11.9M distinct states, 14 min on a CI runner, run 46177863342) |
| `FelixRaftReformBatchAbandonNoEarlier.cfg` | the same with an epoch's start not held above every earlier epoch's first index and first offset: a copy rotated back to its blank starts the group by itself at the floor's offset, below a record epoch 1 served | violate `OffsetNeverReused` (depth 15) |
| `FelixRaftReformKeptOldKept.cfg` | `Kept`, epoch 0 writes (`OldKeptShape`) over two terms: its leader is declared dead with two committed records, returns in epoch 1 with its epoch-0 copy, and the second re-form reads that copy | pass the same as `...TrailingFloor.cfg` (12.07M distinct states, depth 32, 12 min on a CI runner) |
| `FelixRaftReformKeptOldKeptCap.cfg` | witness: the epoch-1 cap lowers what the returned epoch-0 copy vouches for. It needs the second term: one dead voter of three does not mark epoch 0, so with one term the first re-form keeps everything the dead leader committed | violate `NeverCaps` (5.27M distinct states at the violation, depth 19, 6 min on a CI runner) |
| `FelixRaftReformKeptTerms.cfg` | `Kept`, one re-form over two terms of epoch 0 and one power cut, the group unmarked | pass the same as `...TrailingFloor.cfg` (82.3M distinct states, depth 34, 56 min on a CI runner); not registered for pull requests, runs nightly (`tla-walk.yml`) |
| `FelixRaftReformKeptTermsT.cfg` | witness: T keeps one copy whole and cuts another, longer one | violate `NeverVouchesByT` (335k distinct states, depth 12, 21 s) |
| `FelixRaftReformKeptCampaign.cfg` | `...KeptTerms.cfg` with one write, where a voter can stand for election and lose (`Campaigns <- CampaignsOn`): a vote no majority of a voter set reached does not count toward T (#3351) | pass the same as `...KeptTerms.cfg` (4.38M distinct states, depth 29, 4.5 min on a CI runner) |
| `FelixRaftReformKeptCampaignLoneVote.cfg` | the same with every vote read counted toward T (`LoneVoteCounts <- LoneVoteCountsOn`): a follower holding an acknowledged record above its saved commit stands alone, and the old rule cuts that record. `KeptLossBound` is judged against the counted top (`Top(e, R, FALSE)`), so this shows the old rule cutting a record the new property keeps, not the old rule breaking its own bound | violate `KeptLossBound` (123k distinct states, depth 13, 10 s) |
| `FelixRaftReformKeptPurge.cfg` | `Kept` with a move (c out, d in) in epoch 0, where a copy can snapshot its log and purge it below the snapshot (`Purges <- PurgesOn`, #2689) and the control plane can lose its list of ordered targets (`OrdersLost <- OrdersLostOn`), which marks the plan. The re-form reads each copy's memberships above its purge point from the log and the newest at or below the snapshot's last index from the snapshot (`ReadCfgIdx`). `PurgeShape`: the write before the move, then the lost list, the snapshot and purge, the faults and the re-form | expected to pass. Not shown yet: no violation in 172M distinct states to depth 19 when the four-hour limit cut it off (dispatch 46336875614) |
| `FelixRaftReformKeptPurgeSmall.cfg` | the same with no write and no power cut, to depth 21 (`PurgeShapeSmall`). The re-form knows every voter set a copy it read holds (`NeverHidesMembership`); the membership entries are the acknowledged records. The purge never decides a safety outcome here: with `OrdersLost`, `PurgeShape` only allows snapshots after `OrderedLost(0)`, so every re-form after a purge is marked by `OrderedLost(E)`, as in the code, where `voter_sets` returns `Err(Marked::Unknown(Ordered))` before it reads any membership. `NeverHidesMembership` checks that the snapshot read is complete (bookkeeping), and the log-only mutant shows the check has teeth | pass (71.6M distinct states, depth 22, 1 h 49 min on a CI runner, dispatch 46336875614); runs nightly (`tla-walk.yml`) |
| `FelixRaftReformKeptPurgeLogOnly.cfg` | mutant of `...KeptPurgeSmall.cfg`: the re-form reads memberships from the log alone (`ReadCfgIdx <- ReadCfgIdxLogOnly`). With the list lost, a copy purged past the move's last membership hides the new voter set | violate `NeverHidesMembership` (866k distinct states when found, depth 17, 1.4 min on a CI runner, run 46364517032) |
| `FelixRaftReformKeptPurgeHappens.cfg` | witness, with `...KeptPurgeSmall.cfg`'s bounds: the group re-forms after a purge hid a membership entry from a copy the re-form read | violate `NeverPurgeHidesEntry` (6.01M distinct states when found, depth 19, 6 min on a CI runner, run 46364517032) |
| `FelixRaftReformReplacedDisk.cfg` | `Kept`, one rotation that can replace the disk with nothing kept but the reservation (#2671), one broker declared dead, two terms | pass the same as `...TrailingFloor.cfg`. Not registered, run by dispatch |
| `FelixRaftReformReplacedDiskByBroker.cfg` | the same with a vote counted as read when any copy of its broker was read (`VoteByBroker`): A holds x at term 1, C commits f at the same index in term 2 with b, b's disk is replaced, C is declared dead | violate `OffsetNeverReused` (10.5M distinct states, depth 15, 5 min on 4 workers) |
| `FelixRaftReformReplacedDiskLost.cfg` | the same with the disk lost outright, reservation included (`ReplacedReserve <- LostReserve`), and one term: A commits x with b, A's disk is lost, b is declared dead | violate `OffsetNeverReused`: the documented residual of a trailing floor |
| `FelixRaftRestore.cfg` | `FelixRaftRestore.tla`: a restore from a backup point with no offset gap. Epoch 0 acknowledges up to four offsets, ahead of its commit and of the commit the copy saves, the point is read from the leader's acknowledged mark, its directory is copied while it still leads, the control plane is exported at any time, the cut saves the point as committed, and epoch 1 starts above the point, the restored floor and the copied reservation (step 2), with no offset gap | pass `BackedUpNeverReused`, `BaseKept`, `ReserveCovers`, `RestoresAtPoint` (25,737 distinct states, under a second) |
| `FelixRaftRestoreNoReserve.cfg` | the same with the first index leaving out the copied reservation | violate `BackedUpNeverReused` |
| `FelixRaftRestoreNoRaise.cfg` | the same where the cut only lowers the copy's saved commit | violate `RestoresAtPoint`: a copy that holds the point but saved its commit below it is refused at the point |
| `FelixRaftRestoreLeaderMoved.cfg` | the same where the copied copy stops leading after the point and falls behind its reservation before the copy | violate `BackedUpNeverReused`: an offset acknowledged before the copy is given out again. Closed by the gap |
| `FelixRaftRestoreAfterBackup.cfg` | `FelixRaftRestore.cfg` checked against every offset epoch 0 acknowledged | violate `OffsetNeverReused`: an offset acknowledged after both the copy and the export, the documented residual |
| `FelixRaftRestoreGap.cfg` | the restore offset gap: epoch 1 starts at least `Gap` = 2 past the point, at most two offsets are acknowledged after it, and the copied copy may stop leading | pass `BackedUpNeverReused`, `OffsetNeverReused`, `BaseKept`, `ReserveCovers`, `RestoresAtPoint` (72,328 distinct states, under a second) |
| `FelixRaftRestoreGapShort.cfg` | the same with a gap of 1 | violate `OffsetNeverReused` |
| `FelixRaftRestoreRepeated.cfg` | `FelixRaftRestoreRepeated.tla`: two backups and three restores, a backup may be taken from a restored epoch, each restore planned on a clock off true time by up to a tick; at most one offset per tick, the line rises two per tick, restores five ticks apart | pass `OffsetNeverReused` (5,650,196 distinct states, a few seconds) |
| `FelixRaftRestoreRepeatedNoTime.cfg` | pins the old rule, flipping both `Line` (off) and `EndGap` (on): the first index at the backup's end plus the gap, no time line. `...EndGap.cfg` is the one-change twin | violate `OffsetNeverReused`: a second restore from one backup starts where the first did |
| `FelixRaftRestoreRepeatedMinApart.cfg` | `...Repeated.cfg` with restores three ticks apart under a skew of one tick, below the four-times-skew boundary | violate `OffsetNeverReused`: a restore planned on a slow clock starts below an offset the earlier one gave out |
| `FelixRaftRestoreRepeatedEndGap.cfg` | the same with the gap added past the backup's end as well as past the line | violate `OffsetNeverReused`: a backup of a restored epoch restores above the line, and an older backup restored after it starts below offsets it gave out |
| `FelixRaftRestoreRepeatedBatch.cfg` | `Batch`: entries of one or two offsets, a bucket of one filled one per tick, a new leader's bucket in debt by one entry, one power cut, two leader changes, one backup, two restores five ticks apart | pass `OffsetNeverReused`, `ReservedCovers` and `BucketFloor`, the bucket never more than one maximum entry in debt (106.9M distinct states, depth 42, 14 min) |
| `FelixRaftRestoreRepeatedBatchMinApart.cfg` | the same four ticks apart | violate `OffsetNeverReused` (depth 18) |
| `FelixRaftRestoreRepeatedBatchNoBucket.cfg` | entries capped per tick, offsets not | violate `OffsetNeverReused` (depth 17) |
| `FelixRaftRestoreRepeatedBatchStartsFull.cfg` | every new leader's bucket full | violate `OffsetNeverReused` (depth 17) |
| `FelixRaftRestoreRepeatedBatchStartsEmpty.cfg` | every new leader's bucket empty, no power cut, one leader change | violate `OffsetNeverReused` (depth 21); the same bounds with no leader change pass |
| `FelixRaftRestoreRepeatedBatchRaiseFromNext.cfg` | a reservation raise from the entry's start | violate `ReservedCovers` (depth 5) |
| `FelixRaftRestoreRepeatedBatchIssueBeforeRaise.cfg` | an entry counted before the raise that covers it | violate `ReservedCovers` (depth 4) |
| `FelixRaftRestoreRepeatedBatchIssueBeforeRaiseReused.cfg` | the same checked for reuse: a power cut before the raise is synced re-forms the shard at the old reservation | violate `OffsetNeverReused` (depth 8) |
| `FelixRaftRestoreRepeatedBatchSkew.cfg` | the design's check in place of a spacing: each restore starts `Apart` = 6 above every earlier first index, planning clocks up to two ticks apart, one power cut, one leader change | pass `OffsetNeverReused`, `ReservedCovers` and `BucketFloor` (16.8M distinct states, depth 35, 2 min) |
| `FelixRaftRestoreRepeatedBatchSkewShort.cfg` | the same with `Apart` = 4: a restore on a fast clock, then one on a slow clock just past the check | violate `OffsetNeverReused` (depth 17) |
| `FelixRaftRestoreRepeatedBatchSkewStep.cfg` | the same with `Step` = 3, the offsets a relaxed re-form skips | violate `OffsetNeverReused` (depth 17) |
| `FelixRaftRestoreRepeatedBatchSkewBucket.cfg` | the same with a bucket of four, twice the largest entry, that epoch 0 starts full, and `Apart` = 12, twice the bucket plus one entry | pass the same (60.3M distinct states, depth 43, 7 min) |
| `FelixRaftRestoreRepeatedBatchSkewBucketShort.cfg` | the same with `Apart` = 6, the spacing for a bucket of one: epoch 0 spends its full bucket and a restore on a slow clock starts below it | violate `OffsetNeverReused` (depth 18) |
| `FelixRaftRestoreRepeatedBatchSkewBucketDebt.cfg` | the bucket of four with entries of up to three and `Debt` = 1, as the code's bucket holds back all but its debt: an entry waits until the bucket can take it with at most one left owing, and a new leader starts one in debt. `Apart` = 14 | pass `OffsetNeverReused`, `ReservedCovers` and `BucketFloor` (111.0M distinct states, depth 41, 9 min) |
| `FelixRaftRestoreRepeatedBatchSkewBucketDebtUnchecked.cfg` | the same with `DebtUnchecked`: an entry goes on any positive bucket and can leave it two in debt | violate `BucketFloor` (depth 6) |
| `FelixRaftSwitch.cfg` | `FelixRaftSwitch.tla`: three copies that all hold the log up to `N`, one wipe at any step, two campaigns, one Raft write, every rule on | pass `LeaderCompleteness`, `StateMachineSafety`, `BaseAgree`, `OneBase`, `OneLeaderPerTerm` (2.3M distinct states) |
| `FelixRaftSwitchLag.cfg` | b may lag: a and c acknowledge, b starts empty as a learner and is promoted; no wipe | pass the same (1.4M distinct states) |
| `FelixRaftSwitchLagWipe.cfg` | the same with one wipe and no Raft write | pass the same (1.1M distinct states) |
| `FelixRaftSwitchWiped.cfg` | b lags and c is wiped before the control plane's write | pass the same and `NeverElects`: unavailable, not wrong (98 distinct states) |
| `FelixRaftSwitchGenZero.cfg` | any copy may carry generation 0 on a prefix of its records | pass the same (10.6M distinct states, 4 min) |
| `FelixRaftSwitchGenZeroFull.cfg` | the same with b lagging and promoted | pass the same (19.2M distinct states, 37 min in CI) |
| `FelixRaftSwitchStarts.cfg` | any copy may start at offset 2; the seal names `S`; b may lag and be promoted | pass the same (8.1M distinct states, 11 min in CI) |
| `FelixRaftSwitchDiffers.cfg` | a follower may hold a different record below `N`; it fails its digest and starts as a learner | pass the same (1.4M distinct states) |
| `FelixRaftSwitchReseal.cfg` | the hybrid opens again and is sealed a second time with the first report in flight; one wipe | pass the same (7.3M distinct states, 13 min in CI) |
| `FelixRaftSwitchAllVoters.cfg` | the whole set recorded as voters, b lagging and c wiped | violate `LeaderCompleteness`: b and the new c elect b without a record a and the old c acknowledged |
| `FelixRaftSwitchTermsBelowBase.cfg` | the hybrid log kept as the Raft log; b differs below `N` under the same generation | violate `LeaderCompleteness`: log matching takes b as level, it is promoted and leads |
| `FelixRaftSwitchTermsBelowBaseCuts.cfg` | a witness for the same rule in the generation 0 case | violate `NeverCutsHeldRecord`: a generation 0 learner cuts records it holds and takes the same content back |
| `FelixRaftSwitchNoDigest.cfg` | a follower acknowledges without the digest | violate `LeaderCompleteness`: a copy that differs below `N` votes and leads |
| `FelixRaftSwitchDigestFromOwnStart.cfg` | the digest runs from each copy's own first record | violate `LeaderCompleteness`: a copy that starts above `S` leads without the record at `S` |
| `FelixRaftSwitchDigestCoversGeneration.cfg` | the digest covers the generation field, b and c at generation 0 | pass the same and `NeverSwitches`: no majority ever acknowledges. Availability, not safety |
| `FelixRaftSwitchBlindWrite.cfg` | the control plane's write without the compare | violate `LeaderCompleteness`: the first seal's voters cut a write the reopened hybrid acknowledged |
| `FelixRaftSwitchBlindWriteTwoBases.cfg` | the same | violate `OneBase` |
| `FelixRaftSwitchStaleIdVotes.cfg` | a wiped copy still votes under its old id; b and c wiped after acknowledging | violate `LeaderCompleteness` |
| `FelixRaftSwitchReachCommit.cfg` | a witness for `FelixRaftSwitch.cfg` | violate `NeverCommitsAboveBase`: the switch completes and Raft acknowledges a record above `N` |
| `FelixRaftSwitchReachPromote.cfg` | a witness for `FelixRaftSwitchLag.cfg` | violate `NeverPromotes`: a learner's promotion commits |
| `FelixRaftSwitchReachPromotedLeads.cfg` | a witness for `FelixRaftSwitchLag.cfg` | violate `NeverPromotedLeads`: a promoted learner is elected |
| `FelixRaftSwitchReachInstall.cfg` | a witness for `FelixRaftSwitchLag.cfg` | violate `NeverInstalls`: a learner takes the records below the base from the leader |
| `FelixRaftSwitchReachGenZero.cfg` | `FelixRaftSwitchDigestCoversGeneration.cfg`'s copies with the rule on | violate `NeverElects`: the switch completes and a leader is elected |
| `FelixRaftSwitchReachWipedSwitch.cfg` | a witness for `FelixRaftSwitchWiped.cfg` | violate `NeverSwitches`: the control plane records the switch with c wiped |
| `FelixRaftSwitchReachReseal.cfg` | a witness for `FelixRaftSwitchReseal.cfg` | violate `NeverSwitchesAfterReseal`: the switch completes from the second seal |
| `FelixRaftSwitchInFlight.cfg` | the seal leader has a write in flight at the seal; followers catch up; every rule on | pass the above and `HybridAcksInBase`, `LeaderAcksInBase`, `NoAckAfterHandOver` (0.38M distinct states) |
| `FelixRaftSwitchInFlightClaimFirst.cfg` | the record at `N` before the write is answered (`ClaimBeforeQuiesce`) | violate `LeaderAcksInBase`: the write is acknowledged above `N` |
| `FelixRaftSwitchInFlightFailover.cfg` | `InFlight` with a failover after the lease lapses; the write may be a `Quorum` one | pass the same (3.3M distinct states, 6 min on 10 workers) |
| `FelixRaftSwitchInFlightFailoverLeaseAtEntry.cfg` | a `Leader` write acknowledged whatever the lease (`LeaseAtEntryOnly`) | violate `NoAckAfterHandOver` |
| `FelixRaftSwitchFailoverWipe.cfg` | `InFlightFailover` with c lagging and one wipe of any copy | pass the same (14.6M distinct states, 16 min on 10 workers) |
| `FelixRaftSwitchFailoverWipeVotes.cfg` | a wiped copy answers the failover's fence (`WipedVotesInFailover`) | violate `HybridAcksInBase`: the fence's furthest copy lacks a record a majority acknowledged |
| `FelixRaftSwitchPowerLoss.cfg` | the seal leader has an unsynced tail and loses it; a failover follows | pass `HybridAcksInBase` and the above (1.5M distinct states) |
| `FelixRaftSwitchPowerLossLag.cfg` | the same with c lagging | pass the same (1.5M distinct states) |
| `FelixRaftSwitchPowerLossLagAll.cfg` | the same where any copy, not only the seal leader, may lose its tail | pass the same (1.89M distinct states) |
| `FelixRaftSwitchPowerLossPeriodic.cfg` | the same on a `Periodic` log (`SealPeriodic`) | violate `HybridAcksInBase`: the seal leader loses a record only it and b held on disk, and the failover seals without it |
| `FelixRaftSwitchPowerLossSameGen.cfg` | the seal leader appends `N` again after losing its tail (`ResealSameGen`) | violate `HybridAcksInBase` |
| `FelixRaftSwitchPowerLossFollowers.cfg` | every copy may lose its tail once, before it starts: a follower after acknowledging, the leader after reporting, a broker between its vote floor and its mark | pass the above (0.19M distinct states) |
| `FelixRaftSwitchPowerLossAckBeforeSync.cfg` | `N` acknowledged and reported before it is on disk (`AckBeforeSync`) | violate `BaseAgree`: a recorded voter loses `N` and starts with a shorter log |
| `FelixRaftSwitchReachStartCrash.cfg` | a witness for `FelixRaftSwitchPowerLossFollowers.cfg` | violate `NeverRestartsBeforeMark`: a broker crashes between its vote floor and its mark |
| `FelixRaftSwitchCopySource.cfg` | a learner copies the records below the base from the leader, with purges past `N` | pass the above (3.3M distinct states, 8 min on 10 workers) |
| `FelixRaftSwitchCopySourceAny.cfg` | a learner copies from any member, uncommitted tail included (`CopyFromAny`) | violate `StateMachineSafety` |
| `FelixRaftSwitchDigestTag.cfg` | a follower differs only in a producer tag | pass the above (0.45M distinct states) |
| `FelixRaftSwitchDigestTagSkipped.cfg` | the digest leaves the tag out (`DigestSkipsTag`) | violate `LeaderCompleteness` |
| `FelixRaftSwitchDigestSide.cfg` | a follower's dead-letter and group-cursor logs lack the leader's state | pass the above and `SideComplete` (0.45M distinct states) |
| `FelixRaftSwitchDigestSideSkipped.cfg` | the digest leaves the side logs out (`DigestSkipsSide`) | violate `SideComplete` |
| `FelixRaftSwitchVoteFloor.cfg` | members start with the vote floor; two campaigns, one Raft write | pass the above (0.45M distinct states) |
| `FelixRaftSwitchVoteFloorOff.cfg` | no floor (`NoVoteFloor`) | violate `LeaderCompleteness` |
| `FelixRaftSwitchSealHolds.cfg` | a sealed shard does not open without the control plane | pass the above (0.45M distinct states) |
| `FelixRaftSwitchSealHoldsReopen.cfg` | the sealed leader reopens on a timeout (`ReopenOnTimeout`) | violate `HybridAcksInBase` |
| `FelixRaftSwitchSealHoldsBallot.cfg` | sealed copies elect a hybrid leader (`BallotIgnoresSeal`) | violate `HybridAcksInBase` |
| `FelixRaftSwitchStartOrder.cfg` | a voter purges before it writes its mark | pass the above and `NeverReadsBelowBase` (0.45M distinct states) |
| `FelixRaftSwitchStartOrderMarkFirst.cfg` | the mark before the purge (`MarkFirst`) | violate `NeverReadsBelowBase` |
| `FelixRaftSwitchReachInFlightAck.cfg` | a witness for `FelixRaftSwitchInFlight.cfg` | violate `NeverSwitchesAfterLeaderAck` |
| `FelixRaftSwitchReachFailover.cfg` | a witness for `FelixRaftSwitchInFlightFailover.cfg` | violate `NeverSwitchesAfterFailover` |
| `FelixRaftSwitchReachPowerLoss.cfg` | a witness for `FelixRaftSwitchPowerLoss.cfg` | violate `NeverSwitchesAfterFailover` |
| `FelixRaftSwitchEnds.cfg` | liveness under `FairSpec`: a write in flight, c lagging, one follower wiped, one follower's power cut | pass `SwitchEnds` (21K distinct states) |
| `FelixRaftSwitchEndsLeaderWiped.cfg` | the same with the seal leader wipeable | violate liveness: a seal leader wiped before it reports needs a failover, which the model leaves unfair |
| `FelixRaftLease.cfg` | `FelixRaftLease.tla`: the first version's lease, three brokers, two terms, clocks gaining 1 or 2 units a tick, lease 2 against an election timeout of 4, no write, no restart, no bound on time | pass `LeaseExclusive`, `OneLeaderPerTerm` (0.57M distinct states). With no restart it does not yet gate the lease pull request (issue #2307) |
| `FelixRaftLeaseAck.cfg` | one write, lease 1 against an election timeout of 2 | pass every Part 1 check in [Raft leader leases](#raft-leader-leases) (1.7M distinct states) |
| `FelixRaftLeaseAckWide.cfg` | one write at lease 2 against 4; not registered, run by dispatch | pass the same |
| `FelixRaftLeaseDeliver.cfg` | two writes and the subscriber reading across a change of leader, no drift, lease and election timeout of one tick | pass the same (9.8M distinct states, 3.5 min) |
| `FelixRaftLeaseRestart.cfg` | `FelixRaftLease.cfg` with one restart; a restarted broker refuses votes for one election timeout | pass `LeaseExclusive`, `OneLeaderPerTerm` (4.1M distinct states) on the node layer's vote hold (issue #2307, `Group::open` and `Group::dispatch` in `raft/group.rs`) |
| `FelixRaftLeaseRestartRenews.cfg` | the same with the hold off and openraft 0.10.0's rule on: at a start the window is renewed when the stored vote is a leader's whose message the member took | pass the same (3.5M distinct states) |
| `FelixRaftLeaseRestartForgets.cfg` | neither rule: a restarted follower may vote at once | violate `LeaseExclusive` (issue #2307) |
| `FelixRaftLeaseRestoreLed.cfg` | `FelixRaftLeaseRestart.cfg` with no drift, lease and election timeout of 1 tick, three terms and one write, and the hold skipped for campaigning by a restarted broker whose stored vote is its own committed one (`led`): it took no later leader's message, so it promised nobody, and its lease died with the process. As a voter it is still held | pass `LeaseExclusive`, `OneLeaderPerTerm`, `NoAckBehindNewLeader`, `AckedSurvive`, `StateMachineSafety` (6.2M distinct states) |
| `FelixRaftLeaseReachRestoreLed.cfg` | a witness for `FelixRaftLeaseRestoreLed.cfg` | violate `NeverHoldSkipped`: a restarted broker leads inside its hold |
| `FelixRaftLeaseRestoreAnyVote.cfg` | the same with the hold skipped for any stored vote | violate `LeaseExclusive`: a follower that answered the leader restarts, campaigns at once, and a voter outside the leader's window elects it |
| `FelixRaftLeaseRestoreSingle.cfg` | `FelixRaftLeaseRestoreLed.cfg` with one voter, whose lease needs no answer (`Servers` is fixed, so nobody else can lead) | pass the same |
| `FelixRaftLeaseRestoreNamed.cfg` | `FelixRaftLeaseRestoreLed.cfg` with two restarts, so two of the three brokers (a quorum) can be inside their hold at once, and a broker inside its hold granting the candidate its stored vote names: the leader of its current term | pass the same (15.4M distinct states) |
| `FelixRaftLeaseReachHeldGrant.cfg` | a witness for `FelixRaftLeaseRestoreNamed.cfg` | violate `NeverHeldGrant`: a broker inside its hold grants a vote |
| `FelixRaftLeaseRestoreNamedAny.cfg` | the same with the stored vote exempting any candidate, not only the leader it names (`HoldExemptsAny`) | violate `LeaseExclusive` |
| `FelixRaftLeaseRestoreTransferStepDown.cfg` | `FelixRaftLeaseTransferStepDown.cfg` with both restart fast paths, one restart, two terms, no write and `ElectionTimeoutMin` = 1 (the parent has 0, so a stepped-down leader campaigning in the same tick is not checked): a leader that authorized a transfer restarts with its own vote stored and its transfer wiped, and campaigns at once | pass `LeaseExclusive`, `OneLeaderPerTerm` (4.8M distinct states) |
| `FelixRaftLeaseRestoreTransferThreeTerms.cfg` | `FelixRaftLeaseRestoreTransferStepDown.cfg` with three terms, under the view `RestartView` | pass `LeaseExclusive`, `OneLeaderPerTerm` (2.7M distinct states under the view) |
| `FelixRaftLeaseRestoreTransferStepDownWrite.cfg` | `FelixRaftLeaseRestoreTransferStepDown.cfg` with one write, under `RestartView` | pass the same and `NoAckBehindNewLeader`, `AckedSurvive`, `StateMachineSafety` (15.3M distinct states under the view) |
| `FelixRaftLeaseRestoreTransferThreeTermsWrite.cfg` | `FelixRaftLeaseRestoreTransferThreeTerms.cfg` with one write; not registered, run on a build box | pass the same as the two-term one (191M distinct states under the view, 90 minutes on 16 cores) |
| `FelixRaftLeaseReachRestoreTransferThreeTerms.cfg` | a witness for it, with the second term won on the transfer (`SecondTermByTransfer`) | violate `NeverThirdTermOnHeldGrant`: the transfer's target leads a third term with a voter in that term inside its hold, a held voter having granted a vote, while the leader that started the transfer still leads the first |
| `FelixRaftLeaseReachRestoreTransferThreeTermsWrite.cfg` | the same with one write | violate `NeverThirdTermLocalAck`: that third-term leader acknowledges the write under its lease |
| `FelixRaftLeaseRestoreStepDown.cfg` | the same with three terms and no transfer (`ElectionTimeoutMin` = 1 as well): a leader that voided a term restarts with its void wiped and campaigns in a third term | pass `LeaseExclusive`, `OneLeaderPerTerm` (2.6M distinct states) |
| `FelixRaftLeaseStepDown.cfg` | `FelixRaftLease.cfg` with no drift, lease 2 against an election timeout of 2, the role read late, one step-down on a higher term (the leader adopts and grants the candidate's vote), openraft's grant to the leader a voter follows, `ElectionTimeoutMin` = 1 below the lease, the void on a higher term, three terms | pass `LeaseExclusive`, `OneLeaderPerTerm` (3.6M distinct states) |
| `FelixRaftLeaseReachLeaseAfterVoid.cfg` | `FelixRaftLeaseStepDown.cfg` with two terms | violate the witness `NeverLeaseAfterVoid`: a broker that voided a term passes the check in a later one |
| `FelixRaftLeaseStepDownNoVoid.cfg` | `FelixRaftLeaseStepDown.cfg` with no void | violate `LeaseExclusive` (issue #2249) |
| `FelixRaftLeaseStepDownSync.cfg` | the same with no void and the role read when the check runs | pass `LeaseExclusive`, `OneLeaderPerTerm` (0.39M distinct states) |
| `FelixRaftLeaseStepDownWrite.cfg` | lease 1 against an election timeout of 1, `ElectionTimeoutMin` = 0 (the stepped-down leader campaigns in the same tick), two terms, two step-downs and one write | pass the same, `NoAckBehindNewLeader`, `AckedSurvive`, `StateMachineSafety` (2.0M distinct states) |
| `FelixRaftLeaseReachStepDownLocalAck.cfg` | a witness for `FelixRaftLeaseStepDownWrite.cfg` | violate `NeverLocalAck`: a write is acknowledged on local durability |
| `FelixRaftLeaseStepDownDrift.cfg` | `FelixRaftLeaseStepDownWrite.cfg` with no write and clocks gaining 1 or 2 a tick, lease 1 against an election timeout of 2 | pass `LeaseExclusive`, `OneLeaderPerTerm` (0.46M distinct states) |
| `FelixRaftLeaseTransfer.cfg` | lease 2 against an election timeout of 2, no drift, `ElectionTimeoutMin` = 1, the role read late and one transfer: heartbeats stop, followers that take it clear their window, the target campaigns at once, the transfer may expire; Felix voids the lease before the send | pass `LeaseExclusive`, `OneLeaderPerTerm` (3.0M distinct states) |
| `FelixRaftLeaseTransferKeepsLease.cfg` | the same with no void | violate `LeaseExclusive` |
| `FelixRaftLeaseTransferVoidLate.cfg` | the same with the void a separate later step | violate `LeaseExclusive` |
| `FelixRaftLeaseTransferThreeTerms.cfg` | the transfer at lease 1 against an election timeout of 1, three terms: a broker that voided term 1 is elected in term 2 and votes in term 3 | pass `LeaseExclusive`, `OneLeaderPerTerm` (6.1M distinct states) |
| `FelixRaftLeaseTransferVoidEquality.cfg` | the same with the void one term, overwritten by the next and compared by equality | violate `LeaseExclusive` |
| `FelixRaftLeaseTransferStepDown.cfg` | `FelixRaftLeaseTransferThreeTerms.cfg` with `ElectionTimeoutMin` = 0 and one step-down as well | pass `LeaseExclusive`, `OneLeaderPerTerm` (16.8M distinct states, 38 min on a CI runner) |
| `FelixRaftLeaseTransferStepDownNoVoid.cfg` | the same with no void on a higher term | violate `LeaseExclusive` |
| `FelixRaftLeaseTransferWrite.cfg` | the transfer at lease 1 against an election timeout of 1, two terms and one write | pass the same, `NoAckBehindNewLeader`, `AckedSurvive`, `StateMachineSafety` (19.9M distinct states, 40 min on a CI runner) |
| `FelixRaftLeaseTransferDrift.cfg` | `FelixRaftLeaseTransferWrite.cfg` with no write and clocks gaining 1 or 2 a tick, lease 1 against an election timeout of 2 | pass the same (4.4M distinct states) |
| `FelixRaftLeaseSuspend.cfg` | lease 2 against an election timeout of 2, no drift, one suspend: the clock stops, the broker takes no step, and on waking it refuses for one lease | pass `LeaseExclusive`, `OneLeaderPerTerm` (0.38M distinct states) |
| `FelixRaftLeaseSuspendUnchecked.cfg` | the same with no wake check (also a VM pause) | violate `LeaseExclusive` |
| `FelixRaftLeaseSuspendLateCheck.cfg` | the same with the jump seen by its own step after the wake, as a background watch would | violate `LeaseExclusive` |
| `FelixRaftLeaseSuspendRoleLate.cfg` | the suspend at lease 1 against an election timeout of 1, the role read late and one write | pass the same, `NoAckBehindNewLeader`, `AckedSurvive`, `StateMachineSafety` (8.4M distinct states) |
| `FelixRaftLeaseSuspendDrift.cfg` | `FelixRaftLeaseSuspendRoleLate.cfg` with no write and clocks gaining 1 or 2 a tick, lease 1 against an election timeout of 2 | pass the same (2.8M distinct states) |
| `FelixRaftLeaseLong.cfg` | a lease of 3 against an election timeout of 4, one more than the inequality allows | violate `LeaseExclusive` |
| `FelixRaftLeaseDrift.cfg` | clocks gain up to 4 units a tick while the inequality was given 2 | violate `LeaseExclusive` |
| `FelixRaftLeaseFromAck.cfg` | the lease runs from when the answer came back, not from the hand-off | violate `LeaseExclusive` |
| `FelixRaftLeaseVoteInWindow.cfg` | a follower grants a vote inside its refusal window | violate `LeaseExclusive` |
| `FelixRaftLeaseAckLong.cfg` | `FelixRaftLeaseAck.cfg` with a lease of 2 against an election timeout of 2 | violate `NoAckBehindNewLeader` |
| `FelixRaftLeaseDeliverUncommitted.cfg` | the subscriber reads the leader's whole log | violate `DeliveredNeverReplaced` |
| `FelixRaftLeaseReachLocalAck.cfg` | witness: a write acknowledged on local durability under the lease | violate `NeverLocalAck` |
| `FelixRaftLeaseReachSoleLocalAck.cfg` | witness for `FelixRaftLeaseRestoreSingle.cfg`: the only voter acknowledges a write on its lease | violate `NeverLocalAck` |
| `FelixRaftLeaseReachRenewed.cfg` | witness: a lapsed lease makes a write wait for commit and that commit renews it | violate `NeverLapsedThenRenewed` |
| `FelixRaftLeaseReachFailover.cfg` | witness: a failover after the old lease ran out, the new leader passing the check | violate `NeverFailoverAfterLease` |
| `FelixRaftLeaseStore.cfg` | later design: store-liveness leases with the group asleep, three liveness heartbeats, one restart, epochs to 3, lease 1 against support of 2 | pass `LeaseExclusive`, `NoAckBehindNewLeader`, `OneLeaderPerTerm` (1.6M distinct states) on rules the design page does not state (issue #2307) |
| `FelixRaftLeaseStoreWide.cfg` | four liveness heartbeats | pass the same on the same rules (16.3M distinct states, 36 min in CI) |
| `FelixRaftLeaseStoreStall.cfg` | one broker's disk stalls, no restart | pass the same and `StalledLeaseLapses` on the same rules (1.2M distinct states) |
| `FelixRaftLeaseStoreNotDurable.cfg` | support is lost at a restart | violate `LeaseExclusive` |
| `FelixRaftLeaseStoreVote.cfg` | a vote is granted while support for the leader's store stands | violate `LeaseExclusive` |
| `FelixRaftLeaseStoreKept.cfg` | a restarted leader leads on and its lease check does not compare epochs | violate `LeaseExclusive` |
| `FelixRaftLeaseStoreResupport.cfg` | a withdrawal does not raise the epoch | violate `LeaseExclusive` |
| `FelixRaftLeaseStoreWithdrawEarly.cfg` | support is withdrawn before its expiry | violate `LeaseExclusive` |
| `FelixRaftLeaseStoreLong.cfg` | a lease of 2 against support of 2 | violate `LeaseExclusive` |
| `FelixRaftLeaseStoreStalledAsks.cfg` | a broker with a stalled disk keeps sending liveness heartbeats | violate `StalledLeaseLapses` |
| `FelixRaftLeaseStoreReachLocalAck.cfg` | witness: the first write after sleep acknowledged locally with no group message | violate `NeverLocalAck` |
| `FelixRaftLeaseStoreReachFailover.cfg` | witness: a failover after support was withdrawn, the new leader passing the check | violate `NeverFailoverAfterLease` |
| `FelixRaftLeaseSleep.cfg` | `FelixRaftLease.cfg` with sleep (issue #2239): up to two wakes not caused by the leader start a vote hold that may end early; ending it ends only the hold, and a sleep answer renews nothing | pass `LeaseExclusive` |
| `FelixRaftLeaseSleepHoldEndClearsWindow.cfg` | the hold's early end also clears openraft's refusal window | violate `LeaseExclusive` |
| `FelixRaftLeaseSleepAnswerRenews.cfg` | a sleep answer renews the lease, though the follower's window did not restart | violate `LeaseExclusive` |
| `FelixRaftSleep.cfg` | The handshake with every rule on: a write, an audit, a lost request or answer, a restart, a false alarm about the leader | pass on two rules the design page states and nobody has built (issue #2310) |
| `FelixRaftSleepWrite.cfg` | Writes arriving during the handshake are committed and no member sleeps behind | pass on two rules the design page states and nobody has built (issue #2310) |
| `FelixRaftSleepLeaderDies.cfg` | The leader's broker dies; liveness alone (audit off) elects a leader | pass on two rules the design page states and nobody has built (issue #2310) |
| `FelixRaftSleepLivenessMisses.cfg` | Liveness misses the death; the audit alone elects a leader | pass on two rules the design page states and nobody has built (issue #2310) |
| `FelixRaftSleepFalseAlarm.cfg` | A false alarm about a healthy leader deposes nobody, given that the ask arrives and the hold outlasts the answer | pass on two rules the design page states and nobody has built (issue #2310). It does not test that the hold is long enough: the model has no clock and a hold ends only when no live leader could still answer |
| `FelixRaftSleepRestart.cfg` | A restarted member holds until it hears the leader, given that the hold outlasts the leader noticing the new epoch | pass on two rules the design page states and nobody has built (issue #2310). It does not test that the hold is long enough: the model has no clock and a hold ends only when no live leader could still answer |
| `FelixRaftSleepAnyState.cfg` | Members fall asleep in any state with no handshake; safety only | pass |
| `FelixRaftSleepEnds.cfg` | Every behaviour ends (temporal, no symmetry) | pass on two rules the design page states and nobody has built (issue #2310) |
| `FelixRaftSleepNoWake.cfg` | Neither wake path: the group never elects | violate `QuiescentLed` |
| `FelixRaftSleepCampaignOnWake.cfg` | A woken follower campaigns without asking | violate `NoNeedlessDeposal` |
| `FelixRaftSleepRestartNoHold.cfg` | A restarted member ticks at once | violate `NoNeedlessDeposal` |
| `FelixRaftSleepLeaderSleepsFirst.cfg` | The leader sleeps before the followers answer | violate `NoNeedlessDeposal` |
| `FelixRaftSleepAcceptUnchecked.cfg` | A sleep request accepted without comparing the log position | violate `AsleepIsLevel` |
| `FelixRaftSleepHeartbeatKeepsProposal.cfg` | A heartbeat during the handshake leaves the proposal open | violate `NoNeedlessDeposal` |
| `FelixRaftSleepHoldTooShort.cfg` | A hold shorter than the ask's round trip | violate `NoNeedlessDeposal` |
| `FelixRaftSleepSleepUnsupported.cfg` | A follower sleeps for a leader it no longer supports | violate `QuiescentLed` |
| `FelixRaftSleepFalseAlarmFollower.cfg` | Design as written: a false alarm about a follower lets the leader sleep without it | violate `NoNeedlessDeposal` (issue #2310) |
| `FelixRaftSleepFalseAlarmFollowerBehind.cfg` | Design as written: the same alarm leaves the whole group asleep with a member behind | violate `AsleepIsLevel` (issue #2310) |
| `FelixRaftSleepAskLost.cfg` | Design as written: the ask after a false alarm is lost, the hold runs out and the follower deposes a healthy leader | violate `NoNeedlessDeposal` (issue #2320) |
| `FelixRaftSleepReachWakeOnWrite.cfg` | Witness: a group sleeps, wakes on a write and sleeps again | violate `NeverWakesOnWrite` |
| `FelixRaftSleepReachAuditElection.cfg` | Witness: an election through the audit alone | violate `NeverElectsAfterDyingAsleep` |
| `FelixRaftSleepWake.cfg` | The second design on issue #2239, every rule on: pre-vote, the vote hold after a wake, the request to a left-out member, the waking refusal, the audit that asks first, a lease that lapses in sleep. One write, one sleep, one lost audit heartbeat, one false alarm, one restart | pass |
| `FelixRaftSleepWakeWrite.cfg` | A write reaches a sleeping leader whose lease lapsed; it waits for a heartbeat round | pass `NoWriteRefused`, `QuiescentLevel` |
| `FelixRaftSleepAuditLost.cfg` | A lost audit heartbeat fires a follower's audit under a healthy leader; it asks first | pass `NoNeedlessDeposal` |
| `FelixRaftSleepFalseAlarmFollowerAsked.cfg` | `FelixRaftSleepFalseAlarmFollower.cfg` with the second design's rules | pass `NoNeedlessDeposal` |
| `FelixRaftSleepFalseAlarmFollowerAskedLost.cfg` | the same with one request or answer lost, so the left-out member stays awake under a sleeping leader | pass `NoNeedlessDeposal`: its pre-vote wakes the others, who hold |
| `FelixRaftSleepFalseAlarmFollowerBehindAsked.cfg` | `FelixRaftSleepFalseAlarmFollowerBehind.cfg` with the second design's rules | pass `AsleepIsLevelCounted`, `QuiescentLevel` |
| `FelixRaftSleepTtl.cfg` | A cache group's expiry timer wakes a sleeping leader, which proposes the delete; no audit | pass `QuiescentTtl` |
| `FelixRaftSleepMidHandshake.cfg` | The leader's broker restarts or dies during the handshake, one request or answer lost | pass |
| `FelixRaftSleepWriteBeforeRound.cfg` | `FelixRaftSleepWakeWrite.cfg` with the write proposed at once after the wake; openraft refuses it (LeaseExpired) | violate `NoWriteRefused` |
| `FelixRaftSleepAuditCampaigns.cfg` | `FelixRaftSleepAuditLost.cfg` with a follower that ticks at once after its audit | pass: the vote hold drops its pre-vote. The ask saves a round; the hold keeps the leader |
| `FelixRaftSleepFalseAlarmFollowerAskedLostDroppedPreVoteGrants.cfg` | a pre-vote the hold drops counts as granted, as openraft's default `pre_vote` answers | violate `NoNeedlessDeposal` |
| `FelixRaftSleepFalseAlarmFollowerAskedLostNoVoteHold.cfg` | no vote hold: a sleeper woken by a pre-vote grants it | violate `NoNeedlessDeposal` |
| `FelixRaftSleepFalseAlarmFollowerAskedLostNoPreVote.cfg` | no pre-vote: the member raises its term | violate `NoNeedlessDeposal` |
| `FelixRaftSleepFalseAlarmFollowerAskedLostNoLeftOutAsked.cfg` | no request to the left-out member | pass: the vote hold keeps the leader |
| `FelixRaftSleepFalseAlarmFollowerBehindAskedNoRefusalWakes.cfg` | a refusal does not wake the leader | pass: the left-out member is caught up later |
| `FelixRaftSleepNoTtlWake.cfg` | `FelixRaftSleepTtl.cfg` with a timer that does not wake the leader | violate `QuiescentTtl` |
| `FelixRaftSleepReachMidHandshake.cfg` | Witness for `FelixRaftSleepMidHandshake.cfg` | violate `NeverElectedMidHandshake`: a leader is elected with the old one's request still out |
| `FelixRaftSleepTtlWrite.cfg` | `FelixRaftSleepTtl.cfg` with two writes: one can reach the leader between the expiry timer and its delete, which names the version the timer saw | pass `ExpiryKeepsNewer` |
| `FelixRaftSleepTtlWriteUnconditional.cfg` | the same with a delete that removes whatever the key holds | violate `ExpiryKeepsNewer` |
| `FelixRaftSleepTtlWriteReachRace.cfg` | Witness for `FelixRaftSleepTtlWrite.cfg` | violate `NeverExpirySkipsNewer`: the delete commits after a write its timer did not see |
| `FelixRaftCache.cfg` | `FelixRaftCache.tla`: the cache shard's state machine (issue #2238), two members, an add and a put-if-absent, three proposals with retries, one leader change, one crash, two snapshots, one read, no clock | pass |
| `FelixRaftCacheClock.cfg` | expiry, with clocks 0..2 that differ by member, an expiring put, a put-if-absent and one expiry delete; no snapshot | pass |
| `FelixRaftCacheDedup.cfg` | retries of a put, a put-if-absent and a delete; three proposals, one crash, one snapshot | pass `AppliedOnce`, `AnswersKept` |
| `FelixRaftCacheExpiry.cfg` | the expiry delete against a put that refreshes the key; clocks 0..1 | pass `ExpiryRemovesItsVersion` |
| `FelixRaftCacheClockSnapshot.cfg` | expiry with a snapshot, an install and a crash; clocks 0..2 | pass `StampsMonotone` |
| `FelixRaftCacheNoRequestId.cfg` | adds are applied again on a retry | violate `SumExact`: a retry counts twice |
| `FelixRaftCacheDedupPutNotDeduped.cfg` | puts are applied again on a retry | violate `AnswersKept`: the retry overwrites a later write and answers a new version |
| `FelixRaftCacheDedupPutAbsentNotDeduped.cfg` | put-if-absents are applied again on a retry | violate `AppliedOnce`: the retry brings back a deleted key |
| `FelixRaftCacheDedupDeleteNotDeduped.cfg` | deletes are applied again on a retry | violate `AppliedOnce`: the retry removes a later write |
| `FelixRaftCacheSnapshotDropsDedup.cfg` | the snapshot leaves out the applied request ids | violate `SumExact` |
| `FelixRaftCacheSnapshotIdAhead.cfg` | the snapshot's id is read after its state | violate `MembersAgree` |
| `FelixRaftCachePurgePastSnapshot.cfg` | purge goes up to what the member applied | violate `LiveReadable` |
| `FelixRaftCacheReadNoApplyWait.cfg` | a read is answered before the leader applied its commit index | violate `ReadsFresh` |
| `FelixRaftCacheClockApplyLocalClock.cfg` | apply checks expiry on the member's clock | violate `MembersAgree` |
| `FelixRaftCacheClockReadsLocalClock.cfg` | a read checks expiry on the leader's clock and answers without the delete | violate `OneClock` |
| `FelixRaftCacheClockReadsLogTime.cfg` | a read checks expiry at the log's time only | violate `ReadsNotStale`: an idle group reads an expired key as present |
| `FelixRaftCacheClockStampNotMonotone.cfg` | a leader stamps its own clock even when behind | violate `OneClock` |
| `FelixRaftCacheClockFloorFromCommitted.cfg` | the stamp floor ignores the uncommitted tail a new leader inherited | violate `StampsMonotone` |
| `FelixRaftCacheClockFloorCountsBlank.cfg` | the stamp floor reads a blank entry's time | violate `StampsMonotone` |
| `FelixRaftCacheExpiryUnconditional.cfg` | the expiry delete removes whatever the key holds | violate `ExpiryRemovesItsVersion`: a put that committed before the delete is lost |
| `FelixRaftCacheClockSnapshotDropsTime.cfg` | the snapshot leaves out the log's time | violate `StampsMonotone`: a leader that installed it stamps from its own clock |
| `FelixRaftCacheReachInstallRead.cfg` | witness: a member installs the leader's snapshot, then leads and serves a read | violate `NeverReadAfterInstall` |
| `FelixRaftCacheReachRetry.cfg` | witness: a retried add is committed twice and applied | violate `NeverRetryApplied` |
| `FelixRaftCacheDedupReachRetryAnswer.cfg` | witness: a request is committed twice and then answered | violate `NeverRetryAnswered` |
| `FelixRaftCacheClockReachExpiry.cfg` | witness: a read finds the key expired, then a put-if-absent takes it | violate `NeverExpiredThenTaken` |
| `FelixRaftCacheExpiryReachRefresh.cfg` | witness: an expiry delete commits after a newer write and leaves it | violate `NeverExpirySkipsNewer` |
| `FelixRaftCacheExpiryReachExpireRead.cfg` | witness: a read waits for the expiry delete and answers absent | violate `NeverReadAfterExpiry` |
| `FelixRaftCacheClockSnapshotReachInstallStamp.cfg` | witness: a leader that installed a snapshot stamps from the snapshot's time, ahead of its clock | violate `NeverStampFromSnapshot` |
| `FelixRaftCacheDelete.cfg` | a delete against expiry: an expiring put and a delete, three proposals (a retry moves the log's time), one expiry delete, clocks 0..2, one read | pass `OneClock` (6.3M distinct states) |
| `FelixRaftCacheDeleteSnapshot.cfg` | a snapshot that holds live records only (`SnapshotDropsExpired`): an expiring put and a delete, three proposals, one expiry delete, clocks 0..1, one crash, one snapshot, one read | pass `AnswersKept`, `MembersAgree` (31.2M distinct states) |
| `FelixRaftCachePutAbsentSnapshot.cfg` | the same with a put-if-absent in place of the delete | pass (28.4M distinct states) |
| `FelixRaftCacheCond.cfg` | a put and a delete that name a version, against an expiring put; three proposals, one expiry delete, clocks 0..1, one read | pass `CondExact`, `OneClock` (1.3M distinct states) |
| `FelixRaftCacheCondSnapshot.cfg` | `FelixRaftCacheDeleteSnapshot.cfg` with a conditional put in place of the delete: a refusal answers the same version on a member that restored the snapshot and on one that replayed the log | pass `AnswersKept`, `ProjectionIsFold` (19.5M distinct states) |
| `FelixRaftCacheDeleteSeesExpired.cfg` | a delete treats an expired record as present | violate `OneClock`: a read answers absent, then the delete removes a version |
| `FelixRaftCacheDeleteSnapshotSeesExpired.cfg` | the same with a snapshot that dropped the record | violate `AnswersKept`: a member that replayed the log removes a version, one that restored the snapshot answers absent |
| `FelixRaftCachePutAbsentSnapshotSeesExpired.cfg` | a put-if-absent treats an expired record as present, with a snapshot that dropped it | violate `MembersAgree` |
| `FelixRaftCacheCondSeesExpired.cfg` | a conditional write matches the version of an expired record | violate `OneClock` |
| `FelixRaftCacheCondSnapshotSeesExpired.cfg` | the same with a snapshot that dropped the record | violate `AnswersKept`: a member that replayed the log applies the write, one that restored the snapshot refuses it |
| `FelixRaftCacheDeleteReachExpired.cfg` | witness: a delete finds an expired record that no expiry delete removed and answers absent | violate `NeverDeleteOfExpired` |
| `FelixRaftCacheDeleteSnapshotReachDropped.cfg` | witness: a member restores a snapshot that left out an expired record while another still holds it | violate `NeverDroppedAndKept` |
| `FelixRaftCacheCondReachApplied.cfg` | witness: a conditional write applies | violate `NeverCondApplied` |
| `FelixRaftCacheCondReachStale.cfg` | witness: a conditional write is refused because a newer write replaced the version it named | violate `NeverCondStale` |
| `FelixRaftCacheTrim.cfg` | the applied-id table trimmed by entries: an add and a put from one producer, each entry carrying the producer's floor, one retire, four proposals (retries and late copies included), one leader change, one crash, two snapshots | pass `ForgetsOnlyDone`, `RetriesKeepAnswers`, `AppliedOnce`, `MembersAgree` (63.5M distinct states, depth 36, 39 min on a 32-core build box) |
| `FelixRaftCacheTrimRetireDropsFloor.cfg` | retire forgets the producer, floor included | violate `AppliedOnce`: a late copy of the add commits after the retire and is applied again |
| `FelixRaftCacheTrimSnapshotDropsFloor.cfg` | the snapshot keeps the answers and leaves out the floor | violate `MembersAgree`: in six steps a member restores a snapshot holding floor 0 while the others hold floor 1. The check compares state, so this is the difference itself; the trace does not go on to a retry that the two members answer differently |
| `FelixRaftCacheTrimRetireLocal.cfg` | the leader forgets a retired producer itself, with no entry | violate `MembersAgree` |
| `FelixRaftCacheTrimFloorPastUnanswered.cfg` | the producer sends its own sequence as the floor, past a request it has no answer for | violate `ForgetsOnlyDone`: that request commits later and is answered "forgotten", never applied |
| `FelixRaftCacheTrimNoFloorClamp.cfg` | the producer sends its sequence plus one as the floor and apply does not clamp it to the entry's sequence | violate `ForgetsOnlyDone`: the first copy drops its own answer, and a retry that commits before the answer reaches the producer is answered "forgotten" |
| `FelixRaftCacheFull.cfg` | the state bound (issue #2460): a bound of one, an add, a delete and a put, four proposals with retries, one leader change, one crash, one snapshot. The second of the add and the put answers "full", and a retry after the delete gets the same answer | pass `FullFinal`, `SumExact`, `AnswersKept` |
| `FelixRaftCacheFullCr0.cfg` | the same with no crash | pass the same (9.8M distinct states, depth 26, 8 min on a CI runner) |
| `FelixRaftCacheFullSn0.cfg` | the same with no snapshot | pass the same (1.9M distinct states, depth 29, 2 min on a CI runner) |
| `FelixRaftCacheFullSnapshot.cfg` | the bound with a snapshot that holds live records only: an expiring put and an add, clocks 0..1, one crash, one snapshot. A member that restored the snapshot and one that replayed the log judge the add the same | pass `MembersAgree`, `ProjectionIsFold` |
| `FelixRaftCacheFullNotRecorded.cfg` | a "full" answer is not kept | violate `FullFinal`: a retry after the delete applies the add its first commit refused |
| `FelixRaftCacheFullSnapshotRawSize.cfg` | the bound counts an expired record no expiry delete removed yet | violate `MembersAgree`: the member that replayed the log answers "full", the one that restored the snapshot applies the add |
| `FelixRaftCacheFullReachFull.cfg` | witness: a write is answered "full" | violate `NeverFull` |
| `FelixRaftCacheBatch.cfg` | entries of up to two writes: a put-if-absent, a put and a conditional put, three proposals with retries, one leader change, one crash, one snapshot, one read | pass `VersionNamesItsWrite`, `AppliesWholeEntries`, `CondExact`, `AnswersKept` |
| `FelixRaftCacheBatchRefusedNoOffset.cfg` | a write that changes nothing gives its offset to the next write | violate `VersionNamesItsWrite`: a put after a refused put-if-absent takes the refused write's offset |
| `FelixRaftCacheBatchShareVersion.cfg` | every write of an entry takes the entry's first offset | violate `VersionNamesItsWrite`: two writes of one batch share a version |
| `FelixRaftReplace.cfg` | `FelixRaftReplace.tla`: one in-memory shard on two brokers, drains, operator moves and undrains (two moves), no drift, lease 2 against an expiry of 2, one registration after a down, one write, two messages in flight, four assignment writes; the release, the report by generation, the lease, and the answer check for both the close and the lease | pass `AtMostOneAdmitting`, `GenerationsRise` (186.7M distinct states, depth 45, 1 h 10 min on a CI runner); runs nightly and when the spec changes |
| `FelixRaftReplaceDrift.cfg` | `FelixRaftReplace.cfg` with clocks gaining 1 or 2 a tick, lease 2 against an expiry of 4, one suspend | not registered: no violation by the six-hour limit (710M distinct, 264M queued) |
| `FelixRaftReplaceNoReport.cfg` | the successor is placed in the same write that moves a live owner, as before #3526 | violate `AtMostOneAdmitting`: the drain overlap, at depth 5 |
| `FelixRaftReplaceIgnoresLease.cfg` | a group ignores the lease | violate `AtMostOneAdmitting`: the partition overlap, at depth 6 |
| `FelixRaftReplaceNoAnswerCheck.cfg` | no answer check for a close (the memory group's `MemoryWrite::answer`) | violate `AtMostOneAdmitting`: a write admitted before the close is answered after the successor opens |
| `FelixRaftReplaceAnswerNoLease.cfg` | the answer check reads the close but not the lease, as #3526's `fence::answer` does | violate `AtMostOneAdmitting`: a write admitted under the lease is answered after the silent owner was declared down and the shard placed again |
| `FelixRaftReplaceClockStops.cfg` | the lease clock stops while the broker is suspended | violate `AtMostOneAdmitting` |
| `FelixRaftReplaceReachMove.cfg` | witness: the first owner answers a write, the successor is placed on its report and answers one | violate `NeverMoves` |
| `FelixTenantKeyRetire.cfg` | `FelixTenantKeyRetire.tla`: one broker, two versions of one tenant and one of another, a key that may fail to open, a keyring made, moved into `.kept/` and copied back, a frame copy, an upload and an offloaded entry naming no version, with the model's fixes | pass `KeysKept` and `RetireSafe` (10.4M distinct states, about 6 minutes) |
| `FelixTenantKeyRetireRestore.cfg` | one broker, three versions, a restart and a restore with or without a storage id rotation, before or after a retire | pass the same |
| `FelixTenantKeyRetireFleetDead.cfg` | two brokers, a restore with or without a rotation, a disk started under a third node id, a declare-dead | pass the same |
| `FelixTenantKeyRetireFleetImport.cfg` | two brokers, a declare-dead, a record delete and an import of a control-plane backup | pass the same (21.7M distinct states, 17 minutes) |
| `FelixTenantKeyRetireFleetImportOneDisk.cfg` | one disk under two node ids in turn, a declare-dead, a record delete and an import | pass the same |
| `FelixTenantKeyRetireLevels.cfg` | one broker from metadata level 65, a key that may fail to open | pass the same |
| `FelixTenantKeyRetireReachRetire.cfg` | witness: a version is retired | violate `NeverRetires` |
| `FelixTenantKeyRetireReachSalvage.cfg` | witness: a broker runs registered on a disk restored with a keyring under a retired version | violate `NeverSalvages` |
| `FelixTenantKeyRetireFleetCreate.cfg` | two brokers, a keyring made, a restart, a declare-dead and a record delete | pass the same |
| `FelixTenantKeyRetireFleetKept.cfg` | two brokers, a keyring moved into `.kept/` and copied back, a restart, a declare-dead and a record delete | pass the same |
| `FelixTenantKeyRetireFleetCopy.cfg` | two brokers, a frame copy, a restart, a declare-dead and a record delete | pass the same |
| `FelixTenantKeyRetireFleetOffload.cfg` | two brokers, an upload, a restart, a declare-dead and a record delete | pass the same |
| `FelixTenantKeyRetireFleetImportCreate.cfg` | two brokers, a keyring made and an import | pass the same (41.7M distinct states, 27 minutes) |
| `FelixTenantKeyRetireFleetRestoreCreate.cfg` | two brokers, a keyring made, a restart, a restore with or without a rotation and a declare-dead | pass the same (31.5M distinct states, 14 minutes) |
| `FelixTenantKeyRetireReachAfterImport.cfg` | witness: a version is retired after an import | violate `NeverRetiresAfterImport` |
| `FelixTenantKeyRetireReachAfterDelete.cfg` | witness: a version is retired after a record delete | violate `NeverRetiresAfterDelete` |
| `FelixTenantKeyRetireReachAfterDeclare.cfg` | witness: a version is retired after a declare-dead | violate `NeverRetiresAfterDeclare` |
| `FelixTenantKeyRetireRestoreImport.cfg` | one broker, a disk restore possibly after a retire, and an import of a backup that may predate it | pass the same |
| `FelixTenantKeyRetireUnsureFleet.cfg` | two brokers, the second with an offloaded entry naming no version, registering after a retire | pass the same |
| `FelixTenantKeyRetireUnsureFleetRestore.cfg` | `UnsureFleet` with a restart and a disk restore | pass the same (13.9M distinct states, 12 minutes) |
| `FelixTenantKeyRetireImportReturnKeyed.cfg` | two brokers with keyrings: the second rewraps and stops, an import of a backup from before it registered runs, and it comes back | pass the same (58.8M distinct states, 29 minutes) |
| `FelixTenantKeyRetireImportReturnCreate.cfg` | the same with a keyring made, and a census that gives up instead of re-reading | no violation in 108M distinct states (55 minutes, unfinished); not registered, runs nightly (`tla-walk.yml`) |
| `FelixTenantKeyRetireReach*.cfg` (ten, one per fleet configuration above) | witnesses at each configuration's bounds: a version retired after its writes, restore or import, or an offloaded entry under a retired version | violate the named witness |
| `FelixTenantKeyRetireInFlight.cfg` | one broker with a keyring made, moved into `.kept/` and copied back and a frame copy, under the census code's in-flight changes (`census::Change`) | pass the same |
| `FelixTenantKeyRetireRecordAfter.cfg` | as first designed: a rename records itself in the change log after it completes | violate `RetireSafe` |
| `FelixTenantKeyRetireDeleteCurrent.cfg` | as first designed: a delete is refused only for a census that blocks a version not current | violate `RetireSafe` |
| `FelixTenantKeyRetireDeleteCensus.cfg` | a delete refused only for a census that blocks any version, current included | violate `RetireSafe` |
| `FelixTenantKeyRetireCreationLock.cfg` | no creation lock | violate `RetireSafe` |
| `FelixTenantKeyRetireRegistry.cfg` | no handle registry | pass: the change log recorded under the lock covers it |
| `FelixTenantKeyRetireRegistryCounterAfterLock.cfg` | no handle registry, and the change recorded after the creation lock is let go | violate `RetireSafe` |
| `FelixTenantKeyRetireSeqCheck.cfg` | no `keys_seq` check | violate `RetireSafe` |
| `FelixTenantKeyRetireBehind.cfg` | one `keys_seq` and no `behind` | violate `RetireSafe` |
| `FelixTenantKeyRetireMergeCopy.cfg` | the key copy drops a version an answer leaves out | violate `KeysKept` |
| `FelixTenantKeyRetireClearOnRegister.cfg` | no census clear on registration | violate `RetireSafe` |
| `FelixTenantKeyRetireDeleteRefusal.cfg` | no delete refusal | violate `RetireSafe` |
| `FelixTenantKeyRetireClearOnImport.cfg` | no census clear on import | violate `RetireSafe` |
| `FelixTenantKeyRetireImportFloor.cfg` | no import report floor | pass: the counter set above both covers it |
| `FelixTenantKeyRetireKeepRecords.cfg` | an import replaces the node records | violate `RetireSafe` |
| `FelixTenantKeyRetireDeadAnyNodeId.cfg` | a dead storage id refused only under its own node id | violate `RetireSafe` |
| `FelixTenantKeyRetireDeadUnion.cfg` | an import replaces the dead set | violate `RetireSafe` |
| `FelixTenantKeyRetireLiveKey.cfg` | a current key pinned before the creation lock | violate `RetireSafe` |
| `FelixTenantKeyRetireCurrentFilter.cfg` | the report leaves out the broker's current version | pass: the `keys_seq` check covers it |
| `FelixTenantKeyRetireSalvageAfterRetire.cfg` | a retired version dropped on a census of an earlier process | violate `KeysKept` |
| `FelixTenantKeyRetireChangeCounter.cfg` | no change log | violate `RetireSafe` |
| `FelixTenantKeyRetireCounterUnderLock.cfg` | the change recorded after the creation lock is let go | pass: the registry covers it |
| `FelixTenantKeyRetireCounterUnderExclusive.cfg` | the counter read before the exclusive lock | violate `RetireSafe` |
| `FelixTenantKeyRetireRotatedFrom.cfg` | a registration that does not send the id it rotated from | violate `RetireSafe` |
| `FelixTenantKeyRetireCountUnsure.cfg` | an offloaded entry naming no version is not counted | violate `RetireSafe` |
| `FelixTenantKeyRetireCountOffloaded.cfg` | offloaded entries are not counted | violate `RetireSafe` |
| `FelixTenantKeyRetireSalvageKeepsUnsure.cfg` | the salvage rule drops a version of a tenant with an entry naming no version | violate `KeysKept` |
| `FelixTenantKeyRetireKeyFromAnswer.cfg` | a keyring made from the key copy before any answer of this process | violate `RetireSafe` |
| `FelixTenantKeyRetireCurrentFilterFleet.cfg` | `CurrentFilter` across two brokers with a keyring made, a restart, a declare-dead and a delete | pass |
| `FelixTenantKeyRetireImportFloorFleet.cfg` | `ImportFloor` across two brokers | pass |
| `FelixRaftCacheTrimReachForgotten.cfg` | witness: a late copy below the floor answers "forgotten" | violate `NeverForgotten` |
| `FelixRaftCacheTrimReachRetryAboveFloor.cfg` | witness: a retry commits after the floor passed the other request and keeps its answer | violate `NeverRetryAboveFloor` |
| `FelixRaftCacheTrimReachRetryAfterRetire.cfg` | witness: a late copy commits after the retire entry | violate `NeverRetryAfterRetire` |
| `FelixRaftCacheTrimReachInstalledFloor.cfg` | witness: a member installs a snapshot whose floor passed a request | violate `NeverInstalledFloor` |

### Pacing across shards

`FelixPlacementPacing.tla` is a second, much smaller model: many shards, no
records, only the copies placement starts and finishes. It checks the move
limits hold when every copy is one the store names -- a move's `successor`, a
replacement's `joining` -- and that a fence stands only on a move in flight.
A fenced leader that never reports drained serves again after
`FELIX_SHARD_FENCE_TIMEOUT_MS` (`FenceTimeOut`), which ends the move and its
fence together.
`FelixPlacementPacingUncountedReplacement.cfg` writes a replacement the way it
used to be, with nothing in the assignment saying a copy is running, and TLC
finds a move starting beside it under a limit of one.

It also models several instances planning at once. Each planner starts
copies from its own read: the lease holder, an instance that took a read
while it held the lease and has since lost it (the lease may change hands at
any step, which is expiry under a pause), and an operator's request, which
reads without the lease. A start is conditional on its shard being as read,
the generation check, and with `Fenced` on the placement token being
unchanged since the read, counting the planner's own writes. Every write
and every change of holder advances the token. `FelixPlacementPacingTwoPlanners.cfg`
holds the limit with the token; `FelixPlacementPacingUnfenced.cfg` drops it,
and TLC finds two planners each starting a copy on a different shard from a
read with one slot free, which is what two Postgres-backed instances could
do before the token.

### One record per commit

`FelixAtomicCommit.tla` is a small model of its own, for
[atomic commits](../atomic-commit.md): an event, a state update and an
enqueue written together on one shard. Leadership is plain Raft (the vote,
the committed mark counting only the leader's own generation) because the
question is not whether the log survives a failover, which `FelixRaft.tla`
answers, but whether a mixed batch survives it whole. Each broker keeps three
views of its log and applies committed records to them; `NoPartialCommit`
says no view set anywhere shows part of a commit, and `CommitSurvives` says a
commit any view shows is still in the leader's log.

The broker writes a commit as one record, and the model passes. Written as a
record per part, it fails even with the leader's mark stopping only at a
commit's end: replication ships by bytes, a follower can hold the event
without the state, and once promoted it keeps that half and its mark covers
it with its next commit. Applied a part at a time, it fails on one broker
with no failover at all. Those two are why the record is one record and why
the state view is updated under the ring's lock.

### A trim is a record

`FelixHeadTrim.tla` is a small model of its own for the conditional head
trim designed in issue 1662 and described in
[Conditional head trim](../replication-design.md#conditional-head-trim).
Nothing in it is built yet; every configuration says so in its evidence
line. Leadership is the same plain Raft as `FelixAtomicCommit.tla`, with a
generation-start record, so the question is only what a trim adds.

A trim is a record carrying the floor it asks for and its holder's tag,
appended only at the tail its holder expects. Each broker derives a head
entry from each trim record it holds, applies the floor when its commit
offset passes the entry, and deletes anywhere up to the lower of that floor and its
commit offset, which stands in for segment boundaries that differ between
replicas. A read from below where the serving leader can serve, the floor or
a base past it, gets `CursorTooOld` with the tag of the trim that set the
floor; readers skip trim records. The serving leader answers reads, and so
does a follower for a read that could start below a floor (a resume from an
offset or the earliest record, or a history page): it first takes a read
index from a leader that a majority confirms, and serves once its own commit
offset reaches it. Two lease holders write and trim, the
second taking over from a first that is not told, and the second makes a
fenced write before it trims. A holder learns the tail by reading from its
own cursor and stops on a newer epoch, in a write or in the refusal's tag. A
trim at or below the floor is a no-op that checks the tail and answers with
it. A deposed leader keeps taking writes and trims until a newer generation
reaches it, and a commit and its answer are separate steps. The passing
run is split in four, since together they do not finish in an hour (the
first, `FelixHeadTrim.cfg`, runs by dispatch only):
`FelixHeadTrim.cfg` has three trims or no-ops and one promotion,
`FelixHeadTrimCrash.cfg` adds a broker crash that reads its commit offset
back behind, `FelixHeadTrimTwoPromotions.cfg` has a second promotion, and
`FelixHeadTrimCrashTwoPromotions.cfg` has both with one write and one trim.

A crash keeps the broker's log. A record it had not flushed was counted by
no quorum, as replicas acknowledge and the leader counts itself only after a
flush, so losing it leaves the same state as never having received it, which
the model reaches without the crash. The head entries are derived from the
records, so they go with them.

`NoReadBelowAckedTrim` says the serving leader serves nothing below an
acknowledged trim's floor, and a follower serves nothing below the floor of
a trim acknowledged before its read began, `NothingLostAboveFloor` that it holds every
acknowledged write at or above it, `FloorRecordKept` that its floor is the
one its trim records set, deleted ones included, so deletion never removes
the record a scan needs, `NeverMoreThanAsked` that no broker's
floor is above what acknowledged trims asked for, and `StaleTrimRefused`
that no committed write or trim from one holder follows a committed write
from a newer one.

Each twin drops one rule and TLC finds the trace it prevents. Kept as the
leader's own state, the floor is lost at the first promotion. Taken from
where segments start, it lags the floor asked for. Applied when stored, it
lets a leader delete acknowledged writes below a trim that a failover then
cuts. Deletion that follows stored trims removes acknowledged writes for a
trim nobody acknowledged. A trim that ignores the tail lands after the new
holder's write. A no-op answered without the tail check hands the stale
holder a tail past the new holder's write. Retention that deletes past the
floor can delete the new holder's fenced write with no trim at all, which is
why felixd's streams run with retention off. A follower that serves from its
own state without the read index serves below a trim the leader committed
with the other follower and acknowledged.

`FelixHeadTrimHiddenTrims.cfg` is a finding. The design first had readers
skip trim records with nothing in `CursorTooOld` but where the log starts.
TLC found a holder that took the lease and lost it before writing: the new
holder made its fenced write and trimmed past it, and the old one, refused
as too old, resumed at the floor, saw no newer epoch, wrote at the tail and
trimmed after it. The design now returns the floor-setting trim's headers,
where the holder's epoch is, in `CursorTooOld`, and the model passes.

### One engine: Raft on the segment log

`FelixRaft.tla` is the first part of the model for the 0.8 engine: one Raft
group whose log is Felix's segment log, as
[The replication engine interface](../replication-engine.md) decides it. The
`raft_log` adapter that puts openraft's log on `DiskLog` is in
`crates/server/felix-storage/src/raft_log.rs` (#2217, #2222; purge and the
snapshot file are #2255). The configurations' evidence lines do not cite its
tests yet (#2297 tracks that). The model states what the adapter has to
guarantee, and reviews of the adapter are checked against it.

Three brokers run elections and replicate a log of three kinds of entry: a
leader's blank entry, a membership entry and a client record. In the
configurations below the offset is the Raft index, as the code has it today,
and the record's generation is its term. "Batch entries" below has the
configurations where the two numbers come apart. Votes are openraft's
with one leader per term (`leader_id_std`): a term, a broker and a committed
flag, where a committed vote is above every
uncommitted vote of its term. A restarted broker is a follower even when its
stored vote says it led.

Storage is modelled at the level of the adapter's contract. `append` returns
with the entries readable and not yet on disk, and a flush later moves the
durable mark and fires the callback. A crash keeps the log up to some point at or
past the durable mark, and a record cut short there is dropped at the open.
`truncate_after`, the vote file and the snapshot file each take effect in one
step: the model treats each as on disk when the call returns, and the files
are replaced by rename. A purge is one step too. The model does not ask
whether it survives a crash, since a purge that is lost only leaves more log.
The state machine is rebuilt at a restart from the snapshot and the log up to
the committed index read back.

A follower takes a leader's snapshot the way openraft does, as three writes:
it cuts its log back to the commit index if the log holds another entry at
the snapshot's index, replaces the snapshot and the state machine, and purges
the log up to the snapshot's id. A crash can fall between any two. After the
second write the log is still the old one: it ends below what the broker
applied and can hold entries the snapshot replaced. The open
restarts the log at the snapshot, which is the purge past the log's end that
openraft issues at startup.

One subscriber reads from brokers that believe they lead, up to the commit
index. Each delivered record reports the blank and membership entries
directly below it, and the serving broker counts them from its own log. It
does not know what an earlier leader delivered.

Each check has a configuration that drops one rule and must violate it, and
the model has witnesses that the behaviour the checks are about is reached.

| Check | What it says | Dropped rule that breaks it |
| --- | --- | --- |
| `OneLeaderPerTerm` | No term elects two brokers. | `VoteNotDurable`: `save_vote` returns before the vote is on disk. |
| `LogMatching` | Two logs that agree on an entry's term agree on everything up to it. | `LeaderResumes`: a restarted leader leads again in its stored term. `TornTailKept`: recovery reads a torn record as an entry. |
| `TermsMonotone` | Terms never go down along a log. The open-time scan refuses a log that breaks this. | None. It holds whenever the others do. |
| `LeaderCompleteness` | A leader holds every entry committed in an earlier term. | `CommitPriorTerm`: a leader commits an earlier term's entry by counting copies. |
| `StateMachineSafety`, `AppliedAgree` | Every broker applies the one committed sequence, so no two differ on an applied entry. | `SnapshotTwoRenames`: the snapshot's data and id are replaced separately. `TruncateNotDurable`: `truncate_after` returns before the cut is on disk. |
| `AppliedInLog` | No cut reaches below what a broker applied, and the log holds everything applied except between a snapshot's install and its purge. `DiskLog`'s own commit offset is not modelled; kept at or below the applied index, its `BelowCommit` refusal never meets a correct cut. | None. It holds whenever the others do. |
| `AckedSurvive` | An acknowledged record is on the disks of a majority. | `AckBeforeFlush`: the callback fires before the fsync. `RecoveredTailUnsynced`: entries found at the open are reported flushed without an fsync. `PurgeBeforeSnapshot`: purge runs before the snapshot covering it is stored. |
| `PurgedCoveredBySnapshot` | No log is purged past its stored snapshot. | None of its own. `PurgeBeforeSnapshot` and `SaveCommittedUnflushed` break it first, and their configurations are held to the harm that follows. |
| `OffsetsDense` | Delivered offsets, less the skipped ones each serving broker reports from its own log, have no gap. | `SkipsNotCounted`: a batch does not report them. `DeliverUncommitted`: a subscriber is given entries above the commit index. |
| `OffsetNeverReused`, `DeliveredInOrder` | A delivered offset holds that record in the committed sequence, and the k-th delivery is the k-th committed record. | `DeliverUncommitted`: a subscriber is given entries above the commit index. |
| `VoteNeverLowers` | The stored vote only rises. | None. |
| `AckedDelivered` | When nothing more can happen under a leader no broker has outvoted, the subscriber holds every acknowledged record. Checked where there is a subscriber and no snapshot (`FelixRaft.cfg`, `FelixRaftOffsets.cfg`, `FelixRaftOffsetsFailover.cfg`). | `SaveCommittedUnflushed`: the committed or applied index read back is past the recovered log. |
| `QuiescentServed` | When nothing more can happen and a leader no broker has outvoted stands, it has committed its whole log, acknowledged every record in it, brought every broker level and fed the subscriber. | None. This is the liveness check. |

`OffsetsDense` is the client's own drop check. The subscriber resumes after
the last offset it received, and whichever broker serves it next counts the
entries directly below the next record that hold no event, from its own log.
The check holds because that broker's committed log is the one the earlier
deliveries came from, also across a change of leader
(`FelixRaftOffsetsFailover.cfg`). Without `skipped_before` it fires at every
blank or membership entry. `DeliveredInOrder` is the stronger statement.
Numbering only the records gives a count with no gaps, and the subscriber
receives exactly that sequence.

Three dropped rules are held to the harm they cause, not to the check that
restates them. `TruncateNotDurable` lets a follower learn the commit of the
entry that replaced a cut tail before the cut is on disk. A crash brings the
old tail back under the stored commit index and the restart applies an entry
that was never committed. `SaveCommittedUnflushed` leaves a broker whose log
starts past entries it lost. The model marks them lost in its state machine,
so `StateMachineSafety` would fail by construction and is not the check used.
The harm shown is that the broker is elected and a subscriber resuming below
the start of its log is never given an acknowledged record
(`AckedDelivered`). `PurgeBeforeSnapshot` leaves an acknowledged record on
one disk.

The passing run is split by what it varies, each with three brokers:

- `FelixRaft.cfg`: two terms, one write, one crash and the subscriber.
- `FelixRaftCrashes.cfg`: two crashes.
- `FelixRaftTerms.cfg`: three terms, no write and no crash.
- `FelixRaftFourTerms.cfg`: four terms, no write and no crash. Three terms
  pass with or without the rule against committing an earlier term's entry by
  counting copies. Four are the fewest where the rule matters:
  `FelixRaftCommitPriorTerm.cfg` has the same bounds without it and fails.
- `FelixRaftSnapshot.cfg`: a snapshot, a purge and a follower brought up by
  snapshot in three writes, with one crash.
- `FelixRaftSnapshotReplace.cfg`: two snapshots and no crash, so a broker
  replaces a snapshot it already stored.
- `FelixRaftOffsets.cfg`: two writes and a membership entry under one leader,
  with the subscriber.
- `FelixRaftOffsetsFailover.cfg`: two writes over two terms with the
  subscriber, so two deliveries can come from different leaders.

Five take more than ten minutes on a CI runner, so a pull request checks them
only when it changes `FelixRaft.tla` or the configuration, and main checks
them on every spec change: `FelixRaftFourTerms.cfg`, `FelixRaftTermsFull.cfg`
(three terms with a write), `FelixRaftOffsetsFull.cfg` (one write and a
membership entry across a change of leader),
`FelixRaftOffsetsFailoverCrash.cfg` (`FelixRaftOffsetsFailover.cfg` with one
crash) and `FelixRaftSnapshotCrashes.cfg` (`FelixRaftSnapshot.cfg` with two
crashes).

The eight `FelixRaftReach*.cfg` witnesses each claim something never happens
and must be violated: a record acknowledged under one leader held by a later
one after a crash, a follower cutting off a conflicting tail, a crash losing
an unflushed tail, a blank entry between two delivered records, two
deliveries in a row from leaders of different terms, a follower brought up by
snapshot, a crash between an install's second and third write, and a broker
replacing a snapshot it stored.

#### What the adapter must guarantee

The model passes only with these rules, and each maps to a call the adapter
implements.

| Model step | openraft call | Rule |
| --- | --- | --- |
| `LeaderAppend`, `Replicate`, `Flush` | `append` and its `IOFlushed` callback | Entries are readable when `append` returns. The callback fires only after the fsync that covers them. |
| `Replicate` with a cut, `InstallCut` | `truncate_after` | The cut is on disk before the call returns. Durable by the next flush is not enough: a follower applies and saves a commit index past the cut before it flushes, and a crash then brings the old tail back under that index. |
| `Restart` | the open, then `get_log_state` | A torn record is cut off, never read as an entry. Everything reported at the open is on disk, because openraft takes it as flushed. `DiskLog`'s open already syncs the active segment before it returns. |
| `Restart` | `read_committed`, `applied_state` | Neither index read back is past the recovered log. openraft commits an entry before the local copy is flushed, so the stored index has to be held back or clamped at the open. With `read_committed` past the log, openraft fails to re-apply and the broker does not start. With `applied_state` past it, openraft restarts the log at that index and trusts the state machine to hold what is missing; a shard's state machine is the log, so those records are gone from the replica. That second case is the one the model's knob takes. `DiskLog` loads its stored commit offset as it is, so the adapter has to clamp, and has to lower `DiskLog`'s own offset with it or a later correct cut is refused with `BelowCommit`. |
| `SaveVote` | `save_vote`, `read_vote` | The vote, with its committed flag, is on disk before the call returns, and the stored vote never goes down. |
| `BuildSnapshot`, `InstallState` | `build_snapshot`, `install_snapshot` | The snapshot's data and id change together. A crash leaves the old pair or the new pair. |
| `InstallCut`, `InstallState`, `InstallPurge`, `Restart` | `truncate_after`, `install_snapshot`, `purge`, then the open | A snapshot install is three writes, and the broker opens after a crash between any two. After the second, the log ends below the snapshot, and openraft purges up to the applied index at startup. |
| `Purge`, `InstallPurge`, `Restart` | `purge` | Only up to the stored snapshot. A purge to an id past the log's end works: it leaves an empty log that starts at that id. |
| `Deliver` | the broker's read bound | Subscribers read up to the commit index. A batch reports the offsets directly below its first record that hold no event, counted from the serving broker's log. |

A restarted leader must not lead again in its stored term. openraft 0.10
handles that itself: it lowers the committed flag in memory at startup. It
then campaigns for a new term when `enable_leader_restore` is on (the
default) and the broker is a voter, and stays a follower otherwise.

#### What it does not cover yet

Issue #2198 lists the rest, and none of it is in this module (a membership
entry here only holds an index). Membership changes, copy identity,
re-forming a group, the switch from the hybrid protocol, the leader lease and
sleep each have a module of their own, in the sections below. They leave storage abstract, because
this module covers the adapter's crash rules. A message is one step that reads
both brokers, so the model has no lost, repeated or reordered messages beyond
a leader acting on an old answer. A broker in the middle of a snapshot
install takes no other step until the three writes land or it crashes. The
`SnapshotTwoRenames` rule is dropped for a snapshot the broker builds, not
for one it installs. The order of writes inside one adapter call is left to
the simulator's power-loss crash points.

### Batch entries: an offset apart from its index

[Raft entries as record batches](../raft-batch-entries-design.md) makes a Raft
entry one record batch and separates a record's offset from its entry's index.
Step 1 of its pull request sequence is this model, in three modules. The
batch rules are set by override in a cfg, so the configurations above keep
their state spaces.

What the extended model checks:

- **No offset reuse.** No offset is given out with two records, inside one
  group (`FelixRaft`, `OffsetNeverReused` restated over offset ranges),
  across a re-form (`FelixRaftReform`) and across repeated restores
  (`FelixRaftRestoreRepeated`).
- **No acknowledged record lost** under `Quorum` acks with fsync on commit
  (`FelixRaft`, `AckedSurvive`), and with relaxed fsync, where a power cut
  takes an entry a copy counted before its fsync (`FelixRaftReform` with
  `Kept`, and `FelixRaftRestoreRepeated`). There a record is lost only as a
  documented re-form loss, and its offsets are never given out again
  (`ReservedCovers`) and are reported to readers (`LossReported`).
- **A batch commits or is cut whole** (`BatchWhole`).

What it does not check: `Leader`-level acknowledgements, a group shared by
several streams, cache versions, the wire encoding of the skip reason, and
the bucket's clock: a tick is true time, and only the restore planner's clock
is skewed.

In `FelixRaft.tla` an entry holds `n` records (blank and membership entries
hold none) and carries the base offset its leader stamped. Every member
derives it: entry `i` starts where entry `i - 1` ends. A follower refuses an
append whose stamp differs from what it derives. A purge keeps the next offset
after the purged entry and a snapshot carries the next offset after its last
entry, so a log that starts at either derives from there. A subscriber is
given one committed batch at a time, from its next offset to the batch's end.
`ZeroTakesOffset` (on by default) gives an entry with no record one offset,
which is the code today; `ZeroTakesOffsetOff` is the design.

In `FelixRaftReform.tla`, `Batch` adds the new leader's blank entry, makes
blank, membership and gap entries take no offset, and lets a write hold up to
`MaxBatch` records. The floor and every reservation carry an offset beside the
index, and an epoch starts at a first index and a first offset, each the
highest of its own bounds: the base, the floor, every reservation read,
every earlier epoch's first index and first offset and, for an abandon, the
time line. Without `Batch` the model leaves the earlier epochs out of a
plain or kept re-form; `FelixRaftReformBatchAbandon.cfg` found the reuse
that omission allows once a blank entry takes no offset
(`...AbandonNoEarlier.cfg`). A jump in offsets the
index padding does not carry is one more gap entry; in the frame it is the
epoch's first entry starting past the previous end. Each epoch record keeps
the end of its lost range, and `LossReported` holds it to the floor.

In `FelixRaftRestoreRepeated.tla`, `Batch` replaces the assumed rate with the
propose-time token bucket: it fills at `Rate` per tick up to `Capacity`, a
publish takes its count when the bucket is positive and holds all of it past
`Debt`, so it leaves the bucket at most `Debt` short, and a new leader's
bucket starts `Debt` in debt. With `Debt = MaxBatch` a positive bucket is
enough, as the design first stated the rule; the code's allowance is
smaller than its largest entry. The spec assumes `MaxBatch - Debt <=
Capacity`; the code holds it by refusing a batch of more records than the
bucket's capacity before it is queued (`within_records` in
`raft/propose.rs`). An entry is counted before it is synced, so an entry past
the reservation waits for a raise that is synced first (`Raise`); the raise
covers the entry and `Step` offsets past it, and a power cut re-forms the
shard at the higher of its synced end and its reservation. `ReservedCovers`
is not true by construction: the count never raises the reservation itself,
and `...IssueBeforeRaise.cfg`, which counts first, breaks it. With `Apart`
set, a restore is refused unless it starts that far above every earlier
epoch's first index, the per-restore check of the time line.

The two places that set a start, snapshot install and epoch start, are where
the design says a bug would hide:

- **Snapshot install.** `FelixRaftEntriesSnapNextIsLast.cfg` has the snapshot
  carry its last record's offset instead of the one after it, with followers
  that take the leader's stamp: a broker that installed it is elected and
  stamps a record at an offset a committed one holds. With the follower's
  check on (`...Checked.cfg`) a follower refuses that leader's append, and
  TLC finds a state where nothing more can happen in the bounds and the
  leader has not committed its record (`QuiescentServed`). That shows the
  check turns the reuse into a stall in that trace; with the terms used up,
  the model does not say whether a later election would recover.
- **Epoch start.** `FelixRaftReformBatchAloneBase.cfg` is step 4's
  relaxed-crash example, small: the base ends at index 1 (a blank) with next
  offset 1, a record at offset 1 is acknowledged and then cut by a power cut,
  `raft-reserved` pads the index to 3, and an epoch whose offsets start at the
  base's next offset gives out offset 1 again. Starting them at the first
  index (`OffsetBounds = "index"`, step 4's rule) passes with one record per
  entry (`...IndexOne.cfg`) and fails with two (`...Index.cfg`,
  `...IndexReuse.cfg`): two batches of two end at index 3 and offset 5.

#### What it does not cover yet

`FelixRaftIdempotent`, `FelixRaftCache` and the read, trim and group models
still have the offset equal to the index; the design's table says which code
step changes each. `FelixRaftIdempotent` dedupes batch entries but counts
positions, not offsets. `FelixRaftReform` with
`Batch` is checked for a group of one with up to two power cuts and two
re-forms, for three brokers with one term, one write, one late append, one
power cut and one re-form (`FelixRaftReformBatchKept.cfg`), and for an
abandon with no kept copies. Three brokers with two re-forms and kept copies
ran past 140M distinct states in 150 minutes and is not checked. The other
re-form configurations run with the offset as the index.
`FelixRaftEntriesSnapshotCrash.cfg` restarts a broker from its snapshot's
next offset, but with one write: a record stamped after that restart is not
checked.

What the model shows about the restore time line:

- **A new leader's bucket starts in debt.** A publish may leave the bucket
  `Debt` short. An empty bucket at every leader change forgives that debt,
  so each leader change adds it to the burst: `...BatchStartsEmpty.cfg`
  reuses an offset at a spacing that passes with no leader change. Starting
  at minus `Debt`, the leader changes in `...Batch.cfg` add nothing. With
  entries of three and `Debt = 1`, an entry waits until the bucket covers
  all of it past one (`...BatchSkewBucketDebt.cfg`); letting it go on any
  positive bucket leaves more debt than a new leader pays back
  (`...BatchSkewBucketDebtUnchecked.cfg` violates `BucketFloor`).
- **The gap cancels between two epochs on the line.** Each restored epoch
  starts at the line plus the gap, so what covers the burst between two
  restores is their spacing. With the debt rule, batches need the same five
  ticks as one offset per entry (`...Batch.cfg`) and fail at four
  (`...BatchMinApart.cfg`). With the design's check on first indexes
  (`Apart`) in place of a spacing in true time, `...BatchSkew.cfg` passes
  with the planning clocks up to two ticks apart; `...SkewShort.cfg` lowers
  `Apart` below what that skew needs and `...SkewStep.cfg` raises `Step`, the
  offsets a relaxed re-form skips, and both reuse an offset. That is the
  bound `E > 2D + 2B/R` in the design.

### The log-anchored offset switch

Blank, membership and trim entries take one offset today. The switch to
taking none (#3359) is anchored in the log: once the fleet gate is
finalized a leader proposes a marker entry, and every entry above a marker
that holds no record takes no offset. The gate decides only whether a
leader proposes. Whether an entry is switched is read from the log below it
(a frame bit storage derives from the last frame), so a cut that drops an
uncommitted marker drops the rule with it, and a second marker changes
nothing. A purged id and a stream snapshot carry the rule beside the next
offset.

The checks, each trivially true without the switch:

- `RuleIsPrefixFunction`: an entry's rule is a function of the log below
  it, on every member, in every purged id, snapshot and epoch base.
- `MembersAgree`: a committed index has one base offset on every member
  that holds or applied it, and a purged id or snapshot at it names the
  offset after it, installs included.
- `Monotone`: offsets never go down along a log, and a record's are below
  every later entry's.
- `NoOffsetReuse`: two different acknowledged records never share an
  offset, across members and epochs.

A re-form's gap keeps one offset per index it pads, the code's
`+ (first - after.index)`. A lost tail took at most one offset per index on
either side of the marker, so that bound covers it. A gap that follows the
rule (`+0` above a marker) gives a lost record's offset out again:
`FelixRaftReformMarkerAloneGapZero.cfg` shows it. Batch entries of more than
one record need an explicit reservation before they can use this bound.

Once the fleet finalizes `raft_reform_offsets`, a re-form of more than one
broker records its first offset instead (`OffsetsGate`): the highest of the
floor's next offset, every reservation's, every earlier first offset and
every copy's next offset as its survey reports it, as `raft_copy/vouch.rs`
`first_offset` takes them. The gap then takes no offset, so the epoch can
start below the padded offset. A group of one keeps the padding. The carried
trim floor and the restore line are not modelled here.

In `FelixRaft` a mixed-up rule cannot reuse a record's offset: offsets are
stamped by the leader, and a record always takes its count. What can is a
carried next offset below a record's end, and the switch makes it worse,
because the next leader's blank no longer covers the gap
(`FelixRaftMarkerSnapNextIsLast.cfg`). `FelixRaftMarkerTwoWrites.cfg` gives
`NoOffsetReuse` two acknowledged records to compare, and
`FelixRaftMarkerReachMemberTwoAcked.cfg` shows it gets them.

Trims past the marker take no offset, and a trim's floor is an offset. In
`FelixRaftStreamPurge` with the switch the floor, the reads it hides and
the purge it allows are all in offsets: a member purges up to the last
entry of its own log wholly below its floor, as `below_floor` finds it
through `index_at_offset`. No entry takes more than one offset, so an
offset is never above its index: reading the floor as an index would be
safe but would keep entries the offset reading frees, and `NoAckedLoss`
checks the offset reading frees no record at or above the floor.
`FelixRaftStreamPurgeMarkerReachTrim.cfg` shows a purge where the two
differ, and `FelixRaftStreamPurgeMarkerFloorEntry.cfg` shows that taking
the entry the floor starts at loses a record.

| Configuration | What it models | Must |
|---|---|---|
| `FelixRaftMarker.cfg` | `FelixRaft` with `OffsetSwitch`: two terms, one write, the subscriber reading; a marker can be cut off uncommitted or proposed again | pass every invariant and the four above |
| `FelixRaftMarkerSnapshot.cfg` | one term and a snapshot: a lagging follower installs one taken above the marker | pass the same |
| `FelixRaftMarkerSnapDropsRule.cfg` | the snapshot does not carry the rule | violate `RuleIsPrefixFunction` |
| `FelixRaftMarkerReachRevert.cfg` | witness: a follower cuts off an uncommitted marker and goes back to the old rule | violate `NeverRevertsRule` |
| `FelixRaftMarkerReachTwo.cfg` | witness: two markers commit | violate `NeverTwoMarkers` |
| `FelixRaftMarkerReachZeroBlank.cfg` | witness: a blank above a committed marker takes no offset | violate `NeverZeroBlank` |
| `FelixRaftMarkerCrash.cfg` | two terms, a crash and a snapshot | no violation, not finished. A known limit in 0.8 (see [Known limits in 0.8](#known-limits-in-08)). Not registered: 188,311,428 distinct states at depth 35 with 48,464,565 still queued after the 3 h budget on 16 cores (c2d-highmem-16, 2026-12-12, #3697); the queue was still growing |
| `FelixRaftMarkerCrashSnapDropsRule.cfg` | the twin of `MarkerCrash`: one term, a crash allowed, and a snapshot that does not carry the rule. It plants the snapshot bug, which `MarkerSnapDropsRule` already catches with no crash, so it keeps the rule's check in CI but does not exercise the restart path that makes `MarkerCrash` long | violate `RuleIsPrefixFunction` (registered) |
| `FelixRaftMarkerTwoWrites.cfg` | two brokers, two terms, two writes and a membership entry, the subscriber reading: two acknowledged records for `NoOffsetReuse` to compare, and a membership entry above a committed marker | pass every invariant and the four above |
| `FelixRaftMarkerReachMemberTwoAcked.cfg` | witness: a membership entry above the marker commits and two records are acknowledged | violate `NeverSwitchedMemberTwoAcked` |
| `FelixRaftMarkerSnapNextIsLast.cfg` | `FelixRaftEntriesSnapNextIsLast.cfg` with the switch: a snapshot above the marker carries its last record's offset as the next one, and the broker that installed it leads | violate `NoOffsetReuse`: its blank takes no offset, so its record lands on an acknowledged record's offset |
| `FelixRaftReformMarkerAlone.cfg` | `FelixRaftReformBatchAloneIndexOne.cfg` with the switch: a power cut can take a tail holding the marker, or keep it and lose records above it | pass, with `RuleIsPrefixFunction` |
| `FelixRaftReformMarkerAloneGapZero.cfg` | the gap takes no offset above the marker | violate `NoOffsetReuse` |
| `FelixRaftReformMarkerAloneReachLost.cfg` | witness: a re-form whose base lost an acknowledged marker | violate `NeverLosesMarker` |
| `FelixRaftReformMarkerAloneBatch.cfg` | `FelixRaftReformMarkerAlone.cfg` with two records per entry, under the gate, with the group of one planning in offsets (`AloneOffsets`); two writes | pass, with `RuleIsPrefixFunction` and `StartAboveEarlier` |
| `FelixRaftReformMarkerAloneBatchPads.cfg` | the same with the group of one padding one offset per gap index, as `alone_cluster.rs` plans it (`offsets = false`) | violate `NoOffsetReuse`: a counted batch of two held two offsets where the padding adds one |
| `FelixRaftReformMarkerKept.cfg` | the switch in a group of two with kept copies, under the gate: one term per epoch, one write and two power cuts, then a re-form | pass, with `RuleIsPrefixFunction` and `StartAboveEarlier` (12,775,265 distinct states, 10 minutes on a CI runner) |
| `FelixRaftReformMarkerKeptTwoTerms.cfg` | the same with two terms per epoch, so a blank above the marker takes no offset | pass the same. Not registered: no violation at 132M distinct states after two hours on a CI runner |
| `FelixRaftReformMarkerKeptFull.cfg` | two terms, two writes, a late append and two power cuts | pass the same. Not registered: no violation at 385M distinct states after six hours on a CI runner |
| `FelixRaftReformMarkerKeptThree.cfg` | a group of three at `FelixRaftReformBatchKept.cfg`'s scope | pass the same. Not registered: no violation at 283M distinct states after six hours on a CI runner |
| `FelixRaftReformMarkerKeptReachUnpadded.cfg` | witness: both copies lose a tail above the marker, and the reservations start the epoch below the padded offset | violate `NeverStartsBelowPad` |
| `FelixRaftReformMarkerKeptNoReserve.cfg` | the reservations are not among the bounds | violate `NoOffsetReuse` |
| `FelixRaftStreamPurgeMarkerSmall.cfg` | `FelixRaftStreamPurgeSmall.cfg` with the switch and no re-form: a new leader's blank, two markers, a purge, an install and a restart across the marker | pass every invariant and the four above (39,188,297 distinct states, depth 43, 36 minutes with 4 workers) |
| `FelixRaftStreamPurgeMarkerSnapDropsRule.cfg` | the stream snapshot does not carry the rule | violate `RuleIsPrefixFunction` |
| `FelixRaftStreamPurgeMarkerReachInstall.cfg` | witness: a member installs a snapshot taken above the marker | violate `NeverInstallsSwitched` |
| `FelixRaftStreamPurgeMarkerReform.cfg` | the same with one re-form and no restart: the re-form keeps the leader's log and pads to the base with gap entries; logs of three entries, since four ran past a CI runner's six hours | pass, with `FreshAboveCommitted`: a record written later is above every committed one (19,706,749 distinct states, depth 36, 13 minutes with 4 workers) |
| `FelixRaftStreamPurgeMarkerReachReform.cfg` | witness: a record written above the marker after a re-form | violate `NeverWritesSwitchedAfterReform` |
| `FelixRaftStreamPurgeMarkerReachTrim.cfg` | witness: a member purges by the floor of a committed trim above the marker, where the floor offset is below the index the purge reaches | violate `NeverPurgesBySwitchedTrim` |
| `FelixRaftStreamPurgeMarkerFloorEntry.cfg` | the purge also takes the entry its floor offset starts at | violate `NoAckedLoss` |
| `FelixRaftRestoreMarker.cfg` | `FelixRaftRestoreGap.cfg` with blank entries that take no offset and a snapshot in the copy: the point is an offset, and the cut turns it into an index | pass, with `CutEndsAtPoint` |
| `FelixRaftRestoreMarkerCutFirst.cfg` | `index_at_point` picks the first entry at the point, cutting the blanks after it | violate `RestoresAtPoint`: a copy whose snapshot covers such a blank is refused |
| `FelixRaftCondMarkerPreconditionRetry.cfg` | the precondition past the marker as the code checks it (`RetryRefusal`): a batch whose log ends right before its offset may still be refused, when `ProposeLog::caught_up` gives up and the per-entry guess is wrong, or when a membership entry lands between the read and openraft's check; two terms, one membership entry, two records naming offset 1, backstop off | pass, with `RefusedOnlyOnMismatch` holding for mismatch refusals only and `RetryableAtExpected` for the rest: such a refusal appends nothing and reports the batch's own offset as the tail |
| `FelixRaftCondMarkerReachRetry.cfg` | witness, one term: such a refusal at the right offset is answered | violate `NeverRetryableRefusalAnswered` |
| `FelixRaftCondWholeBatch.cfg` | the switch (the leader's blank and a membership entry take no offset), two terms, one membership entry, a batch of three naming offsets 1..3, one record naming 1 and a batch of two naming 2..3, as batch entries (`CondWhole`): a conditional batch is one entry, and every member decides it once, when it stores it, at the offset the entry starts at in its own log. A kept batch takes one offset per record, a blanked one none, and a change of leader keeps the entry whole or drops it | pass expected. No result in three hours on a CI runner: 2,036,550 distinct states, 737,809 left on the queue, no violation (run 49156029661). Not registered |
| `FelixRaftCondWholeBatchOnePerEntry.cfg` | a member counts one offset per kept entry when it derives where an entry starts | violate `CondKeptAtExpected`: after the batch of three at offset 1, the batch naming offset 2 is kept at offset 4 |
| `FelixRaftCondWholeBatchReachRead.cfg` | witness: a reader sees a record of a conditional batch entry of more than one record | violate `NeverReadsBatch` |
| `FelixRaftCondWholeBatchPrecondition.cfg` | `FelixRaftCondWholeBatch.cfg` under the precondition with the backstop off: a batch entry is appended where the leader's log ends at the batch's expected offset, or refused with nothing appended | pass the same and `RefusedNeverAppended`, `RefusedOnlyOnMismatch`, `MismatchCommitted` expected. No result in three hours on a CI runner: 3,434,491 distinct states, 919,698 left on the queue, no violation (run 49156029661). Not registered |
| `FelixRaftCondWholeBatchPreconditionThreeTerms.cfg` | the same with three terms, no membership entry and logs up to four entries, so a write admitted in term 1 can reach RaftCore after its member wins term 3 | pass the same expected. No result in three hours on a CI runner: 4,561,468 distinct states, 1,178,483 left on the queue, no violation (run 49156029661). Not registered |
| `FelixRaftCondWholeBatchPreconditionThreeTermsStale.cfg` | the same size with `Pre = "stale"` | violate `RefusedOnlyOnMismatch` (17,625 distinct states, depth 12, 2 s, run 49156029661) |

`index_at_point` takes the last entry that ends at or below the point, so a
cut keeps the blanks after the last record. Taking the first would refuse a
copy whose snapshot ends on one of those blanks, though it holds every
record up to the point.

No configuration models pieces any more. Builds since #3359 step 8 write a
multi-record publish as one Raft entry and refuse to open a log or snapshot
that holds a piece, so each of `FelixRaftCond`, `FelixRaftBatch` and
`FelixRaftIdempotent` has an ASSUME that rules pieces out. Conditionals of
one record are `FelixRaftCondTwoTerms.cfg` and the `FelixRaftCondPrecondition`
configurations; a conditional batch is the `FelixRaftCondWholeBatch`
configurations; idempotent batches are the `FelixRaftBatchWhole` and
`FelixRaftIdempotentWhole` configurations. `FelixRaftCond` stays because
`FelixRaft.tla` does not model conditionals: its precondition checks
(`RefusedNeverAppended`, `RefusedOnlyOnMismatch`, `RetryableAtExpected`,
`MismatchCommitted`) back the code that refuses a conditional publish before
it is appended.

`FelixRaftSwitch` needs no change: its Raft entries all take one offset,
and the marker is a Raft entry, so it can only come after the base. Its
offset-equals-index reading holds up to the marker, and `FelixRaft` checks
the numbering after it.

#### What it does not cover yet

`FelixRaftCond` with the switch starts switched (no marker in the log) and
checks `Hide = "whole"` only. `FelixRaftRestore` has no other
leader's entries in the copy, as before.

Two acknowledged records on three brokers across two terms, where a marker
can also be cut off, are not checked: `FelixRaftMarker.cfg` with one write
already needs a job of its own. `FelixRaftMarkerTwoWrites.cfg` has two
brokers, which cannot cut off an uncommitted marker, and a membership entry
above a marker is checked only there and in `FelixRaftCond`, which starts
switched. `FelixRaftStreamPurge` reads a re-form's base and its history of
given offsets as indexes; a floor carried into them is an offset, which is
at or below its trim's index, so the reading is conservative but not exact.

### Appends in flight to a follower

`FelixRaftPipeline.tla` models the client of `raft/network/client.rs`: up to
`Window` appends in flight to each follower, answered to openraft in the order
they went out, over a network that loses, duplicates and reorders every
message. The follower is openraft's: it takes an append only when it holds the
entry before it, and cuts its log only where an entry's term differs. The
first answer of a session reaches openraft whatever it is; a refusal behind an
acknowledgement ends the session without reaching it, and openraft resends
from what was acknowledged. Elections are one step. A follower answers an
append once its entries are synced, and a crash keeps only the synced prefix
and the term, so a window's later appends can reach a follower that has lost
the earlier ones (`FelixRaftPipelineCrash.cfg`). A follower that answers
before its sync loses an acknowledged entry
(`FelixRaftPipelineCrashAckUnsynced.cfg`). Both checked crash configurations
reach the case the window adds: a follower crashes with two appends in
flight to it, and the leader then resends an entry the crash dropped. A
temporary invariant saying this never happens failed at three sends and held
over the whole state space at two (run 47072518129), so both use three.
The model's follower may take an
append while earlier answers wait on a sync, in any delivery order. Felix's
follower takes a leader's next append only after openraft has answered the
one before, which is one of the behaviours the model checks.
`docs/per-shard-raft.md`, "Appends in flight to a follower", has the design.

`MatchTrue` says a leader never counts a follower of its term as holding more
than it does, which is what keeps a reordered append from forming a false
majority. `ConflictAboveMatch` is openraft's own assertion: it never hears of a
refusal at an entry it already counts as held.

Not modelled: a follower here answers only after its fsync, so the early
acknowledgement of a `Quorum` write on a written majority (`FelixRaftWritten.tla`)
is not checked with appends in flight (#3566).

### Raft election liveness

`FelixRaft.tla` checks liveness only on states where nothing more can happen
(`QuiescentServed`), and only for a leader that stands there: a state with no
leader passes it, so it never asks whether one is elected.
`FelixRaftSleep.tla`'s `QuiescentLed` does ask, on the same kind of state, but
that model is deferred with sleep. `FelixRaftElect.tla` asks as temporal
properties under weak fairness, for elections as openraft 0.10 runs them with
Felix's timers: pre-vote, the leader lease, a restarted leader standing again
at once (`enable_leader_restore`), and a randomised election timeout.

- `ElectionSettles`: if from some point on a majority of the voters is up and
  connected, the group ends up with a leader among them that none of them has
  outvoted, and keeps it.
- `EventuallyServes`: under the same condition that leader's blank entry is
  committed, so the term starts (`raft/lead.rs`), and every
  member of the majority follows it and holds its log.

Faults are crashes and cuts, a cut being one member that reaches no other.
There are at most `MaxFaults` of them. A crashed member may come back and a cut
may heal, but nothing makes either happen. "Stays so" is the suffix after the
last fault: who is up and connected never changes again. Weak fairness covers
the election timeout, the pre-vote, each vote answer, the step to leader, each
append and the commit of the blank entry. Each needs its member up, and each
message needs both ends up and connected, so a crashed or cut member is owed
nothing. Faults, restarts and heals are never owed.

Time is abstract. An election timeout fires only while no leader the member
would follow can reach it, since that leader's heartbeat comes first. The
randomised timeout is what keeps rounds apart, and the model cannot say how
long that takes. So with `Staggered` at most `Splits` timeouts in a behaviour
fire while another round is open (a pre-vote that passed and has not stood, or
a candidate that can still win). `FelixRaftElectLiveSplits.cfg` drops the rule:
all three members pass their pre-vote before any of them stands, they split the
term three ways, and they do it again until the terms run out. Pre-vote does
not prevent that. It only stops a member nobody would elect from raising its
term.

`Splits = 1` excludes a behaviour in which two rounds collide. openraft draws
each timeout from 1 to 2 seconds on top of a fixed per-member offset, and a
vote round takes one round trip, so a collision is rare and two in one election
are taken as none. Repeated collisions are unlikely but possible, and the model
does not show that an election ends under them.

Terms are bounded too, and a behaviour that uses them all with no leader
fails the check, so the passing configurations allow more terms than their
faults and the one split can spend. The count: one term for the first
election, one for the split, and at most three for each fault (the election it
forces, the term a crashed leader restores itself at, and one pre-vote that
passed before a new leader's heartbeat reached the member and stands anyway,
deposing that leader). One fault makes five, two make eight. Two faults and six
terms fail on exactly that stale stand.

The count is an upper bound, and it is not taken on trust.
`FelixRaftElectLiveSlack.cfg` and `FelixRaftElectLiveFaultsSlack.cfg` give one
term more (six and nine) and check `TermsLeft`, that no member ever reaches the
last term. It holds, so the bound never stops a step in those runs, and their
verdict is the verdict with terms unbounded. Each finds exactly the states of
the configuration it extends (32,616 for one fault, 587,152 for two), and
`FelixRaftElectLiveFaults.cfg` checks `TermsLeft` itself: with two faults no
member reaches the eighth term, so eight has room to spare.

What is proven, then: with three voters, at most two crashes or cuts, and at
most one colliding round, once a majority stays up and connected a leader is
elected among them, stays, opens, and is followed by all of them, for any
number of terms. What is not shown: more than two faults, more than three
voters, a partition other than one member cut off, lost or reordered messages,
membership changes, repeated colliding rounds, and the lease's own timing,
which `FelixRaftLease.tla` covers.

### Raft membership change and the fence around it

`FelixRaftMembership.tla` models one Raft group changing its voter set, as
[per-shard Raft](../per-shard-raft.md) decides it ("Membership" and "Entries
openraft writes itself"). It has four brokers: three voters and a newcomer.

What is modelled:

- Membership is carried by membership entries. A broker uses the latest one in
  its own log, committed or not. A configuration is an old set, a new set and
  learners. While old and new differ it is joint, and an election or a commit
  needs a majority of both.
- A move is three entries: the newcomer added as a learner, the joint
  configuration once the learner is level, and the entry that leaves it.
  openraft writes the last one itself when the joint entry is committed. A new
  leader that finds a joint configuration repeats the call.
- A change starts only after the previous membership entry is committed. A
  leader outside the new set steps down once that set is committed. The design
  transfers leadership first; the model has only the step-down.
- A publish claims the next offset on the leader and later hands the record to
  Raft, which gives it the next index. Before a membership call the engine
  holds the fence and waits until no claim is left. The fence reopens when
  every entry the call proposed is committed, or the call was refused before
  appending. If Raft assigns an index a claimed record is not at, the group
  stops.

What is checked: `OneLeaderPerTerm`, `LogMatching`, `LeaderCompleteness`,
`StateMachineSafety`, `AckedSurvive` and `NeverStops`. `AckedSurvive` here says
that no broker that could still win an election lacks an acknowledged record:
it is a voter of the configuration it holds, and the brokers whose logs are not
ahead of its own make a majority of each voter set. "On a majority of each
voter set" is not an invariant across a change. A record committed under the
leader's latest configuration need not be on a majority of an older one, and
the log comparison in the vote is what keeps it.

Each knob drops one rule:

- `SkipJoint`: a move swaps one voter for the learner in a single entry.
- `ChangeBeforeCommit`: a change is proposed while the previous membership
  entry is uncommitted.
- `LearnerCounts`: a learner's vote and its copy count toward a majority.
- `ClaimRacesMembership`: the membership call is made with the fence open.
- `ReopenOnReturn`: the fence reopens when the call returned or timed out,
  with an entry still queued or uncommitted.

A removed leader that never steps down has no twin. It commits with the new
set's majority and does not count itself, so it costs liveness, not safety.

Abstracted: storage (an entry in a log is durable; `FelixRaft.tla` covers the
adapter's fsync rules), crashes, snapshots, the subscriber and the lease. A
message is one atomic step between two brokers. A deposed leader's claims are
dropped, which stands for the adapter's term gate.

### Acknowledging a `Quorum` write on a written majority

`FelixRaftWritten.tla` models the early acknowledgement of a `Quorum` write on
a `Periodic` stream, as [per-shard Raft](../per-shard-raft.md) decides it
("Two signals from one append"). A follower tells the leader how far its log is
written before its fsync, and the leader acknowledges a record once a majority
of the voters has written it, or at its commit, whichever is first.

What is modelled:

- A broker's log is what it has written. `synced` is how far that is on disk.
  A process crash keeps the whole log, because the kernel has it. A power cut
  keeps a prefix no shorter than `synced`.
- A written report is the id (term and index) of an entry the sender holds:
  its last one for a strict follower, or, for a relaxed follower, whose
  answer is its report, the last one of the append it answered. The leader
  keeps the latest one from each member and can act on it after the
  member's log has changed. Nothing ties a report to the sender's vote, and
  nothing clears reports at an election: the term on the log id is the whole
  defence.
- The leader counts a member for a record of its own term when the report's
  log id carries the leader's term and is at or past the record. It counts
  itself. Only voters of the latest configuration in its log count, a majority
  of each half while it is joint, and never a learner.
- The count releases the acknowledgement and nothing else. The commit index
  counts fsynced copies, as in `FelixRaft.tla`.
- A voter compares the candidate's log with its own, unsynced entries
  included, as openraft does. Comparing fsynced positions instead would let
  a candidate without an acknowledged record win a follower that has
  written it, and cut it there, with no crash.
- One membership change: three voters and a learner, and a swap of one voter
  for the learner through a joint configuration.

What the acknowledgement promises:

- `AckedHeld`: no broker that could still win an election lacks an
  acknowledged record, unless a power cut took that record from a copy before
  its fsync and the record was never committed. "Could still win" is the same
  test as `AckedSurvive` in `FelixRaftMembership.tla`.
- `AckedNeverLost`: the same with no exception. It is checked wherever no
  broker loses power.
- `CommittedHeld`: no broker that could still win an election lacks a
  committed entry, power cuts included.

What has run to the end: one term with two writes, a process crash and a
power cut (`FelixRaftWritten.cfg`), and the same with two crashes and no power
cut, where `AckedNeverLost` passes too (`FelixRaftWrittenCrash.cfg`), a
change of leader with a power cut (`FelixRaftWrittenFailover.cfg`), and the
membership change (`FelixRaftWrittenJoint.cfg`). Two terms with two writes
(`FelixRaftWrittenTerms.cfg`) and the membership change across a change of
leader (`FelixRaftWrittenJointFailover.cfg`) found no violation but did not
finish; the table above has how far each got. Every twin below, the joint and second-term ones included, fails
within seconds.

A power cut is the one way the acknowledgement could lose a record: a copy
that held the record loses power before its fsync, and a majority then elects
without a copy that still holds it. At three voters the leader and one follower
hold the record, one of the two loses power, and it and the third voter elect
while the last copy is not heard. The copy that loses power can be the
leader's own. `FelixRaftWrittenPowerCutKeeps.cfg` pins that as an expected
violation of `AckedNeverLost`, with every rule on, one power cut, and
`CutRotates` off.

The broker closes it as the hybrid does (issue #2423). A copy syncs a marker
in its data root before it first tells a leader of an unsynced write, or
counts its own as leader. A root with the marker, or on a relaxed fsync mode,
records every run as relaxed, so after a power cut it starts under a new
storage id and each copy under a new copy id. A copy on `OnCommit` that never
vouched keeps its id: no leader counted it for a record it had not synced. So
after a site-wide power loss a cluster with every broker on `OnCommit` keeps
every voter, and a cluster that acknowledged on written reports rotates
every copy that vouched.

The model does not track which copies vouched. `CutRotates` rotates every cut
copy, which is the code's behaviour for a copy that vouched; the model's cut
only removes an unsynced tail, while the code also rotates a vouched copy
whose tail was all synced, which removes a voter and adds no behaviour. A
copy that never vouched is the `CutRotates = FALSE` cut of a copy that no
report or leader's count named, which the model does not separate from the
unsafe one. With `CutRotates` the cut broker
leaves the voter set as that identity: its log is empty, its vote cleared, and
it never votes, campaigns, answers or counts again. The leader keeps whatever
it already heard from the old copy. `FelixRaftWrittenPowerCut.cfg` is the same
model with `CutRotates` on, and passes `AckedNeverLost` with the other
invariants.

That is safety only. The model checks no liveness, and the price shows up
there: the rotated seat stays empty, because adding the new copy needs a
membership change that per-shard Raft does not make yet. A group that loses a
seat this way keeps going on the other two, and one more unreachable voter
closes the shard until the copy holding the record returns. The hybrid's
closed shard after the same crash is the same cost.

A failed flush counts as a power cut for that copy. A Raft log whose flush
failed is cut back to its last sync when it restarts, so it comes back without
the record just as if it had lost power, and the model's power cut covers it.
The code is stricter: such a copy restarts under a new copy id and does not
vote with the cut log (`docs/per-shard-raft.md`, "A poisoned log").

Each knob drops one rule, and each twin fails with no power cut at all:

- `LearnerCounts`: a learner's report counts. The leader and the learner hold
  the record, and the other two voters elect without it.
- `OtherTermCounts`: a report counts by its index, whatever term its log id
  carries. A deposed leader's unreplicated tail reaches past the new leader's
  record, the new leader counts it, and the deposed leader can be elected
  again without the record.
- `JointOneHalf`: a majority of either half of a joint configuration is
  enough. A record after an uncommitted joint entry is acknowledged on a
  majority of the new half, and the old voters, which never saw the joint
  entry, elect without it.
- `WrittenCommits`: the commit index counts written reports too. An entry
  commits on copies that are not on disk, and one power cut takes it.

`WrittenCommits` is also a proposal, written up in
[Per-shard Raft](../per-shard-raft.md) under "Proposal: commit on a written
majority on relaxed brokers" and not built: on a broker where a power cut
rotates every copy, openraft hears an append is flushed once it is written,
so the commit, apply and delivery move on a written majority. With
`CutRotates` the twin's loss goes away: the copy that lost the entry no longer
votes (`FelixRaftWrittenCommitsPowerCut.cfg` passes, and
`FelixRaftWrittenCommitsPowerCutKeeps.cfg` without the rotation does not).

Two more knobs model what the proposal needs after a power cut of a majority:

- `MaxReforms`: with 1, once no broker leads or can be elected, the operator
  re-forms the group (`Reform`). The base is the longest log any copy holds
  or a rotated copy kept, and the new epoch starts above it, padded up to the
  floor: the last commit index a leader reported to the control plane
  (`ReportFloor`). `FelixRaftReform.tla` has the command's steps and why the
  floor carries a term. Every re-form configuration here has one term, where
  every log is a prefix of the leader's and the longest is the base. With two
  terms and the commit on written copies, the longest kept log can hold an
  uncommitted entry at an offset another term committed. `Vouch` checks that
  case ([#2592](https://github.com/GetFelix/felix/issues/2592)).
- `Vouch`: the re-form rule of the design for
  [#2250](https://github.com/GetFelix/felix/issues/2250). Let T be the highest
  term of any vote the re-form read and of the floor. A rotated copy keeps the
  term it held when cut (`keptVote`) and its saved commit (`keptCommit`). A
  copy vouches for its saved commit, for the floor's entry if it holds it, and
  for its whole log only if its last entry is of term T. The base is the
  longest vouched prefix. `DeclareDead` (up to `MaxDead`) takes a broker out
  of the re-form's reads; its vote is unknown, so the group is marked and no
  copy vouches for its whole log.
- `FloorHolder`: the shortcut `Vouch` replaces. When some copy holds the
  floor's entry, the base is the copy with the highest last log id.
- `Reserve`: a copy counts or reports an entry only below an index it has
  reserved in a synced file, which a rotation keeps, and the re-form pads up
  to the highest reservation too.

`OffsetNeverReused` says that after the re-form every committed offset holds
the same record in the base or lies in the padded gap. Subscribers get only
committed records, so no offset one was given comes back with another record.
With the commit on written copies, two cut tails can take committed records
(`FelixRaftWrittenCommitsReformLoses.cfg` finds it). Without `Reserve`, a
record committed after the last floor report is above the floor, and its
offset is given out again (`FelixRaftWrittenCommitsReformTrailing.cfg`). With
it, `OffsetNeverReused` holds (`FelixRaftWrittenCommitsReform.cfg`). With the
commit on fsynced copies and the longest log as the base, a re-form loses
nothing and reuses nothing with the trailing floor alone
(`FelixRaftWrittenReformOnCommit.cfg`), and the vouch rule below does the
same with a broker dead.

Across two terms the longest log is no longer safe. In
`FelixRaftWrittenCommitsReformTermsFloorHolder.cfg`, a leads term 1 and writes
an entry past the floor; b and c commit a term-2 entry at that index on a
written majority, and a power cut takes it from both. The shortcut makes a's
log the base and serves its term-1 entry where the term-2 one was committed.
b's and c's kept votes say term 2, so `Vouch` cuts a to the floor, and
`FelixRaftWrittenCommitsReformTerms.cfg` passes with a broker
declared dead (1,752,892,374 distinct states, depth 45, 6 hours 53 minutes on a
32-core build box).
`FelixRaftWrittenCommitsReformTermsHappens.cfg` shows the rule does cut the
longest copy there. The price is a lone vote: a term that wrote nothing still
raises T and cuts every copy to its saved commit, so a committed entry a read
copy holds is lost (`FelixRaftWrittenCommitsReformTermsVoteOnly.cfg`). The
command reports such a group as "cut by a vote" and needs `--accept-loss`.

A broker declared dead is not read, so its vote is unknown. While the dead
are a minority of each voter set, every election took a vote from a broker
the re-form read, so T is still the highest elected term and the rule keeps
a whole log as before. a commits entry 1, fsynced and reserved on a and b,
and is declared dead before b learns the commit; c loses power. b's last
entry has term T, so the base keeps entry 1
(`FelixRaftWrittenReformVouchDead.cfg`). A minority of dead does not stop the
cut by a vote: with five voters and two dead, a term-2 candidacy that wins
nothing still cuts a committed entry (`FelixRaftWrittenReformVouchDeadFive.cfg`,
#3023), and the command asks for `--accept-loss`. Once the dead hold a majority of a
voter set, a term T' above every vote read could have elected a leader
among them, so no copy vouches past its saved commit and the floor. The voter
sets are the ones the re-form can know: the seed voters, both halves of every
membership entry in a copy read, committed or not, and each target the control
plane ordered, which it records before asking the leader. A target counts even
when no copy read holds its entry (`FelixRaftWrittenCommitsReformJointCutDead.cfg`),
and counting only the first voter set vouches for a stale tail
(`FelixRaftWrittenCommitsReformJointDeadOneSet.cfg`). With the gate forced
open, a copy holding a term-1 tail vouches for it over a term-2 commit the dead
made (`FelixRaftWrittenReformGateOpen.cfg`; `FelixRaftWrittenReformGate.cfg`
passes). The leader holding that tail has to crash: with no crash it stops
leading only by taking term 2, and its tail is never vouched for. The joint
outcomes are what those configurations are built to show, not checked
results: none has finished (see their rows above).

Voter sets hold copy ids, not brokers. A vote is unknown unless the re-form
read it from the copy that cast it: the copy in place, or the copy a power cut
rotated, whose kept vote is read. A replaced disk keeps nothing, so its old
copy's vote is unknown even when the broker's new copy has voted since. The
new copy's vote can be a deposed leader's term, saved when that leader appended
to it as a learner, and says nothing about the term the old copy voted in.
Counting it for the broker leaves the group unmarked and a1 vouches for a
term-1 tail over the term-2 commit that b1's vote made
(`FelixRaftWrittenReformReplacedByBroker.cfg`; `FelixRaftWrittenReformReplaced.cfg`
passes). Both run under `ReplacedScope`, an action constraint that turns off
written reports and the floor report and lets only a leader crash and only
after a commit lose the replaced disk, so the vote gate alone decides and
TLC reaches the deposed leader's append in seconds. A restore whose kept copy
is reclaimed later is the same state as a replaced disk: a new copy and no
kept copy of the old id.

With `Reserve`, every copy also reserves before its fsynced copy counts toward
the commit, the leader's own included. A fsynced copy is not enough on its
own: the vouch rule keeps a whole log only while the group is unmarked and
its last term is the highest vote read, so a lone vote in a later term, or
dead brokers holding a majority of a voter set, cut a fsynced copy back to its
saved commit. Without a reservation at that entry the re-form starts below it
and reuses a committed offset (`OffsetNeverReused`). The code reserves before every count, in every
fsync mode (`crates/server/felix-storage/src/raft_log/writer.rs`).

Abstracted: votes are durable and followers do not learn the commit index
(`FelixRaft.tla` has the adapter's rules and what followers apply), snapshots,
the subscriber and the lease. A message is one atomic step between two brokers.

### Copy identity under Raft

`FelixRaftIdentity.tla` models the member ids of one Raft group as
[Per-shard Raft](../per-shard-raft.md) decides them under "Group and member
identity". It is the model's side of #1331. A member id is a broker and a
copy id. The copy id lives in the shard directory with the storage id it was
minted under. The data root holds the storage id and, per shard, a mark of
the highest vote and last log id, with the copy id the marks belong to. The
vote is always synced. The root also holds a sequence number that rises with
every synced mark write. The run witness holds a copy of it while the machine
stays up, and the control plane holds the one it last heard in a heartbeat.

A member that opens its directory rotates its copy (new id, never voted, an
empty Raft log, a learner) when the directory is empty, was minted under
another storage id, holds another copy id than the marks name, or has a vote
or last log id below its mark. A rotated copy becomes a voter again only
through a membership change: a joint entry once it has the leader's log,
then the final entry, each committed under the quorum in force.

The faults all hit one broker: an emptied shard directory, a lost data root,
a crash under relaxed fsync that shortens the log, a whole root restored
from a backup, and one shard directory restored under a running root. The
log mark is exact (written with every append) or batched (a separate step,
so it trails).

A restored root gets a new storage id, which rotates every copy in it, when
its incarnation is behind the control plane's or its sequence is below the
witness's copy or the control plane's. A backup taken in the run the restore
interrupts carries the current incarnation, so only the sequence catches it
(`RootRestoreSameRun`). `WitnessLost` is a machine restart with the restore.
Two windows stay open, as the design says: a root that goes back before the
control plane heard its last sequence when no witness is left
(`RestoreUnheard`), and one that goes back inside a mark interval of the
batched log mark (`RestoreYoung`).

Checked: `OneLeaderPerTerm`, `LeaderCompleteness`, `StateMachineSafety` (no
two leaders commit different entries at one index), `AckedSurvive` (no set
of copies that could elect a leader lacks an acknowledged record, which
without faults is "on a majority of disks") and `AckedHeldByLeader` (no
leader is elected without a record acknowledged in an earlier term).

Each knob drops one rule: `WipeKeepsId`, `NoRestoreCheck` (no gate in front
of Raft), `NoStorageIdCheck` (a directory is not compared with the root's
storage id), `NoVoteMark`, `VoteBeforeMark` (the vote is answered before its
mark is synced), `MarkForgetsCopy` (the marks do not name a copy id) and
`NoRootSequence` (the gate does not compare the root sequence).
`ExactMark = FALSE` is the batched mark the broker ships, and with `RestoreYoung` it
is the residual Questions, 11 accepts.

Abstracted: the log is durable when appended (`FelixRaft.tla` has the fsync
rules), messages are atomic steps, a learner needs no membership entry,
nothing is purged, a rotated copy starts from an empty log, and the leader
that stops on a follower going backwards is left out. A follower cuts and
appends in one step, so its last log id never goes down; an implementation
that syncs the mark between the two must not read a cut as a restore. The
witness is written in the same step as the mark, and the sequence is counted
only for the broker that has a backup, from the backup on: an earlier write
is in the backup. After a restore the witness is taken to hold the restored
sequence, where a real one keeps the higher value. No configuration depends
on that: a second restore of the same root is behind on its incarnation.

### Pledged votes and horizon voting

These three modules check the design in
[Pledged votes and horizon voting](../pledged-votes-and-horizons-design.md)
(#3825). Neither mechanism is built yet.

`FelixRaftPledge.tla` keeps a vote in two durable files: the shard's ballot,
synced as it is written, and the newest pledge in a per-disk journal, synced
in batches. A grant to the designated successor needs no write when the
synced pledge names it. An unclean start takes the higher of the two, and the
ballot wins a tie. The lease is FelixRaftElect's, made explicit: a member's
promise to its leader, which the leader keeps counting after the member
crashes.
`GrantDurable` asks that the vote on disk be at least every vote the member
gave, in openraft's order. A new leader's committed vote replaces a
candidate's self-vote of the same term, and it still blocks every other grant
in that term.

`FelixRaftHorizon.tla` is FelixRaftWritten with written-majority commit and
no rotation: a power cut takes part of a member's unsynced tail and the member
keeps its id and vote. A member records a horizon before it vouches for an
entry, and after a start below its horizon it votes against the horizon and
does not stand.
The mutants `FelixRaftHorizonIndexOnly.cfg` and
`FelixRaftHorizonLeaveOnLaterTerm.cfg` need three terms and a client write
to go wrong, so their pass twins (`FelixRaftHorizonSlackLong.cfg`,
`FelixRaftHorizonLong.cfg`) ran 60 minutes without a violation and did not
finish. CI checks the "fresh horizon each term" and "leave only at the
horizon" rules only at two terms with no client write.
With a client write, none of its pass configurations finishes in ten
minutes, so the registered ones (`FelixRaftHorizonSmall.cfg` and its
siblings) leave it out: every entry is a new leader's blank one. They check
under `PassView`, which drops what no step and no checked invariant reads:
`votedFor`, the witness history, `granted` outside a candidacy, and the
reports a member that no longer leads still holds. The comment on
`PassView` argues each one. Each rule's twin and each witness runs at the
same scope; the witnesses skip the view, since they read the history it
drops.

`FelixRaftPledgeHorizon.tla` puts both in one journal: one sync makes a
pledge and a horizon durable together, and a horizon-mode member honours a
pledge only for a candidate at or above its horizon.
`FelixRaftPledgeHorizonSmall.cfg` is the registered pass configuration. It
has no client write, starts from `BootSpec` (the first term already won on
every member's ballot grant, before any log, horizon or pledge exists),
takes no log fsync (`NoFlush`: every member is relaxed, so a flush only
narrows what a power cut may take), and checks under this module's
`PassView`. Its header says what each cut gives up.

Each rule has a configuration that drops it and must find the violation it
guards against.

### Placement, lost disks and the voter set

`FelixRaftPlacement.tla` models one Raft group whose voter set follows the
control plane's placement while disks are lost. `FelixRaftMembership.tla` has
one move with the write fence around it, and `FelixRaftIdentity.tla` has the
checks that decide when a copy lost what it promised. This module joins the
two and adds the control plane as the proposer, changes of more than one
seat, a smaller set, a removed copy's directory, and the offsets subscribers
were given. It follows [Per-shard Raft](../per-shard-raft.md) ("Membership",
"Group and member identity") for shard groups and
[the metadata Raft design](../metadata-raft-design.md) ("Rejoining after a
lost volume") for the metadata group, so one module covers both.

What is modelled:

- The control plane holds a target, the member ids the group should have. It
  moves a seat to another broker (a move, a drain or a replaced node), removes
  a seat with nowhere to put it, and swaps a seat's id when the broker reports
  a new copy.
- The leader makes Raft follow the target it read, which may be one the
  control plane has replaced (`StaleTargets`). It adds each missing member as
  a learner and calls `change_membership` with the whole target. openraft
  writes a joint entry and, once that is committed, the entry that leaves it.
  One membership entry at a time. A new voter need not be level.
- A wipe empties a broker's directory: log, term and vote. With
  `Rotate = TRUE` (shard groups) the copy takes a new copy id, nothing answers
  for the old one, and the leader swaps the new id in. With `Rotate = FALSE`
  (the metadata group) the member keeps its id and withholds its vote until
  it has applied up to an index a confirmed leader gave it.
- A copy the target dropped is deleted once a committed membership that is
  not joint has no vote for its id. The deletion is not counted as a fault.
  The control plane never places an id it told to delete; the broker comes
  back under its next copy id.
- A broker's subscribers are given a record when the broker learns it is
  committed. The offset is the entry's index.

An unclean restart is not a fault here: under fsync on commit it loses nothing
a peer counted. `FelixRaft.tla` has the adapter's fsync rules and
`FelixRaftIdentity.tla` the restores.

What is checked: `OneLeaderPerTerm`, `LogMatching`, `LeaderCompleteness`,
`StateMachineSafety`, `AckedSurvive` (no member that could still win an
election lacks an acknowledged record), `AckedOnDisk` (some directory holds
every acknowledged record), `OffsetNeverReused` (no offset delivered with two
records, no record at two offsets), `DeliveredAgree` (what subscribers
were given is what is committed at those offsets) and `CommitNeverLowers`
(no step lowers a broker's commit index, except one that empties its
directory).

A configuration's bounds decide which of these can fail in it. With no
client write (`Failover`, `MoveWipeFailover`, `SameIdFive`) the Acked,
Offset and Delivered checks have nothing to hold. With one term
`LeaderCompleteness` has no earlier term. `OffsetNeverReused` needs two
records, which only the two-write configurations have;
`FelixRaftPlacementNoWithholdOffsets.cfg` shows it can fail.

Each knob drops one rule:

- `SkipJoint`: `change_membership` writes the target in one entry.
- `AnswerAnyId`: a copy answers a request that names an older copy id of its
  broker.
- `DeleteOnTarget`: a copy is deleted as soon as the target drops it.
- `PlaceDoomed`: the control plane may place a member id it told to delete.
- `NoWithhold`: a wiped member that keeps its id votes at once.
- `WithheldCounts`: a leader counts the appends and heartbeats of a member
  whose vote is withheld.
- `FormMajority`: an empty member forms on a majority of empty answers and
  skips a member that does not answer.
- `FormAlias`: an answer is counted for the address it came from, not for
  the member that gave it, so a member that does not answer can be counted
  as empty.
- `WaiverExcusesAnswer`: a waived member's answer is skipped like its silence.
- `WaiverAnyNumber`: a waiver may name a majority of the slots.

- `Floor` (FALSE drops it): a member whose vote is withheld answers no
  leader until every other member has answered, with its term or with word
  that it is withheld too, and then only a leader at or above the highest
  term given. Silence blocks.

A wiped member forgot the terms it promised. Counted with no floor
(`FelixRaftPlacementSameIdCounted.cfg`), the leader of an older term
commits with it after a newer leader was elected on its vote, and an
acknowledged write is lost (#2365). Not counting a withheld member at all
is enough for three members and not for five:
`FelixRaftPlacementSameIdFive.cfg` elects two leaders in one term. A
candidate holds the wiped member's vote and is one vote short; the member
catches up with the older leader, votes again, and grants a second vote in
the term it forgot.

The floor closes both. Any term the member promised is held by the majority
it promised it with, bar members that lost their volumes too, so the
highest term the members that vote give is at least that term while one of
that majority keeps its volume. The member serves no leader below it, so
it never acks an older leader and never takes a vote back in a term it
forgot (`FelixRaftPlacementSameId.cfg`,
`FelixRaftPlacementSameIdFiveFloor.cfg`,
`FelixRaftPlacementSameIdFiveFloorTwoWipes.cfg`).
The cost is that a wiped member needs every other member up before it
counts for anything.

Deleting a removed copy needs two rules (#2385). A leader acts on no target
older than the membership in its log, and the control plane dooms a copy only
on the brokers' membership reports, which name the copies in appended entries
as well as committed ones. With both, a leader on a replaced target cannot
give a doomed copy its vote back (`FelixRaftPlacementStaleWipe.cfg` passes).
Without the version rule it can, and the deletion becomes a second lost disk
(`FelixRaftPlacementStaleWipeNoVersion.cfg`). A doom read from the committed
history misses a joint entry that is only appended
(`FelixRaftPlacementRewindSpareCommitted.cfg`). A restore of the control
plane's metadata raises the incarnation, and a delete is void below the
highest incarnation its broker has seen
(`FelixRaftPlacementStaleWipeRewind.cfg` and its two twins).

`FelixRaftPlacementTwoWipes.cfg` pins the bound instead of a rule: a group of
three survives one lost disk at a time.

A lost disk across a leader change is checked for a seat swap with a write
(`FelixRaftPlacementReseat.cfg`, two terms). For a move to another broker it
is checked in one term only: the two-term configurations
(`FelixRaftPlacementMoveWipeFailover.cfg`, `FelixRaftPlacementMoveWipeFull.cfg`)
have no result yet.

Abstracted: storage, snapshots, the write fence and the lease. A message is
one atomic step between two brokers. A leader counts the answers it has,
whatever became of the copies that gave them. None of the shard side is built
yet: no code calls `add_learner` or `change_membership` for a shard group, and
no code mints a copy id.

The metadata group's first start is a step of the model (`Forming`). A member
with an empty directory withholds its vote and asks every other member for
its standing. It votes only when every one of them answers and none holds a
log entry. Silence is read as empty only from a slot the operator waived, and
only while the members that answer empty, this one included, are a majority.
A member that lost its volume takes the same step. `FirstBoot` starts every
member this way, so no leader exists until members have formed.

- `FelixRaftPlacementForm.cfg` forms three empty members and then loses a
  volume. `FelixRaftPlacementReachForm.cfg` shows they do form and
  acknowledge a write.
- `FelixRaftPlacementFormWaiver.cfg` forms two members with the third waived
  and never started. A volume lost after that leaves no quorum, and the
  wiped member never votes again. Without the waiver they never form
  (`FelixRaftPlacementFormSilent.cfg`).
- A waiver names a minority. With two of three slots waived and absent the
  one member left does not form (`FelixRaftPlacementFormWaiverMany.cfg`);
  `FelixRaftPlacementFormWaiverAnyNumber.cfg` drops the limit and it does.
- A waiver excuses silence only. In `FelixRaftPlacementFormWaiverAnswers.cfg`
  the waived member is up, answers and may hold the log, and a wiped member
  does not form past its answer. `FelixRaftPlacementFormWaiverExcuses.cfg`
  skips the answer (`WaiverExcusesAnswer`) and loses an acknowledged write.
  A waived member that is up always answers in the model; `Absent` is the
  silent case.
- `FelixRaftPlacementFormAfterWipes.cfg` is a group that exists: a wiped
  member cannot form over a member that holds the log, whether or not that
  member answers. `FelixRaftPlacementFormMajority.cfg` drops the rule
  (`FormMajority`, a majority of empty answers is enough and silence is
  skipped, as before #2371) and loses an acknowledged write: the wiped member
  forms with a member that never received the write while its holder is
  silent. `FelixRaftPlacementFormAlias.cfg` keeps the rule and counts
  answers by address (`FormAlias`): two addresses in the peer list reach one
  member, the silent holder is counted as empty on that member's answer, and
  the same write is lost. The metadata group has each answer carry the id of
  the member that gave it and counts it for that member only.
- `FelixRaftPlacementFormTwoWipes.cfg` loses two volumes. Two wiped members
  do not form over a third that holds the log. When all three are empty
  they do form, which is right for the log and wrong for a vote one of them
  forgot, the gap below, so this one checks `AckedHeldSurvive` only.

`AckedHeldSurvive` is `AckedSurvive` for the records some directory still
holds. Losing every copy of a record is quorum loss, which no first-start
rule can see, so a violation of this one is the rule's own. The twins and
`FelixRaftPlacementFormTwoWipes.cfg` list it. Where `AckedSurvive` is
listed it implies it.

What the bounds leave unchecked. In `FelixRaftPlacementFormAfterWipes.cfg`
and `FelixRaftPlacementFormWaiverAnswers.cfg` the volume is lost after the
first commit, so a member that holds the log is always left and `Form` is
never taken: they check that the guard holds, and their twins show what it
stops. `FelixRaftPlacementFormSilent.cfg` and
`FelixRaftPlacementFormWaiverMany.cfg` are one state each for the same
reason. `OffsetNeverReused` is not listed on any of these: they have one
write.

The answers alone leave a gap (#2374). An answer shows the log and not the
vote. A volume lost after a vote and before the group's first log entry
meets only empty answers, so the member forms again and votes for a
candidate of an older term than the one it forgot. Both lead, and the older
leader acknowledges a write the newer one lacks
(`FelixRaftPlacementFormEarlyWipeUnrecorded.cfg`).

The forming record closes it (`FormRecord`). Forming is three steps, each on
disk before the next:

1. `Intend`: the answers allow forming and none names this member. It
   writes its own mark.
2. `Announce`: another member records that this one set out to form,
   whatever its own state.
3. `Form`: the member votes once every member that answers holds the
   record.

A wipe takes the mark and the records the directory held. A member that is
named and holds no mark lost a volume that may have voted, so it never
forms: it votes again only by catching up with a confirmed leader. A group
that starts formed starts with every mark and record written.

- `FelixRaftPlacementFormEarlyWipe.cfg` is a group that exists and one
  volume lost at any time. The wiped member is named, so `Intend` never
  fires and it comes back only through `VoteAgain`.
  `FelixRaftPlacementReachEarlyWipeVotesAgain.cfg` shows it does come back
  after a volume lost before the first commit, and
  `FelixRaftPlacementFormEarlyWipeUnrecorded.cfg` is the same configuration
  with `FormRecord = FALSE`.
- `FelixRaftPlacementFormEarlyWipeFirstBoot.cfg` starts from three empty
  members, so the volume can be lost between a member's mark, the others'
  records and its first vote. Here all three steps fire. A member that
  keeps its mark goes on although the others name it, and a member that
  starts late forms beside members that already vote.
- `FelixRaftPlacementFormEarlyWipeTwo.cfg` loses two volumes. The third
  member still names both. `FelixRaftPlacementFormEarlyWipeTwoUnrecorded.cfg`
  is its twin: without the record one of them votes twice in a term.

The first-start configurations above (`FirstBoot`) run with the record. The
ones for a group that exists (`FelixRaftPlacementFormAfterWipes.cfg`,
`FelixRaftPlacementFormTwoWipes.cfg`, the waiver pair and their twins) set
`FormRecord = FALSE` and `EarlyWipes = FALSE`: they check the answers rule by
itself, for a volume lost after the group has committed an entry. With the
record on, one lost volume could not tell the two rules apart, since the
other members name the wiped one whatever they answer.

What the record leaves unmodelled: a `forming` request is one atomic step,
so a record is written or not asked for. `Form` does not read the answers
again, which allows more than the metadata group does. A member's check
that the forming member names its own group is not modelled, and neither is
a restart, since every step here is on disk.

The configurations without `Forming` are given their membership at the start
and are unchanged by it; `FelixRaftPlacementReachAck.cfg` shows they elect a
leader and acknowledge a write. A waiver is a constant here, so its being
used up after one forming is not modelled. The metadata group rejoining
under a new id after a lost volume, the fix #2365 settled on, is not
modelled either. The shard rule it copies is here (`Rotate = TRUE`,
`FelixRaftPlacementReseat.cfg`, `AnswerAnyId`).

### Re-forming a group

`FelixRaftReform.tla` models the operator's command in
[per-shard-raft.md](../per-shard-raft.md#re-forming-a-group) that gives a
Raft group a new epoch when it can no longer elect. Nothing in the model
starts a re-form by itself, except the restored copy of a shard with one
replica. Nothing is built yet.

A group id carries an epoch that starts at 0. A member id is a broker and a
copy id. A copy whose disk was lost or restored rotates: it has a new id
that never voted and keeps what is left of its log as plain records. A
power cut does not rotate a copy, since Raft logs are fsync on commit.
Membership changes inside an epoch go through a joint configuration, and a
member uses the newest membership in its log, committed or not.

The control plane keeps three things the command needs:

- `placed`: the brokers placed for the group. `Place` records a learner
  before the leader sends it anything, and a move's target before the
  leader proposes the change. `Unplace` removes a broker when the leader
  reports the membership that drops it as committed.
- `everPlaced`: every broker placed in the current epoch. `Unplace` does
  not remove one; a re-form starts the record again with the brokers the
  new epoch places.
- `dead`: the brokers an operator declared dead (`DeclareDead`).
- `cpFloor`: the log id of the highest commit a leader reported
  (`ReportFloor`): the index, and the epoch and term of the entry there.
- `commit`: each copy's commit index, saved on its disk. It can lag the
  leader's and never passes it, and a copy takes no append that would cut
  its log below it (`KeepsCommit`).

The command is three actions:

- `Plan` is the dry run. It lists every broker placed in the epoch
  (`everPlaced`) and reads every copy that is not declared dead: copy id,
  last log id, newest membership. It refuses while a listed copy leads,
  and while a copy names a voter that is neither listed nor declared dead.
  It changes nothing.
- `Stop` sets a durable marker. A stopped member does not vote, acknowledge
  or append in that epoch again, also after a restart. `Stop` asks for a
  leader again first, and does nothing while a listed copy leads.
- `Reform` needs every listed copy that is not dead to be stopped, reads
  each again, and goes on only if what they hold is what the plan showed.
  It takes the highest last log id as the base, pads it with a gap up to
  the floor, makes the copies that hold the base the voters, and writes the
  next epoch by compare-and-swap. When no copy read holds the floor's
  entry, the base is instead the longest log a copy can vouch for (#2402,
  below).

`StartEpoch` starts a member at the new epoch from the base. `SelfStart` is
the one re-form without the command: a rotated copy that kept records, in a
group where no other broker was placed in the epoch, writes the next epoch
with itself as the single voter.

No answer of a copy is kept between runs. A plan holds what the operator
saw, and `Reform` uses only what it reads after the stop.

The first voters of an epoch are in the control plane: it writes the first
member set of a new group, the voters of a switch, and the voters of every
re-form. The model keeps them in `boot`, per broker, and a lost disk does
not clear it. `BootIsRecorded` checks that `boot` never holds anything
else.

The list is every broker placed in the epoch, not only the ones placed now,
because a removed voter's disk can hold the newest records. In
`FelixRaftReformStaleMembershipTwoMoves.cfg` the group moves from {a, b, c}
to {a, b, d} and back, both changes committed by a and b, and a and b then
lose their disks. The copies of {a, b, c} are empty and name {a, b, c}, so
nothing on them points at d. Only the record of every placed broker does.
With the list cut to the brokers placed now
(`FelixRaftReformStaleMembershipTwoMovesForgotten.cfg`) the group re-forms
from an empty base while d's disk holds the acknowledged entries. With
that record, the check that a copy names no voter off the list never
refuses; it stays as a guard against a wrong record.

What is checked:

- `AckedSurvive`: an acknowledged record is in the base of every later
  epoch and in the log of every later leader. The losses allowed are the
  ones the design documents. At the re-form no disk held the record any
  more, not counting the disks of brokers declared dead. Or no copy held
  the floor's entry, and no disk that held the record could vouch for it
  (#2402, below). A record gets there through lost disks or through a
  declaration. The model records those in `lost`; it does not check how
  each disk lost the record. A disk that is not on the command's list
  still counts as holding its records.
- `LossNeedsLostDisk`: the first of those losses is the only one. An
  action property, checked where every record has one term.
- `StateMachineSafety`: no index is committed with two different entries,
  in one epoch or across epochs, except over a documented loss.
- `OneLeaderPerTerm`, per epoch.
- `NothingLost`, in the configs where no disk is lost and no broker is
  declared dead.
- `OffsetNeverReused`: no offset is given out with two records. A gap is
  not a record.
- `ElectedGroupLeftAlone`: no copy is stopped while a broker leads its
  epoch. A group that elected after the plan is skipped by `apply`. It is
  an action property, checked in `FelixRaftReform.cfg`,
  `FelixRaftReformTwoRestarts.cfg` and `FelixRaftReformRejoin.cfg`, and
  `FelixRaftReformStopNotRechecked.cfg` violates it. It says nothing about
  a copy stopped just before the election: that one stays stopped (#2403).
- `BootIsRecorded` and `PlacedIsRecorded`, in every passing config. The
  second says every broker a membership of the current epoch names is in
  `everPlaced`.
- `AbandonedNotLed`: no live broker leads an epoch behind an abandoned
  one. With `OneLeaderPerTerm` the shard has one leader.

Each knob drops one rule: `ReformBeforeAll` (go on while a placed broker
has not answered and is not declared dead), `EpochNotChecked` (a member
takes an append from another epoch), `ReportNotPromise` (read the copies
without stopping them), `PlanNotRechecked` (apply uses the list and the
answers of the plan and does not read the copies again), `RotatedNotWaited`
(a rotated copy is not read), `RetireNotDurable` (a restart forgets the
stop marker), `BaseNotHighest`, `NoCas`, `SoloPlacedTwo` (a restored copy
starts by itself although a second broker is placed), `StopNotRechecked`
(apply stops a copy although a listed copy leads), `PlacedForgotten`
(the list is the brokers placed now, so a removed broker drops off),
`FloorIndexOnly` (the floor is an offset with no term, and a base is never
cut) and `CutToCommit` (a cut base ends at the saved commit index on every
copy).
`RetireNotDurable` needs two restarts to fail, and
`FelixRaftReformTwoRestarts.cfg` is the same bounds with the rule on.

`Abandon` models giving the log up when every copy is gone (#3096). `"on"`
is the design: in one store step, refused unless every broker placed in
the epoch or named by the assignment is declared dead, the next epoch is
written with an empty base on one live broker, its first index above the
floor, every earlier epoch's first index and the restore time line. The
time line is an oracle here, above every offset given out so far;
`FelixRaftRestoreRepeated.tla` checks the clock argument behind it. So this
model assumes the control-plane clocks agree and does not check the
refusal: the code refuses the abandon until the line is a full gap (2^32)
above the floor and every earlier first index, which covers clocks that
agree within about four minutes, and unit tests cover it
(`an_abandon_just_above_a_skewed_first_index_is_refused`). Only
the blank copy the epoch names as its voter starts it, at the first index,
and a copy behind an abandoned epoch never opens. A broker declared dead
can come back with its copy (`Comeback`). Each other value drops one rule:
`"outside"` (the dead check in a step before the write), `"floor"` (the
first index just above the floor), `"zero"` (the blank copy forms from
index 0) and `"open"` (a copy behind the abandoned epoch opens).

Three constants are not knobs. `WaitPlaced` is the command's list: on, the
placed brokers; off, the voters in the control plane's own record of the
membership, which leaves out a move's target and a learner. `Floor` is
`"trailing"` for the design (the last offset a leader reported), `"exact"`
for a floor that hears of every commit at once, and `"none"`. `DeadRuns`
says whether a broker declared dead is gone or still running.

How the three issues the first version of this module found are covered:

- **#2304**, a re-form resting on a stored report. No report is stored.
  `FelixRaftReformRejoin.cfg` stops a copy in an apply that does not
  finish, lets the group elect without it and brings the copy back as a
  learner under a new id; the plan no longer matches and a second plan
  re-forms the group. `FelixRaftReformReportNotPromise.cfg` (read without
  stopping), `FelixRaftReformPlanNotRechecked.cfg` (use the plan's answers)
  and `FelixRaftReformRotatedNotWaited.cfg` (skip a rotated copy) each lose
  a record a disk holds.
- **#2305**, offsets reused after a majority of disks is lost.
  `FelixRaftReformTwoRotatedOffsets.cfg` passes `OffsetNeverReused` with an
  exact floor and one term. With no floor it fails. With the trailing floor
  of the design it fails too: that is the residual of Questions, 13, pinned
  as `FelixRaftReformTwoRotatedOffsetsTrailing.cfg`.
- **#2311**, a broker no copy names.
  `FelixRaftReformStaleMembershipTwoRotated.cfg` has {a, b, c} changing to
  {a, b, d} and the disks of a and b lost
  (`FelixRaftReformStaleMembershipFull.cfg` adds a client write and has not
  finished a run yet), and
  `FelixRaftReformLearnerWaited.cfg` has a learner d holding a record a and
  b lose. The two that have run pass because d is placed and so listed. The same
  configurations with d left off the list (`...Unlisted`,
  `FelixRaftReformLearnerHolds.cfg`) lose what d's disk holds.

A declaration can be wrong. In `FelixRaftReformWrongDeclaration.cfg` two
brokers declared dead are alive, elect and acknowledge a write in the old
epoch after the third has re-formed without them. The design names this as
what the command cannot protect against, and the violation is pinned.

Abstracted: storage is a log and a rotation that cuts it to any prefix
(`FelixRaft.tla` has the fsync rules). An election is one step over a
quorum. An append is one step between two brokers, plus a bounded set of
in-flight appends that can arrive late and more than once. A leader can
step down at any step and does not propose its own removal. It sends to the
brokers its newest membership names and to placed brokers that no
membership of the epoch has named, which are learners. The command reads
whole logs where the design reads last log ids. The read after the stop and
the write of the base are one step, so a disk lost between the two is not
modelled. A removed copy keeps its directory; its deletion is in
`FelixRaftPlacement.tla`. An unreachable broker is one that takes no step,
and the command's scope is one group.

Not modelled: moving a shard with one replica, since the model's leader
never removes itself, so the second placed broker of the self-start rule is
always a learner here. And a group whose placed brokers are all declared
dead: the command needs one copy to read.

**#2402**, an uncommitted entry inside the base. An offset-only floor does
not cover it: in `FelixRaftReformTwoRotatedOffsetsTermsIndexOnly.cfg` the
new epoch serves a stale entry at an offset that was acknowledged with
another record. The floor is a log id, and every copy saves its commit
index. When no copy read holds the floor's entry, the base is the longest
log a copy can vouch for (`Vouches`): the whole log of a copy whose last
log id has the floor's epoch and term and is not above its index, and the
log up to the saved commit index of any other copy.
`FelixRaftReformTwoRotatedOffsetsTerms.cfg` passes with that rule.

`AckedSurvive` allows a loss in two cases only: no disk holds the record,
not counting brokers declared dead, or no copy held the floor's entry and
no disk that holds the record can vouch for it. `LossNeedsLostDisk` is the
first case alone. It holds with one term
(`FelixRaftReformTwoRotatedOffsets.cfg`), where a copy can vouch for all
it holds, and the second case needs two terms
(`FelixRaftReformTwoRotatedOffsetsTermsUnvouched.cfg`). A saved commit
index that only lags is not a loss: the twin that cuts every log to it
(`CutToCommit`, `FelixRaftReformTwoRotatedOffsetsCutToCommit.cfg`) violates
`AckedSurvive` with no disk lost beyond the tails.

**Kept copies and two re-forms (#2250).** With `Kept`, a rotation renames
the whole copy into a kept copy that holds its log, saved commit, vote, why
it rotated and its reservation. `PowerCutRotate` loses only the unsynced tail
and keeps the vote; `Rotate` is a restore that can bring back any prefix and
an older vote, or a disk replaced with nothing kept (#2671), which is also
where a restore ends once its kept copy is reclaimed; `Return` brings a broker declared dead back under a new copy
id with its kept copies. The re-form reads every current and kept copy of the
brokers it reads. A copy vouches for its saved commit, for the floor's index
if it holds the floor's entry, and for its whole log when its last key equals
T, the highest (epoch, term) of any vote, entry or floor read. An epoch-e copy
is capped at the lowest base end of the epochs after e. The group is marked,
and the whole-log clause dropped, when a broker placed in the epoch being
closed is dead, has no vote of that epoch read, or has a restore kept copy of
that epoch. The new epoch starts above the base, the floor and every
reservation read, and with `Reserve = "every"` each copy reserves before its
write counts.

`FelixRaftReformTwoReformsTrailingFloor.cfg` passes: an epoch-1 record
committed by a leader and one follower and then cut from both, with the
floor trailing and the leader dead, keeps its offset through the follower's
kept reservation. With only the leader reserving
(`...TrailingFloorLeaderReserve.cfg`), or with both copies dead
(`...TrailingFloorAllDead.cfg`, the documented residual), the offset is given
out again. `FelixRaftReformTwoReformsEpochMark.cfg` shows that an epoch-0
restore and a dead epoch-0 voter leave the second re-form unmarked, and
`FelixRaftReformTwoReformsOldRestore.cfg` checks that case reuses nothing.

Two epochs blow up the state space, so these six configurations run under
the action constraint `TwoReformsShape`. Epoch 0 is closed empty, each later
epoch takes one write, and the plan that closes epoch 1 waits until epoch 1
committed a record. Each constraint only removes interleavings the scenario
does not need, and each witness still fires under it. With epoch 0 empty,
the cap and T decide nothing there, so two more pairs check them.

`FelixRaftReformKeptOldKept.cfg` writes in epoch 0 (`OldKeptShape`): its
leader is declared dead holding two committed records, the first re-form
keeps what the others vouch for, and the dead broker returns in epoch 1
(`Return`) with its epoch-0 copy. The second re-form reads that copy although
epoch 1 never placed it, and the epoch-1 cap lowers what it vouches for
(`...OldKeptCap.cfg`). `FelixRaftReformKeptTerms.cfg` has one re-form over
two terms of epoch 0 and a power cut; there T keeps one copy whole and cuts
another to its safe part (`...KeptTermsT.cfg`).

With `Kept`, `AckedSurvive` allows any record the vouch rule left out.
`KeptLossBound` bounds that: when the group is unmarked and no vote read is
above every entry read, no acknowledged record a read copy holds below its
epoch's cap is lost. Not modelled with `Kept`: `Reserve = "none"`, and the
"cut by a vote" flag the command reports
(`FelixRaftWrittenCommitsReformTermsVoteOnly.cfg` shows the case).

**Restoring from a backup point (#2250).** `FelixRaftRestore.tla` is a
small model of its own for the offsets of a whole-cluster restore. The
backup reads the point from the leader, copies that leader's directory and
exports the control plane, and the restore starts epoch 1 at
max(point + 1 + `Gap`, restored floor + 1, copied reservation + 1). Every
copy raises its reservation before a write passes it. With no gap (`Gap` = 0),
`FelixRaftRestore.cfg` shows that nothing acknowledged by the time of the
copy is given out again (`BackedUpNeverReused`), and only through the
reservation (`...NoReserve.cfg`). The point is the leader's acknowledged
mark, which can be past its commit and past the commit the copy saved, so
the cut saves the point as committed; a cut that only lowers the saved
commit leaves the plan refusing a copy that holds the point
(`...NoRaise.cfg`, `RestoresAtPoint`). Two cases reuse an offset with no gap: one
acknowledged after both the copy and the export (`...AfterBackup.cfg`, the
documented residual), and one acknowledged before the copy when the copied
copy stopped leading after the point and fell behind its own reservation
(`...LeaderMoved.cfg`). The restore offset gap closes both while no more
than `Gap` offsets were acknowledged after the point (`...Gap.cfg`), and a
gap one short reuses an offset (`...GapShort.cfg`). The code takes the gap
from `felixctl raft reform plan --offset-gap` (2^40 by default) and starts
the epoch at max(point's offset + gap, ...) for a single restore, where the
point's offset is the model's point + 1. The code's first index is at least
that: it takes the larger of the point's end and the time line
`2^14 * plan time + gap`, and refuses a plan whose line is below the end.
The cut's check that the entry below the point is of the point's term is not
modelled: no copy in the model holds another leader's entries.

`FelixRaftRestoreRepeated.tla` checks restores that repeat. Every restored
epoch starts on one line, `TimeRate * clock + Gap`, read from the planning
node's own clock. The line rises faster than the shard gives out offsets
(`Rate` = `TimeRate` / 2), so an epoch started on it stays below it, and a
later restore from any backup starts past everything earlier epochs gave
out, provided the restores are far enough apart for the clock skew: with a
skew of a tick, five ticks pass (`...Repeated.cfg`) and three do not
(`...RepeatedMinApart.cfg`).
Without the line a second restore from one backup reuses offsets
(`...RepeatedNoTime.cfg`); adding the gap past the backup's end as well
lifts a restored epoch above the line, where an older backup restored after
it lands below its offsets (`...RepeatedEndGap.cfg`).

One finding of this module is open. The design does not say how a copy
comes back after an apply stopped it, did not finish, and the group
elected without it (#2403). The model has it rotate and rejoin as a
learner (`RetiredRejoins`), which is an assumption, not a rule of the
page.

### The switch from the hybrid to Raft

`FelixRaftSwitch.tla` models moving one shard from the hybrid protocol to
Raft, as [Per-shard Raft](../per-shard-raft.md) decides it ("Moving a shard
from the hybrid to Raft"). These configs gate the pull request that builds
the switch.

The model starts at the seal. The hybrid leader has fenced at generation `G`
and appended the generation-start record at offset `N`, which names a start
offset `S` and a digest of the records from `S` up to `N`. What each copy
holds at that moment is an arbitrary choice, bounded only by what the
hybrid's fence guarantees: the leader holds every acknowledged record below
`N`, and a record counts as acknowledged only when a majority holds it. A
copy can lag, start later than the leader, carry generation 0 where another
copy carries the real generation, or hold a different record below `N`. A
copy can be wiped at any step, which gives it a new copy id.

A follower acknowledges `N` with its copy id if its log starts at or below
`S` and its digest matches. The leader reports the base and the copy ids of
a majority, once. The control plane writes engine, base and voters in one
compare-and-swap on generation and set version. A broker whose copy id is
recorded cuts above `N` and starts with its log purged up to `(G, N)`;
every other copy starts empty as a learner, takes the records below the
base from the Raft leader and is promoted by a membership entry. Raft then
elects at a term above `G`, commits a blank entry and takes writes. The
hybrid can also open again after a seal, acknowledge a write and be sealed
at a later generation while the first seal's report is still in flight.

Checked:

- `LeaderCompleteness`: a Raft leader holds, by content, every record the
  hybrid acknowledged from `S` up and every record Raft acknowledged before
  its term. This is "no acknowledged record is lost".
- `StateMachineSafety`: above the base, every member applies the one
  committed record at each offset.
- `BaseAgree`: members that vote hold the same content from `S` to `N`,
  whatever generation each copy wrote on a record.
- `OneBase`: no two brokers start from different bases.
- `OneLeaderPerTerm`.

Each knob drops one rule:

- `AllVoters`: the control plane records the whole set as voters.
- `TermsBelowBase`: no copy purges or starts empty, so the hybrid log is
  the Raft log and the generation field is the term.
- `NoDigest`: a follower acknowledges `N` on reaching it.
- `DigestCoversGeneration`: the digest includes the generation field.
- `DigestFromOwnStart`: a follower's digest runs from its own first record,
  so a copy that starts above `S` acknowledges.
- `CpBlindWrite`: the control plane writes any report it receives.
- `StaleIdVotes`: a broker is matched to the recorded voters by name, so a
  wiped copy still votes.

Two results are about availability, not safety. With a and c's old copy id
recorded and c wiped, a alone cannot elect: the safety checks pass and no
leader is ever elected (`FelixRaftSwitchWiped.cfg`). With the digest
covering the generation field and generation 0 on the followers, no
majority ever acknowledges and the switch never happens
(`FelixRaftSwitchDigestCoversGeneration.cfg`).

The implementation design on issue #2242 adds the parts the seal has
around it, each off unless a configuration turns it on:

- A write already inside the seal leader's fence (`InFlight`). It takes an
  offset. As a `Leader` write it is acknowledged on the leader's disk while
  the leader's lease holds; as a `Quorum` write, once a majority holds it,
  and then it is checked like any record the hybrid acknowledged, across a
  failover too. The record at `N` waits until it is answered or failed.
- Followers catching up to the seal leader during the seal (`Catchup`),
  only from the copy id that sealed. The seal leader serves any copy that
  does not hold the sealed promise, so a wiped follower can catch up under
  its new id and acknowledge `N`.
- The control plane giving up a seal once the leader's lease has lapsed and
  sealing again with the copy furthest ahead in a majority (`Failover`). A
  wiped copy does not answer that fence: as
  [the replication design](../replication-design.md) has it for elections,
  it does not vote until it is re-admitted, which the model never does.
- Copies whose log has a tail not yet on disk (`MayUnsynced`). Any of them
  can lose it to a power cut, once per behaviour, at any point before it
  starts its member: a follower after it acknowledged `N`, the seal leader
  after it reported, a broker between its vote floor and its member mark.
  A seal leader that loses power before it reports gives up the seal.
  Every copy's log is fsync on commit, which the switch requires of every
  copy and not only the seal leader, so a record the hybrid acknowledged
  is on disk on a majority. A follower writes `N` to
  disk before it acknowledges and the leader before it reports.
- A Raft member moving its purged id past `N` (`MaxPurges`).
- A follower's record differing only in its producer tag (`MayDifferTag`),
  and its dead-letter and group-cursor logs lacking the leader's state
  (`MayDifferSide`).

A broker starts its member in two steps: the log, purged id and vote
floor, then the member mark. A crash between them is reachable, and the
broker starts again from the record.

New checks: `HybridAcksInBase` (once the switch is recorded, every record
the hybrid acknowledged from `S` up is in the base, by content, below `N`;
on a log that is fsync on commit, which is why the switch refuses a
`Periodic` one),
`LeaderAcksInBase` (the same for `Leader` acknowledgements while the writer
is the seal leader), `NoAckAfterHandOver` (no `Leader` acknowledgement once
the shard is handed to another copy or to Raft), `SideComplete` (a Raft
leader holds the side logs) and `NeverReadsBelowBase` (a recorded voter's
purged id is at `N`). One knob each drops a rule: `ClaimBeforeQuiesce`,
`LeaseAtEntryOnly`, `ResealSameGen`, `CopyFromAny`, `DigestSkipsTag`,
`DigestSkipsSide`, `NoVoteFloor`, `ReopenOnTimeout`, `BallotIgnoresSeal`,
`MarkFirst`, `WipedVotesInFailover` (a wiped copy answers the failover's
fence), `SealPeriodic` (the switch seals a `Periodic` log) and
`AckBeforeSync` (a follower acknowledges `N`, and the leader reports,
before `N` is on disk).

Liveness: `SwitchEnds` says a switch that started ends with the control
plane's record and every copy's member started. Its configuration sets
`MaxCampaigns = 0`, so it says nothing about electing a leader or a learner
catching up afterwards. `FairSpec` gives weak
fairness to the switch's own steps and none to faults, failovers, reseals
or Raft, so it holds only where no fault needs the control plane to step
in (`FelixRaftSwitchEnds.cfg`). These states stay stuck in the model, and
the design accepts them:

- The seal leader wiped, or out of power, before it reports. Its seal
  never reports, and only a control-plane failover, which waits for its
  lease, ends it (`FelixRaftSwitchEndsLeaderWiped.cfg`).
- No majority passes the digest. The design reopens the shard and
  rebuilds the copies that differ; the model's reseal does not rebuild.
- A recorded voter wiped after it acknowledged. The switch ends, but the
  voters left may be too few to elect, and the group needs a re-form
  (`FelixRaftSwitchWiped.cfg`).

The model's term is the record's generation field. In the code a Raft term
is one less (`raft_log`: generation = term + 1), so the base's term `G`
here is Raft term `G - 1`, and the vote `Start` stores at `G` is the vote
at Raft term `G - 1` that the design calls the floor.

Abstracted: storage is durable at once except the tails under
`MayUnsynced` (`FelixRaft.tla` covers the adapter's fsync rules once a
member has started), a message is one atomic step, and the hybrid before
the seal is the initial choice. Reseal and failover are one step each, and
one write is in flight at the seal. The digest and `S` travel beside the
seal; in the code they are in the record at `N`, which a follower appends
as the leader sent it. That record names its generation in its payload,
so two seals' records never compare equal. The control plane's copy of
the records below `N` is history for the checks; it records only the base
and the voters. The promotion adds one
voter in one step. Records below `S` are outside the check, as the design
says. Cache shards, whose digest is over live state, are not modelled yet.

### Raft leader leases

`FelixRaftLease.tla` models the lease that lets a `Leader` write be
acknowledged on local durability, as
[Per-shard Raft](../per-shard-raft.md) ("Acknowledging a write") and
[The replication engine interface](../replication-engine.md) (Decisions, 5)
decide it. Its configurations gate the pull request that turns on
`admit_local_ack`. The ones with a restart pass on the node layer's vote
hold (issue #2307, under "A restarted follower" below), which is built in
`raft/group.rs`.
`FelixRaftLeaseRestartRenews` passes on openraft's own start-time renewal,
but only if `save_vote` is durable when it returns, which waits on the Raft
engine. The
module has two parts. The first is the lease the first
version ships. The second, the `FelixRaftLeaseStore*` configurations, is the
later design in "Leases that survive sleep" and is not in the first version.

**Time.** Real time moves in ticks, and in each tick every broker's clock
gains between `RateLo` and `RateHi` units, chosen again at every tick. A
broker only reads its own clock, and only to ask how long ago something
happened, so the model keeps ages instead of clock readings. An age stops
growing once no rule can tell it from an older one, which makes the state
space finite without a bound on how long a run lasts. The inequality the
config must satisfy is `Lease * DriftHi <= ElectionTimeout * DriftLo`, the
integer form of `lease * (1 + p) / (1 - p) <= election_timeout_max`.

**The first version's lease.** A leader's append or heartbeat is in flight,
so its hand-off time, the time the follower takes it and the time the answer
returns all differ. The lease runs from the hand-off time of the newest
message a majority has answered (openraft's `last_quorum_acked`). A follower
refuses to vote, and does not campaign, for the election timeout from the
moment it took a leader's message. A write is acknowledged on local
durability while the lease check passes and otherwise waits for commit, which
is what a `Quorum` write does. A failed check changes no role. The subscriber
is given records up to the commit index.

Checked:

- `LeaseExclusive`: no two brokers pass the lease check at one real time.
- `NoAckBehindNewLeader`: no write is acknowledged on local durability once a
  leader of a higher term has been elected. This is the edge of the `Leader`
  loss window: a record acknowledged this way can be lost only to a failover
  that starts after the acknowledgement.
- `AckedSurvive`, `StateMachineSafety`, `OneLeaderPerTerm`, and
  `DeliveredNeverReplaced`: what the subscriber was given is what every
  broker has committed at that offset.

**A restarted follower.** The refusal window lives in memory, so a follower
that answers the leader, restarts and is then asked for a vote must not
grant it at once. `FelixRaftLeaseRestartForgets.cfg` has no rule for that
and shows the old leader still passing the lease check when the new one is
elected. The design's hold on a restarted member stops it campaigning, and
the model keeps that hold; it does not stop it granting a vote to a broker
that never heard the leader. Two rules close it, and the model checks each
alone:

- The node layer's vote hold (issue #2307): a restarted broker refuses votes
  for one election timeout from its start, whatever vote it stored (the
  code holds no member without a stored vote: it has taken no message).
  `FelixRaftLeaseRestart.cfg` passes on it. The design page has this rule,
  and `Group::open` and `Group::dispatch` (`raft/group.rs`) build it, with
  the two exemptions the `FelixRaftLeaseRestore*` configurations check.
- openraft 0.10.0's renewal (`RestartRenewsFollowed`): `Engine::startup`
  renews the window for one election timeout when the stored vote is
  committed and another broker's, which is the vote of a follower that took
  its leader's message. A vote given to a candidate gets no window, and a
  restarted leader's own vote is demoted with none.
  `FelixRaftLeaseRestartRenews.cfg` passes on it with the hold off. The
  members a lease counts on have all taken the leader's message, so the
  votes that get no window are not ones the lease rests on.

The design does not rest the lease on the engine's rule staying as it is,
so the lease rests on the vote hold. Both configurations have one restart
and two terms.

**Skipping the hold for a restored leader (pull request 2445).** openraft
restores a member as leader at a start when its stored vote is its own and
committed. Such a member took no later leader's message, so it promised
nobody, and its own lease died with the process; the other voters still keep
their window and their hold. The model keeps that on disk as `led`, and
`RestoreOwnLead` lets such a member, or the only voter, campaign without the
hold. It lifts only the campaign side: `MayGrant` still has the member grant
no candidate but the one its stored vote names, itself, until the hold ends. It campaigns in a new term rather than resuming the old one, which
gives it no more than a resumed leader has: no lease until a quorum answers
again. `FelixRaftLeaseRestoreLed.cfg` passes with three terms and one write,
and `FelixRaftLeaseReachRestoreLed.cfg` shows the skip is taken.
`FelixRaftLeaseRestoreAnyVote.cfg`, which also skips the hold for a vote
given to another broker, fails: a follower that answered the leader just
before it stopped campaigns at once and a voter outside the leader's window
elects it.

When a quorum restarts together, the holds also drop the old leader's vote
request. A broker inside its hold may grant the candidate its stored vote
names (`HoldExemptsNamed`), since it promised that candidate already.
The model grants inside the hold only to the leader of the broker's current
term. openraft stores one vote, and a vote grant, adopting a higher vote and
an accepted append all replace it, so the stored vote can name a candidate
that never led: a leads term 1, adopts c's term 2 vote and restarts, and its
disk holds term 2, c, uncommitted. The rule Felix implements needs only the
vote record: grant c inside the hold if and only if the stored vote is
committed and names c, and an uncommitted vote exempts nobody. A committed
vote names the leader of its term, so this grants a strict subset of what
the model allows. The leader's own fast path (`RestoreOwnLead`) is the same
test with the broker itself: committed and naming itself.
`FelixRaftLeaseRestoreNamed.cfg` passes with the rule and two restarts (two
of the three brokers), and `FelixRaftLeaseReachHeldGrant.cfg` shows a held
broker granting. `FelixRaftLeaseRestoreNamedAny.cfg`, where the stored vote
exempts any candidate, fails. `FelixRaftLeaseRestoreTransferStepDown.cfg`
runs both fast paths with a transfer and a step-down: a leader that
authorized a transfer restarts with its own vote and campaigns at once.
`FelixRaftLeaseRestoreStepDown.cfg` does the same after a void, which needs
a third term. Both leave out the write, and the first has two terms and the
second no transfer, so each finishes in CI; with all of them the run does
not finish in 40 minutes. Both also set `ElectionTimeoutMin` to 1 where
`FelixRaftLeaseTransferStepDown.cfg` has 0, so a stepped-down leader that
campaigns in the same tick is not checked with a restart.

The write and the third term come back under a view (issue #2471).
`RestartView` has TLC explore once the states that differ only in what no
step and no check can tell apart: an answer no newer than the one its leader
already has, a `TransferLeader` to a broker already past its term, Felix's
view of the role while the check refuses on it, and `votedFor`, which these
configurations do not read. The comment on `RestartView` argues each one.
`FelixRaftLeaseRestoreTransferStepDownWrite.cfg` adds one write to the
two-term configuration, and `FelixRaftLeaseRestoreTransferThreeTerms.cfg`
the third term to the one with no write.
`FelixRaftLeaseReachRestoreTransferThreeTerms.cfg` shows the case the third
term is for: a transfer's target wins the second term, then leads a third
with a voter in that term inside its hold, after a held voter granted a
vote, while the leader that started the transfer still leads the first.
With both, in
`FelixRaftLeaseRestoreTransferThreeTermsWrite.cfg`, the run passes but takes
90 minutes on 16 cores. By its siblings' times that is about ten hours on a
CI runner, past the nightly job's six, so it is not registered and nothing
in CI checks it.
`FelixRaftLeaseReachRestoreTransferThreeTermsWrite.cfg`, which stops at the
first state where that third-term leader has acknowledged the write under
its lease, is registered.

**Late metrics, step-down, transfer and suspend (issue #2249).** Felix reads
openraft's role and `last_quorum_acked` from metrics, which arrive late
(`RoleSync` off: Felix's check runs on the term and age it last saw). Three
paths let a new leader be elected inside the old leader's window, and the
model has each:

- A leader that takes an append's answer naming a candidate's higher term
  adopts that vote (openraft's `HigherVote`). The vote is not committed, so
  it grants the candidate at once, and the candidate wins with it while
  Felix's late view of the old leader still passes, however short the lease.
  Later the stepped-down leader campaigns and the followers it led grant it
  inside their window (`from_leased_leader`). The node layer voids every
  term below the one a message names, before openraft sees it.
  `FelixRaftLeaseStepDown.cfg` passes with the void and `ElectionTimeoutMin`
  below the lease, so the void does the work, not a bound on the lease.
  `FelixRaftLeaseStepDownWrite.cfg` adds a write with `ElectionTimeoutMin`
  = 0.
  `FelixRaftLeaseStepDownNoVoid.cfg` fails without it.
  `FelixRaftLeaseStepDownSync.cfg` passes without it when the role is read
  when the check runs, the fix the design does not take.
- A transfer stops heartbeats, clears the window of every follower that takes
  the `TransferLeader` message, and lets the target's voters grant inside it.
  A transfer that does not finish makes the leader step down and campaign.
  Felix voids its lease for the term before the message leaves.
  openraft's target campaigns the moment it takes the message, so a target
  that first follows a leader of a later term no longer campaigns for the
  old transfer.
  `FelixRaftLeaseTransfer.cfg` passes; with no void
  (`FelixRaftLeaseTransferKeepsLease.cfg`) or the void as a later step
  (`FelixRaftLeaseTransferVoidLate.cfg`) it fails.
- A suspended broker's monotonic clock stops while real time runs. Felix
  compares it with boottime inside the check and refuses local acks for one
  more lease. `FelixRaftLeaseSuspend.cfg` passes, and
  `FelixRaftLeaseSuspendRoleLate.cfg` passes with the role read late. With
  no wake check (`FelixRaftLeaseSuspendUnchecked.cfg`) it fails. That twin
  is also a VM pause, which stops both clocks, and a platform with no clock
  that counts suspended time: the design states both as assumptions. With
  the jump seen by a background watch after the wake
  (`FelixRaftLeaseSuspendLateCheck.cfg`) it fails too.

The void only grows. A broker that voided term 1 for a transfer can be
elected again in term 2 and then vote in term 3; a void kept as one term and
compared by equality lets the vote's void of term 2 lift the transfer's void
of term 1, and Felix's late view of term 1 passes beside the term 3 leader
(`FelixRaftLeaseTransferVoidEquality.cfg`). `FelixRaftLeaseTransferThreeTerms.cfg`
passes with the void kept as the highest term voided.

Each path has a configuration at lease 2, where the lease spans ticks. The
ones that add a write, a third term, both paths at once or drift use a lease
of 1 so they finish. The void refuses whole terms, so what it does does not
depend on how long the lease is.

Only messages openraft accepts raise the void: append and snapshot requests,
answers naming a higher vote, and votes it grants, where the void is taken
on the outgoing answer before it leaves. A vote request openraft refuses
changes nothing in openraft, so no new leader can use it, and the model has
no void for it. Voiding on it would let one partitioned candidate take local
acks from a stable leader for the rest of its term. The cost of a void that
does happen is the rest of that term:
`FelixRaftLeaseReachLeaseAfterVoid.cfg` shows the same broker passing the
check again once it is elected in a later term.

For the implementation:

- The void is one number per group, in memory, that only grows.
  `admit_local_ack` (`raft/engine.rs`) refuses every term at or below it. A
  restart starts with no lease, so it need not be kept.
- The network adapter raises it before openraft sees the message, on the
  messages above. `Group::transfer` raises it to its own term before the
  send.
- A granted pre-vote changes no vote and must not void. Felix refuses
  snapshots before openraft sees them (`raft/group.rs`), so openraft accepts
  none today; voiding on one anyway is safe.
- The wake check compares the monotonic clock with boottime inside
  `admit_local_ack`, not in a background task.
- The config refuses a lease unless
  `lease * (1 + p) / (1 - p) <= election_timeout_max` (`raft/runtime.rs`).

**Store-liveness leases (later design).** The group sends nothing of its own.
Each pair of brokers exchanges liveness heartbeats. A broker gives a peer's
store support for an epoch until an expiry on its own clock, keeps that on
disk, and withdraws only after the expiry. Withdrawing raises the epoch it
will accept, so withdrawn support never returns at the same epoch. A store's
epoch rises at every start, and when a peer reports it withdrew. A voter that
elects a leader whose store it supports records that epoch on disk and
refuses to vote for anyone else until it has withdrawn. The leader's lease
holds while a majority has recorded its current epoch and has answered a
liveness heartbeat handed off less than a lease ago. A broker whose disk has
stalled sends no liveness heartbeats and grants none. The same
`LeaseExclusive` is checked, and `StalledLeaseLapses`: a broker whose disk
has been stalled for a lease does not pass the check. A stalled broker that
kept asking would lose no record, since it cannot write, but it would keep
the lease and block the failover.

One rule here is not in the design page: the expiry is read on a clock that survives a restart. Two are in the page and not built. A
vote for another broker waits for the withdrawal, not just the expiry, and a
withdrawal raises the epoch. Without the second
(`FelixRaftLeaseStoreResupport.cfg`) a follower withdraws, votes, then
supports the old leader at the same epoch again and its lease comes back. The expiry is kept on
disk, so the implementation has to read it on a clock that keeps running
across a restart, or wait out a full support period after one.

**Abstracted.** Storage (log, term and vote survive a restart whole;
`FelixRaft.tla` has the fsync rules). Elections are one atomic step over a
majority, since vote messages in flight could only make an election later. An
append carries the leader's whole log. In the later design a liveness
heartbeat is taken the moment it is handed off, the earliest its support can
start, and only its answer is in flight. The heartbeat batch window and the
tick interval are not separate steps: the window sits between the hand-off,
where the stamp is taken, and the send, so it is part of a message delay that
has no upper bound in the model, and a timeout noticed at the next tick is a
vote or campaign taken later than allowed. Neither can break a check. The
lease check must read the clock when it runs; a check that used a value
cached at the last tick would add the tick to the lease. No blank entries,
membership changes, snapshots or pre-vote. A campaign that does not win is
not a step; `StepDown` stands for the leader learning of its higher term.

### Raft sleep and wake

Sleep and wake are deferred to v0.9.0, with the store liveness they rest on
(decided in issue #2167). Nothing in this section gates 0.8. The configurations stay
registered so the design keeps its checks until it is built. The design page
keeps sleep under "Deferred: sleep and wake", and its table "Rules the model found" now
states the two rules of issue #2310, with three
more the model does not have yet.

`FelixRaftSleep.tla` models one Raft group whose members can be asleep, as
[Per-shard Raft](../per-shard-raft.md) describes ("Store liveness", "Sleep and wake"). A member that is asleep gets no ticks: it starts no
election, and a sleeping leader sends no heartbeat. Votes, appends and commits still work
on any message, and a Raft message wakes the member it reaches.

The model has the sleep handshake (the request names vote, last log id and commit index,
followers sleep first, the leader last), every wake path (a write, a Raft message, a
liveness change, the audit timer), the ask a follower sends before it campaigns, the hold
on a restarted member, and store liveness with false alarms and missed failures.

Time is abstract. A timeout is a step that is enabled only when the event that would have
beaten it cannot happen. For example, a hold ends only while no live leader exists that
would have answered. That is an assumption about timing, not a result, and it decides what
`NoNeedlessDeposal` can show (below).

Liveness is checked on states where nothing more can happen (`QuiescentLed`,
`QuiescentLevel`), as `FelixRaft.tla` does. Every budget is bounded, so every behaviour
ends, and `FelixRaftSleepEnds` checks that as a temporal property. This keeps the main
checks invariants, which run with the symmetry set.

What is checked:

- The safety checks of `FelixRaft.tla`, with members falling asleep at any moment with no
  handshake (`MaxDozes`). Safety does not rest on the handshake.
- `QuiescentLed`: with a majority alive the group ends with a live leader.
- `QuiescentLevel`: under that leader every write is committed and every live member has it.
- `AsleepIsLevel`: if every live member is asleep, they share last log id and commit index.
- `NoNeedlessDeposal`: unless a leader's broker died or restarted, no election is won and
  the first leader never stops leading. A leader that steps down for a campaign that never
  wins counts as deposed. A violation costs availability, not safety.

What `NoNeedlessDeposal` does not test. Under the timing assumption a held or awake
follower cannot campaign while a live leader it accepts can still answer. So
`FelixRaftSleepFalseAlarm.cfg` and `FelixRaftSleepRestart.cfg` show that the rules leave
no other path to a deposal. They do not show that the hold is long enough, or that one
election timeout covers the ask and the heartbeat that answers it. Two faults on the wake
path are modelled and each deposes a healthy leader: a lost ask
(`FelixRaftSleepAskLost.cfg`, the design as written, issue #2320) and a hold shorter than
the ask's round trip (`FelixRaftSleepHoldTooShort.cfg`). A lost wake heartbeat is not
modelled: with no clock it cannot be told from a late one, and the woken leader's next
heartbeat follows it.

Knobs, each dropping one rule: `NoLivenessWake`, `NoAudit`, `AcceptUnchecked`,
`CampaignOnWake`, `LeaderSleepsFirst`, `RestartNoHold`, `HoldTooShort`. Two more drop rules
that are in the design page but not built, and the model needs: `HeartbeatKeepsProposal` (a
heartbeat during the handshake does not close the proposal) and `SleepUnsupported` (a
follower accepts a sleep request from a leader whose broker it does not support). Issue
#2310 has both. Every passing configuration with a handshake runs with both rules on, and
its row and header say so.

A third gap has no rule yet. The design leaves out of the handshake a member whose broker
store liveness says is down. When that alarm is false the member is healthy and awake: it
hears nothing from the sleeping leader and deposes it
(`FelixRaftSleepFalseAlarmFollower.cfg`), or it accepts an older sleep request and the
whole group sleeps with it behind (`FelixRaftSleepFalseAlarmFollowerBehind.cfg`). Both are
the design as written and are pinned as expected violations (issue #2310). The passing
configurations only raise false alarms about a leader's broker.

Two twins show less than the others. `FelixRaftSleepAcceptUnchecked.cfg` violates
`AsleepIsLevel`, which restates the rule it drops: the model has no lasting harm for it
that does not also need the third gap. `FelixRaftSleepLeaderSleepsFirst.cfg` reaches a
needless deposal, not a member left behind for good. All the harms in this module are
availability: the safety checks pass with members asleep in any state.

The second design on issue #2239 closes the third gap with five rules, each a knob:
`PreVote`, `VoteHold` (a vote or pre-vote that wakes a member is dropped and the member
holds), `LeftOutAsked` (the request also goes to a left-out member), `RefusalWakes` (a
refused request wakes the leader) and `AuditAsks` (a follower woken by its audit asks
first). `LeaseLapses` makes the first write after a wake wait for a heartbeat round, and
`MaxTtlWakes` lets a cache group's expiry timer wake its leader, which proposes the
cache model's conditional delete of the version the timer saw (`ExpiryKeepsNewer`). The `FelixRaftSleepWake`
family runs with all of them on. Dropping pre-vote or the hold, or counting a dropped
pre-vote as granted, deposes a healthy leader. Dropping `LeftOutAsked`, `RefusalWakes` or
`AuditAsks` does not: the hold alone keeps the leader, and those three only save a
pre-vote round or catch a member up sooner. Their configurations are registered as
passing to record that.

Not modelled: storage (an append is durable), snapshots, membership changes, read rounds,
ranked starts and the per-tick election cap. Messages are atomic steps except the sleep
request. Only a leader's broker dies, and a disk stall counts as a death.

### Raft cache state machine

`FelixRaftCache.tla` models a cache shard's Raft group as the second design on issue #2238
has it: one log of cache writes, deletes and counter adds that every member applies to a
projection, with each member snapshotting that projection on its own. That snapshot is the
only compaction. The leader proposes no copy or checkpoint entries, so the first design's
`CopyUnchecked` and `CheckpointUnchecked` twins and its `CompactionInvisible` check are
retired: the entries they guarded do not exist. Raft itself is abstracted to one committed
sequence, which `FelixRaft.tla` already checks, with a new leader that keeps a prefix of
the old leader's uncommitted tail and appends a blank entry.

The rules and their checks:

- Apply is deterministic and never reads a clock (`MembersAgree`, `ProjectionIsFold`).
- The projection holds the log's time, the stamp of the last stamped entry applied, and the
  snapshot carries it. The leader stamps no earlier than the last stamped entry in its log,
  the inherited tail included and blank entries skipped, or its snapshot's time when its
  log holds none (`StampsMonotone`). A leader that installed a snapshot therefore stamps
  from the snapshot, not from its clock.
- Every write carries a request id, and the projection keeps each applied id with its
  answer. A retry changes nothing (`AppliedOnce`, `SumExact`) and gets the first answer
  (`AnswersKept`).
- Expiry is a delete the leader proposes for the version it saw expire. It removes only
  that version (`ExpiryRemovesItsVersion`), so a write is never removed by the expiry of an
  older version.
- A read waits until the leader applied its commit index (`ReadsFresh`) and evaluates
  expiry at the leader's read time, the later of its clock and the log's time. When that
  finds a key expired that the log's time does not, the leader commits the conditional
  delete first and answers after applying it. So an idle group never reads an expired key
  as present (`ReadsNotStale`), and an "absent" is always in the log, where a later leader
  with a slower clock cannot contradict it (`OneClock`). The two simpler rules both fail:
  answering from the leader's clock alone breaks `OneClock`, and answering at the log's
  time alone breaks `ReadsNotStale`.
- An expired record is absent to every write, judged at the entry's stamp: a put-if-absent
  takes the key, a delete answers "absent", a write that names a version finds none. So
  after a read answered "absent", no write finds the key present until something writes it
  (`OneClock`). It also lets a snapshot hold live records only (`SnapshotDropsExpired`): a
  member that restored one and a member that replayed the log hold different records and
  give the same answers (`AnswersKept`, and `MembersAgree` over what a request can
  observe). A delete that removes an expired record breaks both: `OneClock` on its own,
  `AnswersKept` once a snapshot dropped the record.
- A put or a delete may name a version. It applies only to that version, unexpired
  (`CondExact`).
- Purge goes up to the member's snapshot and no further (`LiveReadable`).
- An entry holds one or more writes (`MaxBatch`), and a write's version is its offset: the
  entry's base offset plus its place, whether the write applies or is refused. A blank
  still takes one offset, since a cache shard's log never holds the offset-rule marker.
  Members apply and snapshot whole entries (`AppliesWholeEntries`), and the version a key
  holds names the put that wrote it (`VersionNamesItsWrite`), so a watch resuming there or
  a conditional write naming it means that write. Giving a refused write's offset to the
  next one, or one version to a whole batch, breaks it.
- The table of applied ids is trimmed by entries, never by a member on its own. Each write
  carries its producer's floor, the lowest sequence the producer has no answer for, and
  applying it drops the answers below that floor. A retry below the floor answers
  "forgotten" and is not applied, which only happens to a request the producer already has
  an answer for (`ForgetsOnlyDone`). A retry at or above it gets its first answer
  (`RetriesKeepAnswers`). The snapshot holds the floor with the kept answers
  (`MembersAgree`). A retire entry drops a finished producer's answers and keeps its floor,
  raised past its last sequence: a copy of a request held in a queue or on the network can
  still commit after the retire, and with the floor gone it would be applied again
  (`AppliedOnce`). So a retired producer costs one floor in the table, not zero.

Each twin drops one rule and breaks one check; the module header lists them.

The bounds are small on purpose. Each configuration has one read (`MaxReads`) and at most
one expiry delete (`MaxExpiries`), and two or three proposals. One read is enough for
every read check, which compares a single read with the log before or after it; no check
relates two reads. One expiry delete covers the delete racing a write and a read waiting
for it. Two expiries of two versions of the key are not explored.

Not modelled: more than one producer (the floor is per producer, so producers do not
interact), a producer id used again after its retire, membership entries (they are
stampless like the blank entry), more than one key, and the log side of install and
purge (`FelixRaft.tla`'s snapshot configurations).

Two trim cases are not modelled either:

- A producer that restarts under the same id at a lower sequence, with no retire. A new
  write below the old floor answers "forgotten" and is never applied. `ForgetsOnlyDone`
  cannot see this, because the model has one producer whose sequences are its request
  ids. The producer has to retire, or take a new id, before it starts its sequence again.
- A retry that sends a floor recomputed since the first copy. The model keeps the first
  floor. This is safe by inspection: a retry that finds its answer in the table is a
  dedup hit, and a dedup hit never raises the floor.

### Idempotent batches on a Raft shard

`FelixRaftBatch.tla` models an idempotent batch of several records on a Raft
stream shard (#2524), which a Raft shard takes. The configurations cite no
tests; the code's tests are in `crates/server/felix-replication/src/raft/tests/idempotent.rs`.

Most of this section describes pieces, which builds before batch entries
wrote. Since #3359 step 8 every batch is one entry: the ASSUME
(`WholeFrom = 1`) rules pieces out, a batch cannot be cut, and the knobs for
cuts (`TermBoundBatch`, `ResendFinishes`, `AtPurge`) change nothing. The
configurations check whole-batch dedupe: `FelixRaftBatchWhole.cfg` and
`FelixRaftBatchWholeTrim.cfg` pass, and the twins for `InstallKeepsTable`,
`TableAtAppend`, `HeldAfterCommit` and `SaveKeepsTable` fail.

An idempotent batch carries a producer id and a sequence number, and the shard
must store each of its records once however often the producer sends it. On
Raft every record is its own log entry, so a batch can be cut: some of its
entries commit and the rest do not. The model asks what a re-send must do
then.

What is modelled:

- Each entry of a batch carries a piece mark with the batch's full identity:
  producer, sequence, the record's position in the batch, and the batch's
  length.
- A batch is one message bound to the leader's term. The term and the lease
  are checked once, so the leader appends every piece or none, at consecutive
  indexes.
- The commit is not atomic. A change of leader hands the new leader a prefix
  of the old leader's uncommitted entries and drops the rest, and the new
  leader's blank entry follows. A batch with only its first pieces kept is a
  cut batch.
- A batch is acknowledged when every piece its message carried has committed
  under the leader that took it. Otherwise the producer sends it again, at
  any time, also while its first send is still in flight. A producer starts
  its next batch only after the one before is acknowledged.
- The producer table is a function of a member's table snapshot and the log
  it retains. The leader's includes its uncommitted entries: its own appends
  and the ones it took over at a change of leader. Per producer it holds the
  highest sequence seen, how many of its pieces are held, and its length.
  Pieces only land in order, so a piece at position j means positions 0 to j
  are held. That is why the count can be read from any suffix of the log.
- The leader places a send by its table: answered as held when every piece
  is and the committed log has them all, finished from the first missing
  position when the batch is cut, written whole when no piece is held, and
  refused when the table cannot say. Placing and appending are one step:
  the leader takes one producer's sends in turn and holds the turn until
  the pieces are appended, so two sends of one batch are never both placed
  as new.
- A purge writes the table as of the new base into the table snapshot. A
  snapshot install gives a member another member's base and table snapshot.
  So a member can lead with none of a cut batch's held pieces in its log.

What it promises:

- `BatchExactlyOnce`: no (producer, sequence, position) is in the committed
  log twice, and an acknowledged batch has every position in it.
- `BatchInOrder`: a producer's records are in the log in sequence and
  position order, and a batch starts only after the one before it is whole.
- `ProducerPlaceAgrees`: every member places a batch the way the whole log
  does, or refuses it. Two members never place one re-send differently,
  whatever each has purged or installed.

`AtPurge` is what a purge does with a batch that is cut at the new base, and
two choices are safe. `"refuse"` keeps the sequence and drops the count: the
member refuses the re-send, and a member that still holds the pieces finishes
it. `"keep"` keeps the count too, so any member can finish it. The design uses `"refuse"`, with
the expired-sequence error. The model shows both are safe and does not weigh
them: it has no record payloads, so it cannot say whether a member without
the held records can tell that a re-send repeats the same batch. Nor does it
follow a producer past that error. A refused producer keeps re-sending the
same sequence and never starts the next one, so what a producer may do after
giving a sequence up is not checked.

Each knob drops one rule, and each twin fails:

- `TermBoundBatch = FALSE`: each record is its own message with its own term
  and lease check (#2472; the code now takes the term-bound shape, and FALSE stays as the counterexample twin). A lease that lapses and comes back inside the batch
  refuses some records and takes others. A batch of three lands its first and
  last records, the table counts it whole by its last position, and the
  re-send is acknowledged with the middle record missing. No change of leader
  is needed. The count is read from the highest position, which is only
  right when pieces land in order, and one message per batch is what keeps
  them in order.
- `ResendFinishes = FALSE`: the re-send of a cut batch is written whole
  (#2516). The held prefix is in the log twice, and out of order.
- `AtPurge = "forget"`: a purge past a cut batch drops it from the table
  snapshot. That member, or one that installs its snapshot, takes the re-send
  as a new batch and writes the held records again.
- `InstallKeepsTable = FALSE`: a snapshot install gives the member its
  sender's base and not its table snapshot (#2562). The member knows only
  what it holds above the base, so once it leads it takes the re-send of a
  batch cut below the base as new and writes the held records again.
- `TableAtAppend = FALSE`: the leader's table reads committed entries only. A
  send that arrives while the first is in flight is placed as new too. So is
  a re-send that reaches a new leader before the pieces it took over commit.
  Either way the records are in the log twice.
- `HeldAfterCommit = FALSE`: a send is answered as held as soon as the
  leader's log has every piece. The batch is acknowledged before it commits,
  and a change of leader can still drop it.

Abstracted: elections, replication and followers' uncommitted tails
(`FelixRaft.tla` has them; here a change of leader is one step), the lease
itself, record payloads and producers that expire. A restart with a torn
tail is not modelled either. It leaves a prefix with no blank entry after it,
and the table here needs no marker to see a cut, so the model says nothing
about how the code recognises one. Every member holds the committed log up
to its tail. Readers see the records of a cut batch
before it is finished.

A new leader in the model places sends as soon as it leads. The code serves a
term only once every earlier entry is applied (`raft/deliver.rs`), so it never
places a send over a tail it took over. The model allows more than the code,
so its passes still hold for the code. A re-send placed over a tail the new
leader took over is behaviour only the model has.

What the code does to match the model. The model's producer table is the
code's, on a Raft log:

1. Every entry of a batch names the batch: producer, sequence, position and
   length. The first record is `RecordMark::Opens` and the rest are
   `RecordMark::Piece` (`log.rs`).
2. A leader's blank entry, or any other record, does not abandon a cut batch:
   `ProducerState` keeps it as a cut batch (`disk_log/producers.rs`).
3. The table keeps an unfinished batch per producer, not one per shard. The
   cut batches are capped at `MAX_CUTS`; past the cap the oldest becomes a
   forgotten entry, which the model, with two producers, never reaches.
4. A purge keeps a cut batch or refuses its re-send, never drops it (the
   `"refuse"` choice of `AtPurge`). A cut batch whose records are all purged
   is kept as a forgotten entry in `producers.forgotten`, so its re-send,
   sequence 0 included, is refused with `sequence_expired`.

### Reads and sessions on a Raft shard

`FelixRaftReads.tla` and `FelixRaftSessions.tla` extend `FelixRaft.tla` with
the client-facing properties of a shard (#2266): a `Quorum` read is never stale (`NoStaleRead`), a
group commit is never answered by a coordinator a newer one replaced
(`NoStaleGroupCommit`), and nothing delivered is taken back
(`NoLostDelivery`). The fence round and the lease are replaced by openraft's
read index. Each spec's header maps its steps to the code, file and line.

What is abstracted:

- The read is one read in flight, and its value is the set of records the
  broker applied. The answered bound is read when the read begins, before the
  round, where the code reads it after: a smaller bound, so the check is at
  least as strict.
- Both state reads always run the round. The lease read, which skips it, is
  reached only before a read that could start below a head trim, and
  `FelixRaftLease.tla` checks it.
- Written-majority answers are checked without crashes and in one term; with
  two terms the state space passed 83M distinct states without finishing. What a crash does to
  an unsynced majority is `FelixRaftWritten.tla`'s question.
- A group commit is a record entry. What it does to group state is
  `FelixRaftGroups.tla`'s question; this model asks only when it is answered.

### Consumer groups on a Raft shard

`FelixRaftGroups.tla` models a consumer group on a Raft stream shard (#2446).
`FelixRaftGroups.cfg` cites the unit test that an ack above a gap survives a
change of leader; most of the other configurations cite no tests.

On the hybrid a group's state lives in two side logs beside the shard log, and
replication ships them. On Raft the group writes are entries in the stream's
own Raft log instead, and every member folds the committed ones, in order, into
the same group table: the cursor, the dead letters and the redriven records.
The leader serves the group from an in-memory tracker of claims and
acknowledgements, hydrated from that table. The model asks what keeps a
tracker's writes from undoing a seek or a delete, and what keeps a tracker in
step with the table.

What is modelled:

- One group over records 1..N. Entries are `advance(to)`, `ack(o)` (a record
  acknowledged above a gap), `dead(o)`,
  `redrive(o)`, `finish(o)` (a redriven record was acknowledged), `seek(to)`,
  `delete`, and the delete of another group in the same shard. The other
  groups appear only through their deletes, because the delete watermark is
  shard-wide.
- An acknowledgement updates the tracker first and proposes after, in any
  order with other proposals. So an advance decided before a seek can land
  after it. A dead letter is appended before the run over it closes, as the
  code writes it before settling.
- An acknowledgement is answered only once every entry it proposed has
  committed and applied: the advance it closed, the finish of a redriven
  record, or the `ack(o)` of a record above a gap. A new leader's tracker
  takes the table's acks above the cursor as settled, like its dead letters
  there.
- A live group has a creation token: the term and index of the seek that
  created or last reset it, or, for a group its first acknowledgement or dead
  letter created, the term its tracker was made in and the index it hydrated
  at. The term keeps a seek dropped at a change of leader apart from a later
  seek at the same index. Every tracker-driven entry carries the creation
  token of the group its tracker serves.
- The shard keeps the index of its latest delete of any group, and nothing
  per deleted name. Apply drops an entry whose creation token differs from the
  live group's, or that names an absent group with a token index below the
  latest delete. Within that the cursor only moves forward. Deleting one group
  leaves the other groups' trackers serving.
- That watermark also drops the entries of a group with nothing committed yet
  whose tracker hydrated before another group's delete. So when the leader
  applies a dropped entry that carries its own tracker's token, it drops the
  tracker and the next poll hydrates a fresh one past the delete. Whatever the
  dropped entries settled, a dead letter included, is delivered again. Only
  whether the old tracker handed anything out is kept, for if_new.
- A seek with if_new moves only a group that does not exist, decided by the
  leader from the table and its tracker.
- The leader decides from its applied table only, never from its own
  entries in flight. So a hydrate, a redrive and a seek first wait until the
  leader has applied its own last proposed entry. After a change of leader
  that entry is at or past everything committed before the term, so the wait
  also stands in for the read index.
- A tracker belongs to a term and is dropped at a change of leader. A change
  of leader commits a prefix of the old leader's uncommitted entries, drops
  the rest, and drops every proposal not yet made.
- With `Claims` (docs/group-claims-design.md), a hand-out is a claim with a
  lease that lapses, and the group's setting says how it is held. `leader`
  keeps it in the tracker and writes only an `attempts` entry for a
  redelivery; `durable` writes a `claim` entry for every hand-out. A poll is
  answered once its entries and its incarnation's creation advance have
  applied. A new leader holds every table claim again for a full lease and
  counts each record from the larger of its claim and its attempts entry. A
  record at its attempt bound is dead-lettered instead of handed out. A
  switch holds the group's slot until its `configure` applies, and a switch
  to `durable` first writes the standing claims and the counts of records
  delivered and no longer held. A planned transfer fences
  the group, waits for the polls in flight, writes the standing claims and
  the counts of records delivered and no longer held, and transfers; if the
  fence times out the leader serves as `durable`. A refused poll keeps the
  tracker and gives its attempt back, and a refused ack undoes its settle;
  where refusals are modelled, a client retries an ack the tracker already
  took. An ack of a redriven record not delivered since the redrive is
  refused. A claim or a count never creates a group, and the fold keeps one
  only while its record is in play. A seek or delete answered unsettled
  keeps the tracker until the entry applies, and any seek or delete voids
  claims only when it applies. A delivered record can be acked while it is
  unsettled, so a late ack after a lapse or a leader change is checked too.
- Consumers' claims are a history beside the tracker: per record, in the
  order their leases started. Leases are equally long and run from the
  leader's hand-out, so one record's claims lapse in that order, and a
  restored claim's lease starts at the takeover. Extensions, nacks and
  reclaim are left out: a nack ends a claim early, as a lapse does.

What is checked:

- `NoSkip`: every record between where the group started (or was last seeked
  to) and its cursor is a dead letter, is redriven, or was acknowledged to a
  tracker of this incarnation of the group.
- `RedrivenOwed`: the leader's tracker owes, holds or is finishing every
  redriven record in the table, so a redrive is delivered again.
- `IfNewKeepsServed`: an if_new seek is never placed while the group has
  handed out records in this term.
- `TrackerHeard`: no committed entry carrying the leader's current tracker's
  token was dropped. A tracker never serves on after the table threw its
  writes away, and with `NoSkip` a dropped dead letter is delivered again
  rather than lost.
- `AckedStaysSettled`: no record whose acknowledgement was answered is handed
  out again by a tracker of the same incarnation of the group, in any term.
- `OneHolderPerTerm`: no record is answered to two consumers in one term
  while both claims stand, in either setting.
- `DurableExclusive`: no record is handed out while a claim on it answered
  under `durable` stands, in any term.
- `AttemptsKept`: a record whose latest delivery was a retry is counted at
  least that high by the leader's tracker of the same incarnation, across
  terms and switches.
- `DeliveriesBounded`: since its last seek, redrive or settle, a record is
  delivered at most `MaxAttempts + C` times, `C` being the unplanned changes
  of leader while the committed table lacked its latest count: a first
  delivery under `leader`, never under `durable`.
- `RedriveDelivered`: an ack finishes a redrive only if a poll answered the
  record since the redrive. A claim a new leader restores does not show
  that: the poll that wrote it may have given up after appending it, so the
  leader counts only its own hand-outs (`CountOwnDeliveries`).

Both settings keep every answered ack: no leader hands it out again. Within one term both keep one holder per record.
Across terms only `durable` does: under `leader` a new leader hands out a
record whose claim still stands, and can undercount its attempts by one per
unplanned change while its latest delivery was a first one.

Each broken configuration drops one rule and finds the trace: no creation
token at apply, no delete watermark, the earlier rule that dropped every entry
from a tracker hydrated before any delete, keeping a tracker whose entries were
dropped, if_new checking the table only,
trackers kept across terms, deciding from part of the committed log, deciding
before the leader's own entries are applied, a dead letter proposed in any
order with the advance over it, a redrive that keeps the record in memory
only, and an ack above a gap kept in memory only. With claims: a refused
proposal that drops the tracker, apply leaving a tracker that a seek answered
unsettled has replaced, a durable poll answered before its claim applies, a
leader hydrate counting from attempts entries only, a hand-over that writes
only the standing claims, a switch to `durable` that writes only the
standing claims, a hand-over that writes before the polls in
flight are done, serving as `leader` again after the fence times out, a
refused ack that keeps its settle, a `durable` hydrate that drops a count
of 1, a stale ack that finishes a redrive, and a restored claim counted as
a delivery since the redrive.

A hand-over that writes only the standing claims fails `DeliveriesBounded`
(`FelixRaftGroupsHandOver.cfg`, #3542). A record whose first delivery
lapsed or was nacked before the fence has no claim to write, so the next
leader delivers it as attempt 1 again, and a planned transfer does not
count towards `C`. The design therefore also writes the counts of records
the tracker delivered and no longer holds (`HandOverAttempts`).

Not modelled: the group marks' place in the stream's offsets. The rule that
skipping a mark proposes nothing is what keeps two groups, or an idle group,
from feeding each other entries forever. That is a property of how the log
grows, not of any one state, so a code test holds it instead: an idle group
beside an active one, and the Raft log stops growing. How many reads a re-skip
over many marks costs is a liveness bound and is tested in code too. Also left
out: lease extensions, nacks and reclaim (a lapse stands for each), discard,
snapshots and purge (the table travels in the stream snapshot once Raft logs
are purged).

### Purging a Raft stream shard

`FelixRaftStreamPurge.tla` models how a Raft stream shard frees disk below a
head trim (#2602). Today a head trim on a Raft shard hides records and
deletes nothing: stream shards never purge their Raft log, and every member
refuses a stream snapshot. The model is the design the code is being built
to, behind the `raft_stream_purge` fleet feature, so its configurations cite
no tests.

A purge drops a member's log up to an index. A member whose next entry the
leader has purged can only be sent the leader's snapshot, and a stream
snapshot carries no records. So the questions are where a purge may stop, what
the snapshot must carry, and when a member may install it.

What is modelled:

- An offset is a Raft index. A head trim is an entry `trim(f)`: once a member
  applies it, no record below offset `f` is readable there, and a read below
  it gets the trim's headers. The leader proposes a floor no higher than the
  offset the trim lands at (felix-broker `trim/proposed.rs` allows a floor equal to the
  tail), so the trim entry is never below its own floor.
- A purge to `P` takes two steps. The member writes and fsyncs a stream
  snapshot at `P`, then drops its log up to `P`. A restart can fall between
  them.
- The snapshot holds `P`, the tables (producers, consumer groups, cut batches)
  as of `P`, and the carried floor: the floor and trim headers the member has
  applied, which are above `P`. The tables are built from the previous
  snapshot and the entries the member still holds up to `P`. They are a fold
  of three numbers: records applied, trims that raised the floor, and the
  floor as of the index. Like the real tables, the fold is wrong when an entry
  is applied twice or skipped, and it reads the floor.
- A purge is bounded by the applied entry and by floor - 1. On the leader it
  is also capped at the lowest match of any member, learners included.
- The leader sends a member whose next entry it purged its snapshot. The
  member installs it only if every entry it skips is below the carried floor
  (index <= floor - 1). Otherwise it refuses, as today. It stores the higher
  of its own floor and the carried one, with that floor's headers, so an
  install never lowers the floor it keeps across a restart.
- A restart rolls a member's state back to its snapshot, and it applies its
  log again.
- A re-form starts a new epoch from the copies the operator's command reads
  (`FelixRaftReform.tla` has the command). Copies not read are declared dead.
  The leader is a read voter with the longest log. The voter set does not
  change, so a re-form whose longest read log is a learner's is not taken. The base is the highest
  offset a read copy vouches for, padded to the control plane's offset floor,
  which trails the commit. A copy vouches for its last entry, its purged id,
  and its floor: the trim that named floor `f` sits at offset `f` or above and
  was committed. Every read copy takes the highest floor read, with its
  headers, since the trim that set it may be in no read copy's log, and the
  re-form writes that floor into each copy's snapshot so a restart keeps it.
- A change of leader goes to a voter holding the committed log.

What is checked:

- `NoReadBelowFloor`: a leader serving reads (it has applied every committed
  entry) serves no record below the highest floor any live member ever had
  (a history variable, so a restart that loses a floor cannot hide it).
- `NoAckedLoss`: every member holds every committed record at or above the
  committed floor, up to the end of its log. No purge or install drops one.
- `PurgeBelowFloor`: a member that purged anything purged below its floor.
- `AppliedCoversPurge`: a member's state covers every entry it dropped,
  across restarts.
- `TablesAgree`: every member's tables equal the fold of the log up to its
  applied entry, across purges, installs and restarts.
- `HeadersAgree`: a member with a floor answers reads below it with the
  headers of a trim that named that floor. Any trim naming it passes, and two
  members' headers are not compared.
- `OffsetNeverReused`: a re-form never gives out again a committed offset that
  a copy it read held, or installed a snapshot or a floor for. It is checked
  against a history variable, not against what the re-form reads. A re-form
  that carries a floor into a copy counts as that copy holding it, so a second
  re-form must read it.
- `CatchUpPossible`: a member behind the leader's purge can install the
  leader's snapshot. This is not safety. A member that fails it is stuck, not
  wrong, until a later purge gives it a snapshot it accepts.

The broken configurations, and what each shows:

- A purge bounded by the applied entry only, not by floor - 1, drops a record
  at or above the floor (`FelixRaftStreamPurgePastFloor.cfg`).
- A snapshot taken at the applied entry, as a plain Raft snapshot is, sits
  above the trim and so above floor - 1. A member that installs it anyway
  skips records it was never sent (`FelixRaftStreamPurgeInstallAboveFloor.cfg`).
  With the install rule kept, every member behind the purge refuses it and
  stays stuck. The leader's cap does not save it: a follower purges past a
  slow member and then leads (`FelixRaftStreamPurgeSnapAtApplied.cfg`), and
  without the cap the leader strands the member itself
  (`FelixRaftStreamPurgePastMatch.cfg`). So the snapshot has to be written at
  the purge point, not at the applied entry.
- A snapshot at the purge point that carries the member's current tables
  makes an installing or restarting member apply the entries above the purge
  point twice (`FelixRaftStreamPurgeTablesAtApplied.cfg`).
- A snapshot with a single floor, the carried one, mixes two points: its
  tables are as of `P` but its floor is as of the applied entry. A member that
  restores it applies the trim above `P` again, finds the floor already there,
  and its tables miss that the trim raised it
  (`FelixRaftStreamPurgeFloorAtApplied.cfg`). The tables need their own floor
  as of `P`, and the carried floor is a separate field.
- A snapshot that carries the floor without the trim's headers leaves a member
  that restores it refusing reads below the floor with no headers, where the
  leader returns them (`FelixRaftStreamPurgeNoHeaders.cfg`).
- A purge that drops the log before the snapshot is durable, with a restart in
  between, leaves a member whose snapshot is below entries it no longer holds
  (`FelixRaftStreamPurgeDropFirst.cfg`).
- A re-form that reads a copy's last entry only sees nothing on a copy whose
  log is empty above its purge, which is a copy that just installed a
  snapshot, and gives out offsets that copy purged
  (`FelixRaftStreamPurgeReformEntries.cfg`). One that reads the purged id but
  not the floor gives out again offsets below a floor the copy installed
  (`FelixRaftStreamPurgeReformNoFloor.cfg`).
- A re-form that leaves each copy its own floor lets the new leader serve
  records below a floor another read copy installed
  (`FelixRaftStreamPurgeReformKeepsOwnFloor.cfg`). The copy that installed is
  a learner there: with three voters, the quorum that committed the trim
  always leaves a read copy that holds it.
- A re-form that raises the floor in memory but not in the snapshot loses it
  at the next restart, and the copy serves below it
  (`FelixRaftStreamPurgeReformFloorNotStored.cfg`).
- A second re-form that does not read the floor the first carried into a copy
  gives out offsets below it again, since that copy's log holds no entry for
  the floor and it installed nothing
  (`FelixRaftStreamPurgeReformNoFloorTwice.cfg`).
- An install that stores the leader's snapshot as it is lowers a member's
  floor. A member installs one leader's snapshot carrying floor 4, then the
  next leader's carrying floor 3 (taken before that leader applied the trim to
  4). A restart leaves it at floor 3, and a re-form that reads only it gives
  out offset 4 again (`FelixRaftStreamPurgeInstallLowersFloor.cfg`, steered
  to that history by `FloorDropPath`). A plain Raft install replaces the whole
  state machine, so the real code would lower the floor at once, without the
  restart.

Two rules close it. Storing the higher floor with its headers passes
(`FelixRaftStreamPurgeInstallKeepsFloor.cfg` on the same steered history).
Every pass configuration uses that rule, but the registered ones mostly
cannot reach the install where it matters: a member whose floor is above the
snapshot's carried floor, which is above the snapshot's index, which is above
the member's log end. That needs at least four entries, two trims and a change
of leader, and the registered `Small` bounds have three entries or no change
of leader. The registered `FelixRaftStreamPurgeInstallKeepsFloorSmall.cfg`
covers it: it is steered harder (`LowerFloorPath`: two records, then trims
naming 3 and 4 at offsets 3 and 4, and no restart or re-form until a member
has installed a snapshot carrying a floor below its own), its witness
(`...ReachLowerFloorInstall.cfg`) reaches that install, and its "replace"
twin (`...InstallLowersFloorSmall.cfg`) violates `OffsetNeverReused`, so CI
tells the two rules apart. `...InstallKeepsFloorLong.cfg` (a learner, five
entries, two changes of leader, dispatch only) goes past the install: the
installer leads, takes writes, purges, and another member installs the
snapshot the install rewrote (`...ReachRewrittenInstall.cfg`, registered). Refusing a snapshot that
carries a lower floor is also safe
(`FelixRaftStreamPurgeInstallRefusesLowerFloorSafe.cfg`,
`...NoCapSmallRefuse.cfg`), but the member then cannot catch up: the next
leader purged past it with a snapshot it refuses, and nothing sends it a
better one until that leader purges again
(`FelixRaftStreamPurgeInstallRefusesLowerFloor.cfg` violates
`CatchUpPossible`). So the install keeps the higher floor.

Bounds. The pass configurations at the bounds above are too big for CI's
hour: each passed 60 to 85 million distinct states without finishing in 45
minutes. They are not registered and run by the CI dispatch
(`tla_configs`, 360 minutes). The `Small` variants lower only the counts
(entries, a trim, a change of leader or a restart, never a rule or an
invariant) and are registered. A pass at the small bounds says nothing about
a longer log, so the dispatch result is what shows the big bounds.

The leader's cap at the slowest match is not a safety rule. With the snapshot
at the purge point, a member sent it always accepts it
(`FelixRaftStreamPurgeNoCap.cfg` passes, and so do the five-entry
configurations, which run without the cap). The cap only saves sending a
snapshot to a member that is merely behind.

Inside one epoch the floor never needs the snapshot to survive. The trim that
set a member's floor is above floor - 1, so no purge or install drops it, and a
leader applies it again before it serves. The carried floor is there for the
install check and for a re-form, whose base can be below that trim.

Witnesses show the bounds reach what they are meant to: a member that
installed serves as leader, a purge drops a record, a purge drops a trim entry
(at the bounds of `FelixRaftStreamPurgeFive.cfg`), and a write and a purge
follow a re-form (at the bounds of `FelixRaftStreamPurgeFiveReform.cfg`). The registered small
bounds have their own witnesses (`...ReachTrimPurgeFour.cfg`,
`...ReachWriteAfterReformFour.cfg`, `...ReachPurgeAfterReformFour.cfg`), so a
pass there is a pass over a space that reaches them. `TwoReformsSmall` (two
entries) cannot write after a re-form: a floor-carrying re-form takes the base
to the last index. `TwoReformsWrite` (four entries, no learner, no restart)
is the registered two-re-form bound that does, with witnesses for a write and a
trim between the re-forms, a floor raised above the carried one, a trim entry
purged, and a write and a purge after a re-form. `LearnerReformInstall` drops
the leader's cap so the learner installs before the re-form
(`...ReachInstallThenReform.cfg`); `LearnerReformSmall` keeps the cap, so
there the learner cannot install before the re-form. What the registered
bounds do not cover (a learner and a restart together with two re-forms and a
write between them) is left to the dispatch of `FelixRaftStreamPurgeTwoReforms.cfg`.

Abstracted: terms and uncommitted divergence (`FelixRaft.tla` has them; here
there is one global log and every member holds a prefix of it), votes, record
payloads, and lost disks (a copy a re-form does not read stands in for one).
The producer table's own rules at a purge and an install are
`FelixRaftBatch.tla`'s. Here only the index the tables are taken at is
checked.

What the code has to change, behind `raft_stream_purge`:

1. The stream snapshot (felix-replication `raft/machine.rs`, `stream_data`) is written at the
   purge point, with the producer, group and cut-batch tables as of that
   index, including the floor as of that index. Separately it carries the
   member's current floor and the headers of the trim that set it, which
   reads below the floor return (felix-broker `durable.rs` `too_old`). Today it carries
   only the forgotten cut batches, at the applied entry.
2. A member accepts a stream snapshot whose index is at most the floor that
   snapshot carries minus one (the snapshot's own floor, not the member's or
   the max of the two), and refuses any other (felix-replication `raft/group.rs`, `Refused::NoSnapshots`
   refuses every one today). The model compares the index with the member's
   log end. With terms, the member compares it with its matching index and
   drops a divergent tail above it, as Raft does.
3. Applying an entry folds against the tables' own floor, never the carried
   floor.
4. The purge driver purges to at most floor - 1. It fsyncs the snapshot
   before it drops any log, and on restart a durable snapshot above the log's
   first index finishes the drop. The leader also caps at its slowest match,
   to spare a snapshot.
5. Felix drives every purge, not openraft: openraft builds a snapshot's meta
   at the applied entry (`Builder::meta` in `machine.rs` takes the last log id
   and the membership together). The driver takes the term and the membership
   from the entry at `P` before it purges, asserts that the purge point equals
   the snapshot's index and is at most floor - 1, and openraft never purges or
   builds a snapshot at the applied entry. Stream shards run with
   `SnapshotPolicy::Never` today, which keeps it that way. The model has no
   membership.
6. A re-form's first offset is above max(floor, purged id, last entry) of
   every copy it reads, and the new epoch starts at the highest floor read and
   its headers, written into each copy's base snapshot (`machine.rs`
   `base_snapshot`).
7. An install never lowers a member's floor (`InstallFloor = "max"`):
   - the serving floor in memory is the max of the member's and the
     snapshot's carried floor, with that floor's headers, before the
     installed state is swapped in;
   - a durable floor record that only rises is written before or with the
     swap, and a restart takes the max of it and the snapshot's floor;
   - that max'd floor and its headers are what a restart loads, what a
     re-form reads, and what this member sends when it later ships its own
     snapshot;
   - the max applies to the carried floor only; the tables, including their
     floor as of the index, come from the snapshot unchanged;
   - a trim at or below the serving floor neither lowers it nor swaps its
     headers;
   - the accept check in item 2 uses the snapshot's own floor.

The group table travels in the snapshot only once Raft stream snapshots carry
it (the consumer-group work, `FelixRaftGroups.tla`). Until then a member that
installs a snapshot would rebuild an incomplete group table, so
`raft_stream_purge` waits for that change.

### Conditional publishes on a Raft shard

`FelixRaftCond.tla` models a conditional publish on a Raft stream shard
(#2446). A conditional publish names an offset, `expected`, and lands there
or not at all. The offset is the Raft index.

What is modelled:

- Raft in the abstract: per-member logs of entries with terms, elections by
  vote, followers that cut a conflicting tail before they append, and a
  commit at a majority in the leader's own term.
- The leader appends one entry for a conditional publish wherever its log
  ends. Every member decides from the entry and its index alone: at
  `expected` it holds the record, anywhere else a blank that readers skip.
  The stored entry carries that decision as `kept`, worked out when the
  member writes it. A cut removes the entry and its decision together.
- Plain publishes, the blank a leader writes when its term starts, and a
  membership entry the leader may append at any time. Publishes go through
  the leader's queue in order. The blank and the membership entry do not.
- The leader answers a client once its entry is committed: "ok at i" when it
  is kept, "mismatch" otherwise.

What it promises, over each member's committed prefix:

- `CondKeptAtExpected`: every kept conditional record is at its expected
  offset.
- `OneKeptPerOffset`: of the publishes naming one offset, at most one is kept.
- `MembersAgree`: two members that committed an index hold the same entry
  there, `kept` included.
- `AnswersHold`: a client answered "ok at i" is kept at i, its expected
  offset, on every member that committed i. One answered "mismatch" is kept
  nowhere.

`LeaderDecides = TRUE` drops the rule: the leader decides `kept` when the
publish arrives, from its guess of the index (its log, plus the queue ahead,
plus one), and followers copy it. A membership entry appended between the
guess and the append moves the publish one index on, where it is kept
(`FelixRaftCondLeaderDecides.cfg`). With no membership entry the guess is
right (`FelixRaftCondLeaderDecidesNoMembers.cfg`), which shows the
membership entry is what breaks it. `FelixRaftCondReachAnswers.cfg` shows the
passes are not vacuous: one publish is answered "ok" and another "mismatch".
The leader's queue is modelled only for the guess. When members decide at
write time, a publish is appended as it arrives, which changes no outcome.

Abstracted: disks, crashes and snapshots (`FelixRaft.tla` has them). A
message is one step that reads both members, and a leader counts a follower
toward a commit by reading its log. A client sends once; a retry is a new
publish. Any leader holding the entry committed may answer, which allows more
than the code.

#### Batches of several records

A conditional batch of N records (#2751) is one entry holding every record
(`CondWhole`). Every member decides it once, when it stores it, from the
offset the entry starts at in its own log: kept, it takes N offsets;
blanked, none. A change of leader keeps the entry whole or drops it, so no
reader can see part of a batch.

What it adds:

- `WholeBatchesOnly`: every record a reader can see belongs to a batch whose
  every record the member holds committed and kept, and the reader sees them
  all.
- `ReadsStable` (a property): a member's read bound never falls, and what a
  reader sees below it never changes.
- `AnswersHold` covers every record: a batch answered "ok" is kept at
  `expected .. expected + n - 1` on every member that committed it.

`FelixRaftCondWholeBatch.cfg` checks this, with the precondition in
`FelixRaftCondWholeBatchPrecondition.cfg` and
`FelixRaftCondWholeBatchPreconditionThreeTerms.cfg`. None of the three
finished in a CI runner's three hours, so they are not registered and need a
build box run; their twins and witnesses are registered.

Builds before batch entries wrote a batch as N entries, pieces, each with
its position and the batch's length. A change of leader could commit a
strict prefix, a cut batch, and readers had to skip it; `Hide` and
`PieceRule` chose the read rule for pieces. Since #3359 step 8 no build
writes a piece and a log holding one is refused when the open or a read reaches the piece, so the model's
ASSUME requires `CondWhole` for any batch of more than one record. Those
knobs are still in the model but no configuration reaches them, and the
configurations that checked them are gone.

The single-record configurations set every batch length to one.
`LeaderDecides` is checked with one-record publishes only.

### Moving an in-memory shard

`FelixRaftReplace.tla` checks the two fences that keep an in-memory shard
from being served by two groups at once, as
[the memory groups design](../memory-groups-design.md) ("The fence" and
"Moving a live owner's shard") describes them. It follows #3526's fix, which
builds the release on today's in-memory path. One shard, a group per
placement, the broker lease from `FelixRaftLease.tla`'s clock model, lossy
and reordered heartbeats, and a close that can take any number of steps.

A live owner that may not keep the shard is released first: the same leader,
`Draining`, with a successor. The owner shuts its gate, waits for writes in
flight or a deadline, abandons any still unanswered, and then reports the
release's generation in a heartbeat. The control plane places the successor
only while the assignment is still that release. A silent owner is placed
again once it is declared down, which happens after its lease has lapsed.

Two invariants hold. `AtMostOneAdmitting`: no two groups can admit or answer
a write in the same state. `GenerationsRise`: every group admits at a
generation above every earlier group's. It is taken at admission, because a
broker whose lease lapsed can still open an older assignment from its feed,
though it admits nothing there.

Each twin removes one rule and finds the overlap: no report
(`NoReport`, the drain overlap of #3526), no lease (`IgnoresLease`), no
answer check for the close (`NoAnswerCheck`), and a lease clock that stops
in a suspend (`ClockStops`). `AnswerNoLease` is the code as it is: the
answer check reads only the abandon mark, so a write admitted before the
lease lapsed can be answered after the shard was placed again. The design
puts the lease at the answer for memory groups; until then this twin pins
the gap.

Where the model and the design differ, it follows the code. A closed release
is reported by its generation, not by a feed checkpoint and a list of shards
still admitting. A broker reads only the answer to its current heartbeat, so
an answer older than a refusal is dropped with it; without that, a stale
answer could confirm a surrendered broker's routes before its shard was
placed again.

Not modelled: readers and their handoff, process restarts (two processes
with one node id is #2911), a reply that passed its answer check before the
close landed, more than one control-plane instance, and which live broker
placement chooses.

### Retiring a tenant key version

`FelixTenantKeyRetire.tla` checks the rule in
[tenant-key-retirement-design.md](../tenant-key-retirement-design.md): the
control plane retires a tenant key version only once every registered node
not declared dead has a census report that clears it. A wrong retire leaves a
shard copy unreadable for good, and every way the check can go wrong is an
interleaving between processes, so the model takes each step of a broker, its
disk and the control plane separately.

The control plane keeps each tenant's versions and current one, the key
counter, the sequence at which each version stopped being current, one record
per node id with its last accepted census, the declared-dead storage ids, and
one backup that an import puts back. A disk has a shard directory, copies
under `.kept/`, a frame copy's building directory, its copy of the tenant
keys, its storage id and the one it rotated from, and offloaded entries that
name a version or, from before the field, none. A broker makes keyrings in the
steps of `open_new` (pin, read the key under the creation lock, store, record
the change, drop the handle), rewraps them, moves one into `.kept/` and copies
it back, runs a frame copy, refreshes its keys (a tenant's new key may fail to
open), and takes a census: it walks the locations one at a time in any order,
re-reads those in the change log, and ends under the exclusive creation lock.
Restarts, restores of an earlier disk backup with or without a storage id
rotation, a disk started under another node id, declare-dead, record deletes,
imports and the metadata levels from 65 are actions too.

Two invariants hold over every disk whose broker runs registered.
`KeysKept`: each keyring on it, any it is making and each offloaded entry of it
is wrapped to a version its broker holds or the control plane still has.
`RetireSafe`: none of them is wrapped to a retired version, unless the disk
held that keyring when it was restored, or before it first registered, at a
time the control plane could not know about it. That case is the salvage
rule's, and `KeysKept` checks the rule.

The model found four holes in earlier versions of the design, and the
passing configurations include a fix for each (`Fixes`, or a fence for the
last):

- A rename into `.kept/`, or a carried keyring, recorded itself in the change
  log only after it completed. The census's last read of the counter can land
  in between: the walk lists `.kept/` before the rename and the shard
  directory after it, finds nothing in the log, and the version is retired
  with the kept keyring under it (`RecordAfter`). Two fixes pass.
  `record_with_op` makes a write and its record one step to the census.
  `in_flight_wait` is what the census code does (`census::Change`): a change
  is named in flight before it starts and recorded after it ends, and the
  census's last look, under the exclusive creation lock, waits while one is
  in flight and gives up as incomplete if it lasts (`InFlight`).
- A record delete was refused only while its census would block a version
  that is not current. A stopped node holding keyrings under the current
  version, or with no census at all, is deleted; the version is rotated and
  retired without it, and the node comes back (`DeleteCurrent`).
- Refusing the delete while the census is missing or names any version
  (`delete_counts_current`) is not enough either: a census is a snapshot. The
  node reports an empty census, makes a keyring under the current version and
  stops; its record is deleted, the version is rotated and retired, and the
  node registers again (`DeleteCensus`). The fix, `delete_needs_dead`, deletes
  a record only after its node is declared dead, which refuses the disk for
  good.
- A broker that starts from its key copy could make a keyring under the
  copy's current version before any answer applied. A disk that never
  registered, or one restored while its node was down, can carry a version
  retired since (`KeyFromAnswer`). The fence `key_from_answer` makes and
  rewraps a tenant's keyrings only after an answer of this process applied
  for it.

Each other configuration takes out one fence (`Removed`) and finds its
counterexample, except four whose fence another one covers:

- `Registry` and `CounterUnderLock`: the registry and the change recorded
  under the creation lock each catch a keyring made with the old key on their
  own. `RegistryCounterAfterLock` removes both and finds the loss.
- `ImportFloor` and `ImportFloorFleet`: the import sets the counter above both the store's and the
  backup's, so a report from before the import is already below every later
  supersession.
- `CurrentFilter` and `CurrentFilterFleet`: a report that clears a version
  comes from a broker that applied the rotation, so the broker's current
  version is never the retired one. This holds for retires; the delete
  rule does not read the census.

Not modelled: metadata replicas (a control-plane step is one atomic read and
write), a write of a broker's key copy that fails or lands late (`keys` stands
for both the keys in memory and the copy on disk, so taking an answer changes
the two in one step), the `tenant_key_retire` feature, `.deleted/` and `.discarded/`, a node
with no storage id, a declare-dead of a running node, a backup restored without
its key copy or after a root rotation, and keyring copies in the object store.

## How CI checks the models

TLC reads only the spec, so the model-check jobs in `.github/workflows/ci.yml`
run only when `docs/formal/`, `scripts/check_tla.sh` or that workflow changes.

A pull request checks only the configurations its diff can affect. The
`formal-plan` job lists them with `scripts/check_tla.sh --affected <base>`:

| The pull request changes | It checks |
| --- | --- |
| a `.cfg` | that configuration |
| a `.tla` | every configuration of that module and of each module that `EXTENDS` or `INSTANCE`s it, transitively |
| a registration line in `check_tla.sh` (`expectations`, `walks`, `weights`, `pr_minutes`) | the configuration that line names |
| a `Pattern) echo Module ;;` line of `module_of` in `check_tla.sh`, added, changed or removed | the configurations its old and new patterns match, plus those of the module and its dependents, as for a `.tla` |
| any other code line in `check_tla.sh`, the `module_of` default branch included | all of them |
| `ci.yml` before `jobs:`, or in the `changes`, `formal*` or `ci-ok` jobs | all of them |
| comments, blank lines, the README, anything else | nothing |

Only registered configurations are listed. From those, a pull request checks
the ones that take ten minutes or less, plus any whose own `.cfg` it changes up to 30 minutes. A `FelixRaft*.tla`
change counts as a change to each of its configurations. The list is split
into one shard per 30 minutes of measured time (`pr_minutes`), at most thirty,
and no shard runs when the list is empty; `CI ok` treats the skipped job as a
pass. A changed configuration over 30 minutes runs in a job of its own
(`formal-heavy`), planned with `scripts/check_tla.sh --plan-heavy`. The
walk of the unprobed crash (`formal-walk`) runs when those configurations
are affected.

So a pull request that edits only `FelixRaftSwitch.tla` runs the
`FelixRaftSwitch*` configurations in a few shards, not thirty, and one that
edits `FelixRaft.tla` also runs the configurations of the modules that extend
it. Run `scripts/check_tla.sh --affected origin/main` to see the list
before you push.

A push to main checks every registered configuration in thirty shards, filled
by each configuration's measured time, and walks the unprobed crash. Main's
shards share a concurrency group per shard: one run proceeds and only the
newest later push waits, so a burst of merges does not queue hours of runner
time. A slow configuration that a change to the `.tla` alone breaks therefore
shows up on main, not on the pull request; run it on the branch through the
workflow's dispatch (`tla_configs`) when the change is risky. A dispatch also
uses thirty shards.

Whether a code change still matches the spec is a separate, quick check on
every pull request that touches code (`scripts/check_spec_pairing.py`).

Some configurations are too big for that hour, and run nightly instead, each in
its own job with a six-hour limit (the `exhaustive` job in
`.github/workflows/tla-walk.yml`): `FelixRaftPlacementFull.cfg`, `FelixRaftPlacementFullC1.cfg`,
`FelixRaftPlacementRewindSpare.cfg`, `FelixRaftPlacementDirectTerms.cfg`, `FelixRaftWrittenFailover.cfg`,
`FelixRaftReformTwoReformsOldRestore.cfg`, `FelixRaftReformTwoReformsOldRestoreCut1.cfg`, `FelixRaftReformKeptTerms.cfg` and
`FelixRaftWrittenCommitsReformJointCutDead.cfg`. Each must pass except
`FelixRaftWrittenCommitsReformJointCutDead.cfg`, a known limit in 0.8 (below),
which the six-hour limit cancels. A failure shows as a failed run of that
nightly workflow.

### Known limits in 0.8

Decided: four configs are known limits for 0.8. More machine time alone will not finish them, and a hosted runner stops at six hours. The release does not wait for them. Each is recorded with the most distinct states it is known to have checked without a violation:

| Config | Most states checked, no violation | Run |
| --- | --- | --- |
| `FelixRaftWrittenCommitsReformJointDead.cfg` | 383M, depth 23, 196M queued | 47530602224, six hours |
| `FelixRaftWrittenCommitsReformJointDeadOneSet.cfg` | 242M, depth 21 | 45097934400, six hours |
| `FelixRaftWrittenCommitsReformJointCutDead.cfg` | 169M, depth 23 | 45097934400, six hours |
| `FelixRaftMarkerCrash.cfg` | 188,311,428, depth 35, 48,464,565 queued | 16 cores, three hours, 2026-12-12 |

Each long config has a registered twin that must still fail: `FelixRaftWrittenCommitsReformJointDeadNoGateDirected.cfg` (`BaseAgrees`) for `JointDead`, `FelixRaftWrittenCommitsReformJointDeadOneSetDirected.cfg` (`BaseAgrees`) for `JointDeadOneSet`, `FelixRaftWrittenCommitsReformJointCutDeadNoReserve.cfg` (`OffsetNeverReused`) for `JointCutDead`, and `FelixRaftMarkerCrashSnapDropsRule.cfg` (`RuleIsPrefixFunction`) for `MarkerCrash`. Shrinking the four to a size that finishes is #3923; the long run on the final commit is still tracked in #3697.

`FelixRaftPlacementStaleWipeRewind.cfg` needs about eight hours on a hosted runner, past the six it allows, so no workflow runs it. Before each release tag, `scripts/tla-long-gcp.sh start` runs it on a c2d-standard-16 VM in GCP that deletes itself after 12 hours, and `scripts/tla-long-gcp.sh teardown` removes it. The last result (a pass, 46,897,862 distinct states, 1 h 49 min on 16 cores) is in the release-gate row. The hosted attempt stopped at 39.9M of about 47M distinct states after six hours (run 46961334861). The C2 form stays registered at weight 150.

## Long random walks

A few configurations are too big to check exhaustively, so TLC samples them in
its simulation mode: up to `TLA_DEPTH` steps per trace, for `TLA_SIM_MINUTES`
each. They run nightly, not per push (`.github/workflows/tla-walk.yml`).
A walk shows less than a check. A pass means the walk found nothing in its
budget, not that nothing is there. Each walked negative twin must find its
violation within the same budget, which shows the walk reaches deep enough to
lose a record at all. A twin checks only the invariant it expects.

| Configuration | Knobs | Must |
| --- | --- | --- |
| `FelixCrossShardCommit.cfg` | `FelixCrossShardCommit.tla`, the [cross-shard commit](../cross-shard-commit.md) design: a home shard and two participants as Raft groups with a leader change each, two txns, messages lost, duplicated and delayed, lock asks at any time, dedup ids forgotten under the fence, home retention, a single-shard write, and a forger on the internal port | pass `Atomicity`, `NoDoubleApply`, `PreconditionsHeld`, `NoForgedApply` |
| `FelixCrossShardCommitLive.cfg` | the same without the forger, under fairness | pass `EventuallyRetired` |
| `FelixCrossShardCommitNoFirstWins.cfg` | every decision record acts on its own | violate `Atomicity` |
| `FelixCrossShardCommitReleaseOnTimeout.cfg` | a lock released on its timer | violate `Atomicity` |
| `FelixCrossShardCommitTrimUndone.cfg` | retention trims a decision before done | violate `Atomicity` |
| `FelixCrossShardCommitNoFence.cfg` | no term or low-water fence, ids forgotten at will | violate `NoDoubleApply` |
| `FelixCrossShardCommitWriteCheckEarly.cfg` | a single-shard write checks for locks when proposed, not at its place in the log | violate `PreconditionsHeld` |
| `FelixCrossShardCommitApplyWithoutLock.cfg` | an apply written with no lock | violate `NoForgedApply` |
| `FelixCrossShardCommitNoTokenCheck.cfg` | a prepare granted on the peer credential alone | violate `NoForgedApply` |

```bash
TLA_SIM_MINUTES=10 scripts/check_tla.sh --simulate FelixCrossShardCommit
```

Each walk gets `TLA_SIM_MINUTES` (default 25) of traces up to `TLA_DEPTH`
steps (default 300). The script prints the seed it used; `TLA_SEED` sets it.
TLC's whole output for each walk, with any trace, is written to
`target/tla/walk/`, and the nightly job uploads it when a walk fails. With
more than one worker a seed need not replay the same trace, so the uploaded
trace is the record.

## Running it

```bash
task tla:check          # java, docker or podman; fetches the TLA+ tools once, pinned
task tla:walk           # the long random walks, TLA_SIM_MINUTES each
```

To explore a configuration by hand, with the trace when a check fails:

```bash
java -jar target/tla/tla2tools-v1.7.4.jar -deadlock -workers auto \
  -config docs/formal/FelixRaft.cfg docs/formal/FelixRaft.tla
```

The bounds (`MaxTime`, `MaxWrites`, and the `SYMMETRY` over brokers) keep the
whole suite inside the CI job's hour. Widening them widens what is checked; the
invariants do not change. The script runs TLC with checkpoints off and its
scratch directory outside the tree. Run by hand without `-metadir`, TLC writes
a `states/` directory beside the spec that reaches gigabytes; `.gitignore`
covers it.
