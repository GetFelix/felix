# Invariants

This page lists what Felix promises about the records you write and read, and
names the checks that hold each promise. Each row is one promise in plain
words, then where it is checked: a TLA+ property, a check in the deterministic
simulator, a rule of the history checker, and a test. An empty cell says
"None", and a row with "None" in it is a gap, listed under [Gaps](#gaps).

How to read the columns:

- **TLA+** names the spec in `docs/formal/`, the property, and the config that
  checks it. A config that "fails" a property drops the rule the property
  depends on and must be refuted by TLC; `scripts/check_tla.sh` runs both
  kinds. [formal/README.md](formal/README.md) describes every config.
- **Simulator** names a check in the Raft groups simulation,
  `crates/testing/felix-sim/src/raft.rs` and `raft/*.rs`, which
  `crates/testing/felix-sim/tests/raft_seeds.rs` runs over many seeds. Every
  seed's appends and reads also go through the history checker
  (`checker::check`), so the history rules about appends and reads (1 to 6, the
  cycle rules 12 to 19, and 22) run on simulated runs too.
- **History** names a rule of the history checker by its number in
  [history-checker.md](history-checker.md), and the file under
  `crates/testing/felix-cluster/src/history/` that implements it.
- **Test** names a test function and its file. Paths that start with
  `felix-cluster/` are under `crates/testing/`.

Designs that are not built, such as [cross-shard commits](cross-shard-commit.md),
are left out even where a model exists.

## Replication

| Invariant | TLA+ | Simulator | History | Test |
| --- | --- | --- | --- | --- |
| At most one leader per shard per term. | `FelixRaft.tla` `OneLeaderPerTerm` (`FelixRaft.cfg` and every `FelixRaft*` config that lists it). `FelixRaftVoteNotDurable.cfg` fails it | `Sim::watch`, every second: "both led term" | Rule 21, `leaders.rs` | `members_told_together_elect_one_leader` (`crates/server/felix-replication/src/raft/tests.rs`); `replicas_elect_a_leader_while_the_control_plane_is_down` (`felix-cluster/tests/history/main.rs`) |
| A record acknowledged to a client is in every later leader's log and is never lost. | `FelixRaft.tla` `LeaderCompleteness` and `AckedSurvive` (`FelixRaft.cfg`). `FelixRaftAckBeforeFlush.cfg` fails `AckedSurvive` | `Sim::acknowledged` (the acknowledging member holds the record and a majority has it on disk), `Sim::watch`, `Sim::final_reads` | Rule 1, `checker.rs` | `a_leader_lost_with_the_control_plane_down_loses_nothing_acknowledged`, `a_followers_subscriber_keeps_every_acknowledged_record_when_the_leader_dies` (`felix-cluster/tests/raft_shards.rs`); `a_power_loss_or_a_control_plane_crash_loses_nothing_acknowledged` (`felix-cluster/tests/history/main.rs`) |
| Copies agree on every committed entry, and no committed entry is truncated. | `FelixRaft.tla` `LogMatching`, `StateMachineSafety` and `AppliedAgree` (`FelixRaft.cfg`). `FelixRaftTornTailKept.cfg` fails `LogMatching`, `FelixRaftTruncateNotDurable.cfg` fails `StateMachineSafety` | `Sim::check_terms_agree` (`terms::disagreement` in `raft/terms.rs`); `Sim::final_reads` compares every running member's read | Rule 3, `checker.rs` | `record_headers_on_a_raft_shard_replay_from_every_member` (`felix-cluster/tests/raft_shards.rs`); `every_member_folds_the_same_group_table_and_keeps_it_across_a_restart` (`crates/server/felix-replication/src/raft/tests/groups.rs`) |
| A leader counts an entry of an earlier term as committed only once an entry of its own term commits (the Raft paper's Figure 8 case). | `FelixRaft.tla` `LeaderCompleteness` (`FelixRaft.cfg`). `FelixRaftCommitPriorTerm.cfg` drops the rule and fails it | None for the rule itself. `Sim::acknowledged` would see the loss it causes | None for the rule itself. Rule 1 would see the loss it causes | `a_write_whose_index_commits_under_another_term_is_refused`, `a_closed_terms_write_the_new_leader_truncates_is_not_acked` (`crates/server/felix-replication/src/raft/tests/commit.rs`) |
| At most one broker serves a shard by lease at a time, and a leader cut off from its group acknowledges nothing the group then loses. | `FelixRaftLease.tla` `LeaseExclusive` and `LeaseNoNewerLeader` (`FelixRaftLease.cfg` and the other `FelixRaftLease*.cfg`). `FelixRaftLeaseLong.cfg` and `FelixRaftLeaseDrift.cfg` fail `LeaseExclusive` | `Sim::check_serving` (`terms::two_serving`), before every write and each second. A run whose skewed timers exceed what the lease is sized for is not judged (`terms::lease_judged`) | None | `a_cut_off_leader_acknowledges_nothing_the_group_loses_after_its_lease`, `a_cut_off_cache_leader_acknowledges_nothing_the_group_loses` (`felix-cluster/tests/raft_shards.rs`); `an_append_of_a_higher_term_voids_the_lease_before_openraft_sees_it` (`crates/server/felix-replication/src/raft/tests/lease.rs`) |
| A change of voters goes through a joint configuration or one single-member step, and a learner never counts toward a majority. | `FelixRaftMembership.tla` `OneLeaderPerTerm`, `AckedSurvive` and `NeverStops` (`FelixRaftMembership.cfg`). `FelixRaftMembershipSkipJoint.cfg` fails `OneLeaderPerTerm`, `FelixRaftMembershipLearnerCounts.cfg` fails `AckedSurvive`. Placement's steps are in `FelixRaftPlacement*.cfg` | `Sim::control_plane`, in the disk modes, names a new target set after a wipe or restore, so groups change voters under the same checks | None as its own rule. The nemesis faults `MoveShard`, `Drain` and `InterruptedMove` (`nemesis.rs`) change voters under every other rule | `kills_inside_a_voter_change_a_survivor_holds` (`felix-cluster/tests/raft_shards/window.rs`); `a_raft_move_cancelled_after_the_voters_changed_loses_no_acknowledged_write` (`felix-cluster/tests/raft_shards/cancel.rs`); `a_new_member_joins_as_a_learner_first` (`crates/server/felix-replication/src/raft/tests/membership.rs`) |
| A wiped or restored copy comes back under a new identity and does not vote or count until it holds the log again. | `FelixRaftIdentity.tla` `LeaderCompleteness` and `AckedHeldByLeader` (`FelixRaftIdentity.cfg` and the other `FelixRaftIdentity*.cfg`). `FelixRaftIdentityWipeKeepsId.cfg` fails `LeaderCompleteness`, `FelixRaftIdentityNoVoteMark.cfg` fails `OneLeaderPerTerm` | `raft_seed_2_with_wipes` and `raft_seed_1_with_restores` (`raft_seeds.rs`), judged by `Sim::acknowledged` and `Sim::final_reads`; `Sim::check_power_cut` checks a copy that kept its id holds what it flushed | None | `a_wiped_follower_counts_only_once_it_holds_the_start` (`felix-cluster/tests/failures/learners.rs`); `a_restored_data_directory_never_votes` (`felix-cluster/tests/raft_shards/reform.rs`); `a_wiped_voter_never_votes_under_its_old_id_and_its_record_survives` (`crates/server/felix-replication/src/raft/tests/identity.rs`) |
| Once a majority of voters is up and connected, a leader is elected and the shard opens for writes. | `FelixRaftElect.tla` `ElectionSettles` and `EventuallyServes`, temporal (`FelixRaftElectLive.cfg`, `FelixRaftElectLiveFaults.cfg` and their `Slack` variants). `FelixRaftElectLiveSplits.cfg` and `FelixRaftElectLiveNoOpen.cfg` fail them | `Sim::recover`: after the heal every shard has an open leader that acknowledges a write | Liveness, not a numbered rule: `await_recovery` (`liveness.rs`) fails a run unless every shard serves again after each fault, and `await_election` waits for a new leader at a later term while the control plane is down | `adversarial_faults_heal_and_every_shard_serves_again`, `replicas_elect_a_leader_while_the_control_plane_is_down` (`felix-cluster/tests/history/main.rs`); `without_election_every_shard_of_a_killed_leader_serves_again` (`felix-cluster/tests/scale/failover_heal.rs`) |
| A broker writes at term T only after Raft elected it at T and its blank entry committed. One module answers the term a shard is served in, `raft/lead.rs` in `crates/server/felix-replication/src/` (read as `RaftShard::open_term`): it starts T once the blank entry commits, serves T only after the broker's `TermHook` answers that it is ready (the service's brings the stream to the committed tail first), and stops serving T before it tells the hook T ended. Every write and group read takes its term from there. | None | `raft/opens.rs` (`held_when_opened` and `judge` for each start; `Opens::serving`, every publish and group read against the hook's answers), through `Sim::check_opens`; `raft_seed_1_opens_after_the_final_read`, `a_term_is_served_only_once_its_hook_answers` (`crates/testing/felix-sim/src/raft/tests.rs`) | Rule 21 (`leaders.rs`) reads every open, but checks only one open per term | `a_leader_opens_only_once_its_blank_entry_commits`, `leaders_that_commit_nothing_open_nothing`, `a_led_term_is_served_only_once_its_hook_answers` (`crates/server/felix-replication/src/raft/tests/commit.rs`); `a_term_is_served_only_once_the_hook_answers`, `a_deposed_term_closes_before_the_hook_hears_it_ended` (`crates/server/felix-replication/src/raft/lead/tests.rs`); `a_led_term_is_served_only_after_the_stream_is_at_the_committed_tail` (`services/felix-broker-service/src/shards/raft/tests.rs`) |
| Placement brings a shard that lost a copy back to its replication factor. | None (#2268) | None | None | `a_raft_lost_follower_is_restored_even_when_its_first_replacement_dies` (`felix-cluster/tests/raft_shards.rs`) |

## Reads and sessions

| Invariant | TLA+ | Simulator | History | Test |
| --- | --- | --- | --- | --- |
| A `Quorum` read includes every write acknowledged before the read began. | `FelixRaftReads.tla` `NoStaleRead` (`FelixRaftReads.cfg`, `FelixRaftReadsWritten.cfg`). `FelixRaftReadsNoRound.cfg`, `FelixRaftReadsNoBlankBarrier.cfg` and `FelixRaftReadsSkipsAnswered.cfg` fail it | None. The simulator reads each member's log below its own read bound, with no read round | None for streams: rule 16 (`G-single-realtime`, `checker/elle.rs`) needs `History::exact_tails`, which no run turns on. For caches, see the cache row | `a_cut_off_leader_cannot_serve_a_quorum_read_once_a_new_leader_took_writes` (`felix-cluster/tests/failures/lease_free_reads.rs`); `a_read_from_before_the_shard_was_opened_again_is_not_confirmed` (`crates/server/felix-replication/src/raft/tests/commit.rs`) |
| No consumer group commit is answered by a leader that a newer one has already replaced. | `FelixRaftSessions.tla` `NoStaleGroupCommit` (`FelixRaftSessionsGroup.cfg`). `FelixRaftSessionsGroupAckOnWrite.cfg` and `FelixRaftSessionsGroupIgnoresTerm.cfg` fail it | None | None | `a_deposed_coordinator_refuses_a_group_ack` (`felix-cluster/tests/failures/lease_free_sessions.rs`); `a_group_write_outside_its_term_is_refused_and_appends_nothing` (`crates/server/felix-replication/src/raft/tests/groups.rs`) |
| A cache key reads like a single register: a get never returns a value older than one already acknowledged. | `FelixRaftCache.tla` `ReadsFresh`, `ReadsNotStale` and `MembersAgree` (`FelixRaftCache.cfg`) | None | Rules 7 and 20, `register.rs` | `a_raft_cache_keeps_what_it_acknowledged_when_its_leader_dies` (`felix-cluster/tests/raft_shards.rs`); `quorum_cache_writes_survive_a_promotion_in_a_campaign` (`felix-cluster/tests/history/main.rs`) |

## Publishing and offsets

| Invariant | TLA+ | Simulator | History | Test |
| --- | --- | --- | --- | --- |
| A producer's numbered batch is written once, even when it is sent again across a change of leader. | `FelixRaftIdempotent.tla` `NoDuplicate` (`FelixRaftIdempotentWhole.cfg`). `FelixRaftIdempotentWholeMemory.cfg`, with the table in memory, fails it | None. The simulator's writers do not number their batches | Rule 2, `checker.rs` and `checker/elle.rs` | `a_producer_keeps_its_sequence_when_its_raft_leader_dies` (`felix-cluster/tests/raft_shards.rs`); `a_batch_resent_to_the_next_leader_is_not_written_again` (`crates/server/felix-replication/src/raft/tests/idempotent.rs`) |
| Once anyone has seen a record at an offset, that offset holds that record for good. | `FelixRaft.tla` `OffsetNeverReused` (`FelixRaft.cfg`). `FelixRaftDeliverUncommitted.cfg` fails it | `deliveries::judge` (`raft/deliveries.rs`): one offset delivered as two values; rule 22 over the run's history | Rule 22, `checker/offsets.rs` | `no_offset_is_held_as_two_records_across_leader_faults` (`felix-cluster/tests/history/main.rs`) |
| A shard's records take dense offsets in commit order, whatever order their publishes finish in. | `FelixRaft.tla` `OffsetsDense` and `DeliveredInOrder` (`FelixRaft.cfg`). `FelixRaftSkipsNotCounted.cfg` fails `OffsetsDense` | None of its own; rule 4 runs over the run's history | Rule 4, `checker.rs` and `checker/elle.rs` | `turns_are_granted_in_offset_order_regardless_of_arrival_order`, `a_cancelled_range_does_not_let_later_ranges_overtake_an_unfinished_one` (`crates/server/felix-storage/src/commit_order/tests.rs`) |
| A publish of several records commits or is cut as a unit, so no member's log and no reader ever holds part of it. | `BatchWhole` in `FelixRaft.tla` (`FelixRaftEntries.cfg`) and in `FelixRaftBatch.tla` (`FelixRaftBatchWhole.cfg`). `FelixRaftEntriesSplitBatch.cfg`, a batch appended as one entry per record, fails it | None | None | `a_batch_entry_cut_by_a_leader_change_is_lost_whole_and_resent_whole` (`crates/server/felix-replication/src/raft/tests/batch_entries.rs`); `a_conditional_batch_on_a_raft_shard_is_read_whole_or_not_at_all` (`felix-cluster/tests/raft_shards.rs`) |

## Storage

See [durable-storage.md](durable-storage.md) and
[storage-format.md](storage-format.md) for the on-disk rules these rest on.

| Invariant | TLA+ | Simulator | History | Test |
| --- | --- | --- | --- | --- |
| A torn tail left by a crash is cut back to the last whole record; corruption inside a segment stops the broker from starting. | `FelixRaftTornTailKept.cfg` fails `LogMatching` and `FelixRaftRecoveredTailUnsynced.cfg` fails `AckedSurvive` (both `FelixRaft.tla`). They show why a torn tail must go; interior corruption is not modelled | `Sim::check_power_cut` in the power modes (`raft_seed_1233_with_power_loss`): a torn append that recovery opened again was repaired | None as its own rule. The power-loss nemesis is judged by rule 1 | `a_corrupt_final_record_is_treated_as_a_torn_tail`, `interior_payload_corruption_is_a_hard_error` (`crates/server/felix-storage/src/segment/scan/tests.rs`); `reopen_truncates_a_torn_tail_off_the_file` (`crates/server/felix-storage/src/segment/writer/tests.rs`) |

## Delivery

| Invariant | TLA+ | Simulator | History | Test |
| --- | --- | --- | --- | --- |
| A subscriber is handed only committed records, at the offsets the log holds them, in order and with none missed. | `FelixRaftSessions.tla` `NoLostDelivery` (`FelixRaftSessionsSubscriber.cfg`, `FelixRaftSessionsGroup.cfg`). `FelixRaftSessionsPastCommit.cfg` fails it. `FelixRaft.tla` `AckedDelivered` (`FelixRaft.cfg`) | `deliveries::judge` (`raft/deliveries.rs`), through `Sim::check_deliveries` | Rules 9, 10 and 11, `checker/delivery.rs` | `a_followers_subscriber_keeps_every_acknowledged_record_when_the_leader_dies` (`felix-cluster/tests/raft_shards.rs`); `slow_subscribers_get_interleaved_batches_in_offset_order` (`crates/server/felix-broker/src/broker/publish/proposed/tests.rs`) |
| A slow subscriber never blocks a publisher. It drops records and its subscription ends lagged, naming the offset to resume from. | None | None | None | `slow_subscriber_drops_messages_without_blocking_publish` (`crates/server/felix-broker/src/broker/publish/tests.rs`); `lane_feeder_ends_a_lagged_subscription_with_where_to_resume` (`services/felix-broker-service/src/serving/quic/handlers/subscribe/tests/feeder.rs`) |

## Groups, commits and trims

| Invariant | TLA+ | Simulator | History | Test |
| --- | --- | --- | --- | --- |
| A consumer group never skips a record it has not finished or dead-lettered, across crashes and changes of leader. | `FelixRaftGroups.tla` `NoSkip`, `RedrivenOwed` and `AckedStaysSettled` (`FelixRaftGroups.cfg`) | None | None | `a_group_claim_survives_its_raft_leader_dying` (`felix-cluster/tests/raft_shards.rs`); `every_member_folds_the_same_group_table_and_keeps_it_across_a_restart` (`crates/server/felix-replication/src/raft/tests/groups.rs`) |
| An atomic commit lands whole or not at all, and every reader agrees on whether it happened. | `FelixAtomicCommit.tla` `NoPartialCommit` and `CommitSurvives` (`FelixAtomicCommit.cfg`). `FelixAtomicCommitPartialApply.cfg` and `FelixAtomicCommitSplitRecords.cfg` fail `NoPartialCommit` | None | Rule 8, `commit.rs` | `an_atomic_commit_on_a_raft_shard_reaches_every_member` (`felix-cluster/tests/raft_shards.rs`) |
| A head trim applies only at the tail its caller named, and no read sees below a trim floor once the trim is acknowledged. | `FelixHeadTrim.tla` `NoReadBelowAckedTrim`, `NothingLostAboveFloor` and `StaleTrimRefused` (`FelixHeadTrim.cfg`). `FelixHeadTrimLocal.cfg` fails `NoReadBelowAckedTrim`, `FelixHeadTrimUnconditional.cfg` fails `StaleTrimRefused` | None | None | `a_trim_holds_on_the_leader_promoted_after_it` (`felix-cluster/tests/failures/head_trim.rs`); `a_trim_expecting_a_stale_tail_is_refused` (`crates/server/felix-broker/src/broker/trim/tests.rs`) |

## Placement and sleep

| Invariant | TLA+ | Simulator | History | Test |
| --- | --- | --- | --- | --- |
| Placement never has more copies in flight than its limits allow, in total or per broker. | `FelixPlacementPacing.tla` `CopiesWithinLimit` (`FelixPlacementPacing.cfg`). `FelixPlacementPacingUnfenced.cfg` and `FelixPlacementPacingUncountedReplacement.cfg` fail it | None | None | `a_drain_of_one_member_raft_shards_is_paused_and_paced` (`services/felix-controlplane-service/src/cluster/placement/tests/raft_drain.rs`); `filling_thin_raft_shards_takes_the_replacement_budget` (`services/felix-controlplane-service/src/cluster/placement/tests/raft_short_placement.rs`) |
| Every member of a sleeping group is level with its leader, and sleep never deposes a leader that is still up. | `FelixRaftSleep.tla` `AsleepIsLevel` and `NoNeedlessDeposal` (`FelixRaftSleep.cfg` and the other `FelixRaftSleep*.cfg`). `FelixRaftSleepAcceptUnchecked.cfg` fails `AsleepIsLevel` | None | None | None. Groups do not sleep yet (#2239); see "Let idle groups sleep" in [replication-engine.md](replication-engine.md) |

## Gaps

Each row with a "None" cell, one line each.

- Current-term commit rule: no simulator check or history rule for the rule itself; only the loss it would cause is seen.
- Leader lease: no history rule.
- Membership changes: no history rule of their own; the move and drain faults are judged by the data rules.
- Member identity: no history rule.
- Opens only what Raft elected: no TLA+ property; rule 21 checks one open per term, not that the open followed an election.
- Placement restores the replication factor: no TLA+ model (#2268), no simulator check, no history rule.
- No stale read: no simulator check, and no history rule for streams, because rule 16 needs `History::exact_tails` and no run sets it.
- No stale group commit: no simulator check and no history rule.
- Cache register: no simulator check.
- Idempotent publish: no simulator check; its writers do not number batches.
- Dense offsets in commit order: no simulator check of its own.
- Torn tail and interior corruption: no TLA+ model of bytes on disk, no history rule of its own; interior corruption has only unit tests.
- Slow subscriber isolation: no TLA+ property, simulator check or history rule; unit tests only.
- Consumer groups: no simulator check and no history rule.
- Atomic commit: no simulator check.
- Head trim: no simulator check and no history rule.
- Placement pacing: no simulator check and no history rule.
- Sleep: modelled only; the engine does not sleep groups yet (#2239).
