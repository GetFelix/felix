# Retiring the hybrid

This page is the design for track 6 of the one-engine plan (issue #2167):
delete the bespoke shard replication protocol, which the other pages call
"the hybrid", so that 0.8 has one engine (a Raft group per shard, through
openraft) and one model set (`FelixRaft`). Raft is the only engine at run
time on main (PR 3), and PR 4 deleted the hybrid from `felix-replication`
and the broker service. The control plane, wire and storage leftovers and the
specs go in the pull requests after it.

Read [`per-shard-raft.md`](per-shard-raft.md) first. It defines the Raft
engine and the pull requests of track 4 that this page orders itself
against. The decisions both pages
rest on are in [`replication-engine.md`](replication-engine.md).

Line counts and paths are as of the commit that added this page.

## Summary

- There is no upgrade from 0.7 to 0.8. A 0.8 cluster starts fresh, so no
  build has to switch a running hybrid shard to Raft, and nothing has to
  ship both engines.
- Raft is the only shard engine at run time on main. `FELIX_SHARD_ENGINE` is
  retired, and a broker or control plane asked for `hybrid` refuses to
  start. PR 4 deleted the hybrid's code in `felix-replication` and the
  broker service, with the simulator's hybrid clusters.
- Then the hybrid is deleted, in the pull requests below, in dependency
  order. 0.8.0 contains no hybrid code.
- Deleting is about 21,000 lines of non-test replication code, 2,000 lines
  of storage code, 8 TLA+ specs and 426 configs. What cannot simply be
  deleted is listed under "Gaps".

## What is deleted and what is kept

"Part" means the file holds both kinds of code and is cut down, not removed.
Track 4 is not built yet, so the split inside the Raft-facing files is
confirmed when stream shards on Raft (#2233) lands.

### Replication crate

`crates/server/felix-replication/src/`, 27,265 non-test lines today.

| Path | Lines | Fate | Why |
| --- | --- | --- | --- |
| `election.rs`, `election/candidate.rs`, `replica/election.rs` | 2,919 | Deleted | The election driver. Raft elects |
| `promotion.rs`, `promotion/joint.rs` | 2,980 | Deleted | The promote fence and the joint fence. A Raft leader opens when its blank entry commits |
| `suspicion.rs` | 304 | Deleted | Replaced by Raft. Its election timeout notices a dead leader, and the lease rests on openraft's `last_quorum_acked` plus the follower's refusal window |
| `unclean.rs`, `reclaim.rs` | 629 | Deleted | Doubted copies and tail reclaim. Replaced by copy ids and re-forming (#2250) |
| `confirmed.rs`, `leadership.rs` | 919 | Deleted | Assignment reads through the control plane and the fence read round. Replaced by a read-index round |
| `replica_set.rs` | 144 | Deleted | Kept sets on the wire and on disk. Membership is a log entry |
| `driver.rs`, `driver/`, `ship.rs`, `follower.rs` | 7,263 | Deleted | Leader-side shipping and cursors. openraft replicates |
| `replica.rs` | 3,216 | Deleted | Follower-side checks, promises and halting |
| `quorum.rs` | 1,999 | Deleted | Quorum marks and waits. The commit index replaces them |
| `reporter.rs` | 587 | Deleted | Replica reports to the control plane. Brokers report only who leads |
| `engine.rs`, `engine/` | 832 | Part | The `Hybrid` engine and `HybridHost` go. The trait shrinks to the shape in `per-shard-raft.md` (PR 5): no `appended`, cache or counter waits, `read_skips_lease`, `await_readable` or `committed_bound`, which moved to the service's `StreamEngine` |
| `controlplane_link.rs` | 340 | Part | Registration, heartbeats and the assignment watch stay. Reports, suspicions and confirmed reads go |
| `metrics.rs` | 239 | Part | See "Metrics" |
| `rebuild.rs`, `throttle.rs` | 371 | Kept | A snapshot install copies a record range the way a rebuild does, under the same bandwidth limit |
| `halted.rs`, `status.rs` | 406 | Kept for PR 6 | `HaltedReplicas` is never published on Raft, so `/replication/halted` is always empty and `felix_shard_replicas_halted` stays 0. The control plane's `halted` report and `felix_shard_replicas_halted` went in PR 6; the broker's `/replication/halted` and the cluster harness's halted checks are left for PR 9. A stopped Raft group is reported by `felix_broker_raft_shards_stopped_on_storage_error` and `shard_inspect` |
| `shard.rs`, `incarnation.rs` | 178 | Kept | Shard identity and the incarnation a request names |
| `peer/` | 3,824 | Kept | The broker-to-broker transport |

### Broker service

`services/felix-broker-service/src/`.

| Path | Lines | Fate | Why |
| --- | --- | --- | --- |
| `shards/lifecycle/promotion.rs` | 157 | Deleted | Opens a shard after the promote fence |
| `shards/confirmed.rs` | 155 | Deleted | Serves confirmed assignment reads |
| `cluster/lease.rs` | 470 | Kept | The control-plane lease. Durable shards stop using it, but an in-memory shard's owner still needs it to refuse once cut off. See "In-memory shards" |
| `shards/lifecycle/fence.rs` | 215 | Part | The gates, the shard guard and the servable set are deleted: nothing opened one on a cluster member, so every write that reached them was refused. `enter` and `answer` stay as the mapping from a memory group's lease answer to a refusal. The lease gate left the fence for the ingress router (`require_lease`), where the engine's in-memory serving reads it |
| `shards/lifecycle.rs` | 2,445 | Part | The ownership state machine, the stores, the open path and the generation start are deleted (#3361). What stays is `ShardReaders` (`begin_term`, `close`, and `watch_leadership`, which ends the readers of the shards the engine serves in memory when the lease lapses), the open-file-limit helpers and the quiesce bound |
| `shards/memory.rs` | 981 | Deleted (done) | The Raft engine serves every in-memory stream shard as a memory group (`shards/raft/memory.rs`). See "In-memory shards" |
| `shards/routing.rs` | 1,181 | Part | The router stays. `ShardServing` and the generation it serves at go; the leader is a hint from broker reports |
| `node/cluster.rs`, `node/startup.rs`, `node/peer_dispatch.rs` | | Part | Wire one engine. No `Hybrid::start`, no read-round binding, no election table |
| `node/handoff.rs` | 218 | Part | Shutdown handoff becomes a Raft leadership transfer |
| `shards/routing/hold.rs`, `shards/watch.rs` | | Part | The assignment watch stays. The move hold went with #3361: a write to a released in-memory shard is refused as `moving` and retried |
| `serving/quic/handlers/cache_watch.rs` | | Part | A watch joins the Raft member's applied edge. The branch that reads the hybrid shard log, its commit gate and `snapshot_entries` go. A Raft broker with no member of the shard open refuses the watch as retryable and never reaches that branch |

### Storage

`crates/server/felix-storage/src/`.

| Path | Lines | Fate | Why |
| --- | --- | --- | --- |
| `disk_log/ballot.rs` (file `ballot`) | 488 | Kept, hybrid calls deleted (done) | Raft's vote lives in it (`DiskLog::save_vote`, `VoteFile`). PR 7 deleted the calls only the hybrid made |
| `disk_log/replica_state.rs` (file `replica`) | 141 | Kept | Raft's commit offset lives in it |
| `disk_log/set.rs` (file `replica-set`) | 821 | Deleted (done) | The kept set and the pending set. An open removes the file unread |
| `disk_log/switch/seal.rs` (file `switch-seal`) | 644 | Deleted (done) | The hybrid side of the switch seal. The member start from a recorded base stays. An open removes the file unread |
| `run_state/copy_trust.rs` (file `copy-trust`) | 566 | Deleted (done) | Vouching. The storage id rotation and the Raft mark log moved to `run_state/rotation.rs`. A start removes `copy-trust` and `copy-trust-kept` unread |
| `storage_identity.rs`, `run_state.rs`, `run_state/witness.rs`, `run_state/boot.rs` | | Kept | The storage id, the unclean-stop mark and the run witness feed the restore check in front of Raft |
| `disk_log/durable_mark.rs` | | Kept | Torn-tail repair after power loss |
| Segment format 9 | | Kept | The generation field is the Raft term |

`felix-log-tool` stops printing the deleted files.

### Control plane

`services/felix-controlplane-service/src/`. Hybrid logic is spread through
shared modules here, so this is a refactor, not a file delete.

| Path | Lines | Fate |
| --- | --- | --- |
| `store/contract/adoption.rs` | 413 | Deleted. Adopting an elected leader |
| `store/contract/suspicions.rs` | 42 | Deleted |
| `store/contract/replica_reports.rs`, `api/nodes/reports.rs` | 1,433 | Part. Tails, ballots and refusals go. A report of who leads each shard stays |
| `cluster/placement/replica_positions.rs`, `caught_up.rs`, `progress.rs`, `restore.rs` | 1,985 | Part. Vouching and seat fences go. Catch-up is read from the leader's report |
| `model/shard.rs`, `store/contract/shards.rs`, `cluster/placement/moves.rs`, `plan.rs`, `decision.rs`, `reconciler.rs` | | Part. The assigned leader, the generation bump, `pending_set`, ballots and the promote step go for durable shards. In-memory shards keep the assigned leader and the bump. The replica set, its version and the move plan stay |
| `store/raft/command.rs`, `store/raft/soft_state.rs` | | Part. See "Control-plane log" under Upgrade |
| `cluster/placement/rendezvous.rs`, `zones.rs`, `leadership.rs`, `operator.rs`, `wakes.rs`, `in_memory.rs` | | Kept |

REST routes removed: `/v1/nodes/{node_id}/replica-status` and
`/v1/shard-assignments/confirmed`. Moves, placement, the assignment watch,
heartbeats and fleet features stay.

Done in PR 6: both routes, leader suspicions (soft state, the heartbeat's
`suspects`, `shard_election_hold_ms`), adoption, the `record_replica_report`
command with the report table, and the hybrid branch of `plan_once`
(promotion, re-admission, reclaim, stage, fence and cut-over, restores and
trims, pending sets, ballots and refusals, seat fences, stuck renames,
vouching from reports). `adopt_elected_leader` and `record_replica_report`
are reserved ops in `store/raft/command.rs` (`RESERVED_OPS`). Every durable
shard with an assignment is planned by `raft_leaders::raft_step`; a shard the
in-place switch sealed is kept as it is. Learner and voter are read from the
voters a group's leader reports with its floors (`raft_voters`), not from a
staged or counted copy (#1615). The five placement timer config keys are
retired: still accepted, logged at start, without effect.

Left in the model for PR 7, because they are part of the stored assignment
and the command formats: `generation` and its bump on a write, `successor`,
`joining`, `pending_set`, `readmitted`, `fence_storage_ids`, the seal and
switch records, and the level-gated fields of `delete_node`
(`forget_reports`, now ignored) and `put_shard_assignment_at_least`. No
placement code writes the hybrid ones any more.

### Configuration

Removed from `crates/server/felix-common/src/env_registry.rs` and the
reference page:

| Variable | Read in |
| --- | --- |
| `FELIX_INTERNAL_ELECTION`, `FELIX_INTERNAL_FENCE` | `services/felix-broker-service/src/config/membership.rs`, `crates/server/felix-replication/src/peer/config.rs` |
| `FELIX_UNIFIED_FENCE` | `crates/server/felix-replication/src/peer/config.rs` |
| `FELIX_ELECTION_DEFER_FOR_MS`, `FELIX_LEADER_SUSPECT_AFTER_MS`, `FELIX_SHARD_SUSPECT_AFTER_MS` | `crates/server/felix-replication/src/suspicion.rs` |
| `FELIX_SHARD_FENCE_TIMEOUT_MS`, `FELIX_SHARD_PENDING_SET_TIMEOUT_MS`, `FELIX_SHARD_ELECTION_HOLD_MS`, `FELIX_SHARD_STUCK_LEADER_MS`, `FELIX_SHARD_MOVE_FENCE_MAX_LAG_RECORDS` | `services/felix-controlplane-service/src/config/env.rs` |

A removed variable that is still set is reported once at start as retired,
by name, and has no effect. It does not stop the broker.

`FELIX_PUBLISH_QUORUM_TIMEOUT_MS`, `FELIX_ACK_ON_COMMIT`,
`FELIX_ACK_WAIT_TIMEOUT_MS`, the rebuild limits and the
move limits stay. They describe what a client waits for, not how the engine
gets there.

### Fleet features

`crates/server/felix-common/src/fleet.rs`. These exist to roll the hybrid
forward one rule at a time. In 0.8.0 each is always on, cannot be turned
off, and its name is never used again:

`generation_start`, `majority_ack`, `lease_free_reads`, `fenced_caches`,
`joint_fence`, `replica_election`, and the report markers `peer_election`,
`start_holders`, `fences_every_change` and `non_voting`.

`FELIX_SHARD_ENGINE` goes too, with the cluster identity's
`shard_engine` field kept and always `raft`, so a control plane and a
broker still refuse each other if one predates the deletion.

### Wire

**Client protocol.** Nothing is removed. No frame flag or negotiated bit
exists for the hybrid, and `ORIGINAL_V1_FLAGS` is not touched. The
`generation` field of redirects carries the Raft term. The error codes `NotLeader`, `QuorumTimeout` and `LeadershipLost` and the
`shard_unavailable` reason `fenced` keep their values and meanings.

**Internal protocol.** `crates/protocol/felix-wire/src/internal/`. Kinds are
numbered in `header.rs` and peer capability bits in `capabilities.rs`. PR 7
retired them as below; `retired.rs` lists the retired numbers.

| What | Numbers | Fate |
| --- | --- | --- |
| Replication, fence and election kinds and their answers | 7, 8, 10, 14 to 21, 24 to 26, 29 to 33, 36, 37, 41 to 44, 47 to 50, 53 to 56 | Retired (done) |
| `ReplicateError` | 9 | Kept: the listener answers a Raft message it sheds or times out with it |
| Seal kinds and the `FromCopy` envelope | 59 to 63 | Retired (done) |
| Forwarding, hello, ping and incarnation kinds | 1 to 6, 11 to 13, 22, 23, 27, 28, 34, 35, 38 to 40, 51, 52, 64 to 66 | Kept |
| Raft kinds | 57, 58 | Kept |
| `LeaseForwardCacheOp`, `LeaseForwardCacheOk` | 45, 46 | Kept: a forwarded lease cache op on a Raft shard uses them |
| Capability bits `FENCE`, `TAIL_FETCH`, `GENERATION_LABELS`, `CACHE_FENCE`, `BALLOTS`, `GROUP_FENCE`, `ELECTION`, `LEARNER_ACKS`, `KEPT_SETS`, `KEPT_BALLOTS`, `UNIFIED_FENCE`, `WRITER_GENERATIONS`, `SWITCH_SEAL` | bits 0, 1, 2, 4, 6, 8, 9, 15, 16, 20, 21, 22, 24 | Retired (done) |
| `RECORD_TIMES`, `HEAD_TRIM` | bits 5, 14 | Retired (done): only replication batches used them |
| `RECORD_HEADERS` | bit 17 | Kept: forward kinds 51 and 52 need it |
| Transport and Raft bits | 3, 7, 10 to 13, 18, 19, 23, 25 to 30 | Kept |

The rule for a retired number is the client protocol's rule for a
negotiated bit: it is never used again. `docs/internal-protocol.md`,
"Retired numbers", writes it down, and the retired numbers stay in the
source as a reserved list, with a test that no live kind or bit uses one. A
broker that receives a retired kind answers it as a broker did before the
kind was retired: `Unavailable` for a request the engine refused,
`UnsupportedKind` for an election kind, `Malformed` for an answer sent as a
request. The peer sees the same frame it saw before, never a misparse.
`INTERNAL_VERSION` does not change, because no header or surviving body
changes. `SetStamped` (42) is in the retired row because it only wraps
records kinds and is sent only to a peer that offered `ELECTION`.

### Metrics

| Metric | Defined in | Fate |
| --- | --- | --- |
| `fence_set_unknown_total`, `promotion_truncated_total`, `promotions_opened_total`, `quorum_marks_withheld_total`, `replica_reports_per_request` | `crates/server/felix-replication/src/metrics.rs` | Removed |
| `fence_refused_ids_beyond_two_total` | `crates/server/felix-replication/src/peer/metrics.rs` | Removed |
| `shard_confirmed_reads_total` | `services/felix-broker-service/src/shards/watch/metrics.rs` | Removed |
| `felix_shard_move_fence_seconds`, `felix_shard_move_duration_seconds`, `felix_shard_replicas_halted`, `felix_replica_status_rejected_total` | control plane, `cluster/placement/` and `api/nodes/reports.rs` | Removed. Each timed or counted a hybrid step |
| `felix_placement_writes_fenced_total` | `cluster/placement/reconciler.rs` | Kept. It counts placement writes refused by the placement token, which still guards writes from several control-plane instances |
| Replication lag, halted, rebuild, shipped, scans, slots, `replicated_total`, `replica_reports_per_request`, `quorum_marks_withheld_total` and `publish_quorum_*` | `crates/server/felix-replication/src/metrics.rs` | Removed (PR 4). The Raft engine never fed them. The dashboard and alert rules use the `felix_broker_raft_*` metrics in their place |
| Peer transport, forwarding, move and watch metrics | | Kept |

The metrics reference and the dashboards under the observability assets
change in the same pull request as the metric. PR 4 removed every row above
except the control plane's, which go with PR 6.

### Docs

| Page | Fate |
| --- | --- |
| `docs/replication-design.md` (5,873 lines) | Replaced by a short page for the one engine. The history stays in git. PR 4 cut it to a pointer at the v0.7.0 page |
| `docs/internal-protocol.md` | Hybrid kinds move to a "Retired" table |
| `docs/formal/README.md` (2,251 lines) | Rewritten for the specs that remain |
| `docs/control-plane.md`, `docs/storage-format.md`, `docs/durable-storage.md`, `docs/semantics.md`, `docs/simulation.md`, `docs/history-checker.md`, `docs/cluster-harness.md`, `docs/rebalancing-plan.md` | Hybrid sections removed or restated |
| docs-site `deployment/failover-without-control-plane.md` | Removed. Failover never needs the control plane |
| docs-site `deployment/upgrades.md`, `deployment/choosing-a-configuration.md`, `deployment/scaling.md`, `deployment/diagnosing.md`, `reference/environment-variables.md`, `reference/terminology.md`, `architecture/semantics.md` | Updated. A new "Upgrading to 0.8" page carries the steps below |
| `docs/replication-engine.md`, `docs/per-shard-raft.md`, this page | Folded into the one-engine page by track 7 |

Each deleting pull request removes the claims it makes false. Track 7
writes the new pages.

### TLA+

`docs/formal/`, run by `scripts/check_tla.sh`.

| Spec | Lines | Configs | Fate |
| --- | --- | --- | --- |
| `FelixShard.tla` | 5,559 | 355 | Deleted (done). Its configurations went first; the module went with `FelixShardReads` and `FelixShardSessions`, which extended it |
| `FelixShardUnified.tla` | 575 | 40 | Deleted (done) |
| `FelixShardMoveGiveUp.tla` | 445 | 13 | Deleted (done). Its mechanism (a fenced move, a give-up probe) is gone. Move liveness under Raft membership has no model yet; #2268 tracks it |
| `FelixShardFigure8.tla` | 145 | 8 | Deleted (done). `FelixRaft` has the current-term commit rule |
| `FelixShardWalkElectStaleSetReplay.tla`, `FelixShardWalkSparesSeatEarlyReplay.tla` | 966 | 2 | Deleted (done). `.github/workflows/tla-walk.yml` stays for the Raft walks and nightly checks and lost its hybrid jobs |
| `FelixShardReads.tla`, `FelixShardSessions.tla` | 304 | 8 | Re-based on `FelixRaft` as `FelixRaftReads.tla` and `FelixRaftSessions.tla`; the old files are deleted (done; Gaps, 1) |
| `FelixHeadTrim.tla`, `FelixPlacementPacing.tla` | 614 | 16 | Kept. Their fence and promotion steps are restated (Gaps, 3) |
| `FelixGroups.tla` | 282 | 7 | Deleted (done). Its two logs per replica went with `GroupReader` (#3833). `FelixRaftGroups` models the group table that replaced them |
| `FelixAtomicCommit.tla` | 168 | 3 | Kept unchanged |

Also changed: the `expectations` list in `scripts/check_tla.sh` (348
entries), the modelled paths in `scripts/check_spec_pairing.py`, the TLA
shards in `.github/workflows/ci.yml`, and the 36 Rust files that cite a
`FelixShard` action or invariant in a comment.

### Simulator and history checker

| What | Where | Fate |
| --- | --- | --- |
| Modes `off`, `clocks`, `placement`, `power-loss` | `crates/testing/felix-sim`, `.github/workflows/dst-nightly.yml` | Not kept as such: they simulated the hybrid's cluster. The `raft-*` group modes (`raft-clocks`, `raft-power-loss` and the rest) cover clock skew and power loss per group. Placement faults are covered by the history faults `MoveShard`, `Drain` and `InterruptedMove` on Raft. A whole-cluster Raft simulation mode is the gap (#3394). `sleep` is added by #2239 |
| Checkers | `crates/testing/felix-sim/src/check.rs` and `check/` | See "Coverage hand-off" |
| Pinned seeds named after the driver, fences, promotion or seats | `crates/testing/felix-sim/tests/seeds.rs` | Replayed on Raft. A seed stays if it still runs a distinct schedule, renamed for what it checks |
| History modes `lease` and `lease-free` | `crates/testing/felix-cluster/src/history/campaign.rs`, `.github/workflows/history.yml` | Both removed. There is one mode |
| History nemesis `election` | `crates/testing/felix-cluster/src/history/nemesis.rs` | Kept as the control-plane-down nemesis. It no longer sets any flag or feature |
| Election and fence setup in the harness | `crates/testing/felix-cluster/src/node/spawn.rs`, `src/config.rs` | Removed in PR 9, with the engine choice and the skip-on-Raft helpers |
| Hybrid cluster tests, 16 files, about 7,800 lines | `crates/testing/felix-cluster/tests/failures/`, `routing/generation_start.rs`, `scale/lease_starvation.rs`, `scale/failover_heal.rs` | Ported or retired per the hand-off table. PR 9 deleted the ones that only skipped on Raft. `scale/lease_starvation.rs` stays: its lease canary runs on Raft and caught #3032 and #3577 |

## In-memory shards

An in-memory stream has no log on disk, so the Raft engine leaves its
shards alone (`shards/raft.rs`, `Durable::No`). Each shard runs instead as a
memory group: a Raft group with one voter, over a log kept in memory
(`docs/memory-groups-design.md`). It has one owner placed by the control
plane, no offsets, an ack on enqueue and at-most-once delivery, and it is
placed again at once when its owner is lost. That stays in 0.8 (#3064).
Replicated in-memory streams are out of scope.

The Raft engine serves each one as a memory group (`shards/raft/memory.rs`,
#3361). The path that served them before, `shards::memory` (#3065), is
deleted, and so is the fleet switch between the two:

| Stage | Code it runs | Hybrid code left |
| --- | --- | --- |
| Placement intake | The routing feed hands the engine's memory groups (`EngineShards::serve_memory`) every stream shard `RaftShards::take` leaves, which is only `Durable::No` ones, whatever the fleet has finalized. The engine opens a group at the assigned generation when this broker is named leader and the stream is registered in memory at the assignment's incarnation. A stream that is not, such as one recreated durable, is routed and not served until the Raft engine takes it. There is no fence round and no disk log. The hybrid lifecycle never sees the shard | None |
| Owner lease | `cluster/lease.rs`, read by the shard's memory group before it admits a write and again before it answers one. A write to it asks the memory group through `fence::enter`. A lapse ends the shard's readers (`ShardReaders::watch_leadership`), naming no owner and the generation served | None. An in-memory shard never serves without its lease |
| Ingress | `IngressRouter::dispatch_in`: the engine answers for a shard it runs, and a shard the routes name this broker for that no engine has taken is not ready. A write to a released shard is refused as `moving` | None |
| Generation | From the assignment. The memory group opens at it and refuses a write routed at another one. The next generation on the same owner keeps the group and serves at the new generation. Any other change of generation, owner or assignment closes the group and the shard (`close_stream_shard`), and readers end with the new owner, or none, and the generation. A new owner starts empty | None |
| Publish and fanout | Every write path (`publish_in_memory`, idempotent, direct, forwarded and MQTT publishes) writes through the memory group, then `publish_in_memory` and the broker's fanout. A shard with no memory group here takes no write. Acknowledged on enqueue. `StreamEngine::check_acknowledgeable` passes at once for a publish with no offsets, so neither branch reaches the hybrid | None |
| Idempotent sequences | The stream's `ProducerTable`, in memory, empty on a new owner | None |
| Reports | One: the heartbeat's `released_shards`, the shards the control plane released from this broker that it has closed. A release (`Draining`, this broker leader, a successor named) is never served, and a closing shard refuses at their answer the writes still unanswered once its two-second wait is over, before it is listed | None |
| Standalone brokers | A broker with no node id runs each in-memory stream shard as a memory group too, fed off its own registrations by `shards/raft/standalone.rs` at a generation set by the stream's incarnation, under a lease that always holds: nothing can place its shards elsewhere. Without durable storage it starts the memory-only runtime (`start_memory_only_shards`), which opens no group on a disk and refuses a durable shard. A write that finds no group yet opens it (`standalone_dispatch_write`) rather than being refused, and deleting the stream closes its group at once | None |
| Caches without logs | A standalone broker without durable storage runs each cache as a memory group too, fed with its in-memory streams at a generation set by the cache's incarnation. The group stamps each write, appends it and applies it to the same cache state machine a cache group on a disk folds, under one lock, and expires values from a task of its own. Versions are the entry's index plus the group's open time in microseconds, so none repeats across a restart or a recreated cache. Deleting or replacing the cache closes its group at once (`close_cache_through`). The cache store, `MemoryGroupCaches`, holds nothing. Counters stay refused there, and watches unadvertised, as before | None |
| Brokers without a disk | A broker with a node id and no durable storage starts on the Raft engine, runs memory groups only and registers `felix.dev/node-storage=none` (#3067). The control plane places only in-memory stream shards on it, at metadata level 54 and above. It serves those as memory groups, routes a cache's shard to its group like any broker outside it, and never registers a durable stream | None |
| Control plane | Its own step, `cluster/placement/in_memory.rs` (#3066): one owner from `choose` and no followers, kept while it is live, placed again in the same pass when it is down or gone. An owner that is up but draining, internal or outside the stream's region, or that an operator moves the shard off, is released first, and the successor is named owner only on the owner's report that it closed the shard, or once it is down. No replica report is read. Every owner change is a new assignment at the next generation | No |

The design, in three issues that block the deletion:

1. **Broker (#3065, done; replaced by memory groups in #3361).** A
   `shards::memory` module took every `Durable::No`
   shard from the routing feed. It opens at the assigned generation with no
   fence round, no disk log and no engine, serves only while the control-plane
   lease holds and the servable generation is the route's, and closes with
   `close_stream_shard`. The lease gate, `watch_leadership` and
   `close_stream_shard` stay; the watch drops `QuorumMarks` and ends the
   readers of these shards too. Blocks #2259 and #2260.
2. **Control plane (#3066, done).** In-memory shards have their own
   placement step, `cluster/placement/in_memory.rs`: one owner from
   `choose`, placed again at once on loss or drain, a new generation on every
   owner change. The step is taken only by a stream the catalog lists as not
   durable, so a durable shard, or one whose stream record is missing, never
   reaches it. They keep the assigned leader and the bump that #2262 removes
   for durable shards, and #2262 can delete `promote`, `readmit`, catch-up
   and replica reports without touching them.
3. **Brokers without a disk (#3067, done).** A broker with a node id and no
   `FELIX_DURABLE_STORAGE_DIR` starts on the Raft engine, runs only memory
   groups and registers the label `felix.dev/node-storage=none`. Placement keeps every
   durable stream shard and every cache shard off it, and moves one already
   there. It refuses a control plane that predates the label, and a control
   plane below metadata level 54 refuses it. In a Raft cluster every cache is
   a group on brokers with storage, so there is no log-less cache in a cluster:
   a broker without a disk routes cache requests to the group.

The behaviour is pinned by `crates/testing/felix-cluster/tests/routing/in_memory.rs`:
served through any broker, owner loss gives a new
generation and an empty new owner, and a cut-off owner refuses after its
lease, which ends its readers with the reason.

## Ordering

The rule: a code path is in a released artifact only while CI runs it.

```mermaid
flowchart LR
  A[Raft is the default, hybrid frozen and deprecated] -->|gates below pass| B[Hybrid deleted, in dependency order]
  B --> C[0.8.0, Raft only]
```

| Phase | What main has | What CI runs |
| --- | --- | --- |
| 1. Raft by default (done) | Both engines. A control plane with no `FELIX_SHARD_ENGINE` forms the cluster for Raft. A broker with no `FELIX_SHARD_ENGINE` and a node id (`FELIX_NODE_ID`) runs Raft, and refuses to start, naming what is missing, without the internal listener or the `raft` build feature; without durable storage it runs no group and holds only in-memory stream shards (#3067). A standalone broker, with no node id, runs each durable stream and cache shard as a Raft group of one, with no peer, internal listener or control-plane placement (decided in #2986); it refuses `FELIX_SHARD_ENGINE=raft` without durable storage, and without durable storage it runs in memory as before. Every registering broker is compared with the engine the control plane recorded. `FELIX_SHARD_ENGINE=hybrid` still works and logs a deprecation warning. `compose.yaml` runs its broker this way on images built from main, and `felix-cluster up` starts its brokers and control plane on Raft (#2985) | Raft cluster jobs gate. The hybrid cluster jobs run beside them and only report |
| 2. Hybrid deleted (now, from PR 3) | Raft only, one pull request at a time (see "Pull request split"). PR 3 leaves Raft the only engine at run time: `FELIX_SHARD_ENGINE=hybrid` is refused by brokers and control planes, the other hybrid variables are reported as retired and ignored, and no broker starts the hybrid's driver, suspicion heartbeat, election driver or promotion fence. A broker with a node id runs Raft as in phase 1. A standalone broker runs its durable shards as single-voter Raft groups, as in phase 1, so nothing about it changes when the hybrid goes | Raft only: the cluster jobs `Cluster tests (routing, failures, history, rest)` and `Cluster tests (Raft shards)`, the history campaign in its one mode, and the nightly simulator sweep in the `raft-*` modes. The hybrid cluster jobs, the history modes `lease` and `lease-free`, the hybrid nightly simulator modes and `perf-raft-rf3.yml` are gone. The per-PR simulator jobs (`Simulator determinism` and the seed batch) run only the Raft groups simulation since PR 4; the determinism job replays 20 seeds, as the hybrid one did. Each later pull request removes the hybrid tests for the code it removes |

The order, decided with Raft as the default:

- Raft is the default now, for clustered brokers and for the cluster test
  suites. The Raft cluster jobs gate a merge. The hybrid cluster jobs still
  run and only report, until the code they test is deleted.
- The hybrid TLA specs are deleted now, except the ones still waiting on a
  Raft twin. Those go with the pull request that adds the twin.
- The code deletion pull requests (#2259 to #2265) start when single-voter
  Raft (#3000) merges, because a standalone broker keeps its durable streams
  on the hybrid path until then.
- The skipped Raft gaps (#3285, #3286, #3032, #3001, #3005) are fixed along
  the way. A cluster test tracked by an issue skips on Raft and says so.
- Raft performance still has to match the v0.7.0 release binary on the
  gate's cells (#2646). The comparison is against v0.7.0, not against the
  hybrid on main, which is frozen.
- The long parity runs (#2243) and the bridge-build latch condition are
  dropped. There is no 0.7 to 0.8 upgrade, so no cluster ever runs both
  engines.
- The Raft models for reads, sessions and idempotent publish pass (Gaps, 1
  and 2), so no client property loses its model when `FelixShard` goes.
- Every row of the hand-off table has its Raft check merged, or is marked
  retired.

The specs go last among the deletes. A model of code that is gone costs CI
time. Code without its model is the thing to avoid, and it cuts both ways:
a client property that is modelled only on `FelixShard` must be modelled
on `FelixRaft` before the hybrid goes, not when the old spec is deleted.

## Coverage hand-off

Every check that guards a hybrid property, and where it goes. "Retired"
means the mechanism it checks no longer exists, and says what stands where
it stood. The status column says where the Raft check is: "Landed" names
it, "Missing" is still to be written before the hybrid goes (#2258), and
"Blocked" waits on the issue named.
Paths are under `crates/testing/` unless they start elsewhere.

### Simulator checkers

The hybrid checkers run on whole simulated clusters. On Raft the checks
live in the Raft groups simulation, `felix-sim/src/raft.rs`, run by
`felix-sim/tests/raft_seeds.rs`.

| Checker today | Under Raft | Status |
| --- | --- | --- |
| `election-settles` | Kept. Every shard has a leader after the heal | Landed: `Sim::recover`, each shard acknowledges a write within 30 s of the heal |
| `one-leader-per-generation` | One leader per term (`ElectionSafety`) | Landed: `Sim::watch`, "both led term" |
| `acked-held-by-leader` | Kept (`LeaderCompleteness`) | Landed: `Sim::acknowledged` and `Sim::watch` (an acknowledged or served offset is flushed on a majority), `Sim::final_reads` |
| `at-most-one-serving` | No two brokers pass the lease check for a shard at one time. The leader lease (#2249) has landed, so this now has something to check | Landed: `Sim::check_serving`, read in one step before every write and each second. A run whose skewed timers exceed what the lease is sized for is not judged |
| `adopted-matches-opened` | Retired. Nothing is adopted. Its replacement checks that a broker opens a shard at a term only if Raft elected it at that term and its blank entry is committed (Gaps, 4) | Landed: `felix-sim/src/raft/opens.rs`. Every open the engine reports is judged: a majority has flushed an entry of the term when it opens, one broker per term, the broker the watch saw lead that term, and an entry of that term in the final log |
| `record-generations-agree` | Kept above the base: copies agree on the term of every entry. Below the base the generation is not compared, by design | Landed: `Sim::check_terms_agree` after the final reads, below each member's read bound |
| `generation-burn` (warning) | Kept as a term-burn warning. It catches election storms, which sleep makes more likely | Landed: `RaftOutcome::warnings`, from the lowest and highest term the watch saw per shard |
| `torn-tail-repaired` | Unchanged | Landed: `Sim::check_power_cut` in the power modes (#2989). `raft_seed_1233_with_power_loss` tears and repairs tails |
| New with #2239 | `SleepersWake`, `AsleepIsLevel`, `IdleGroupsSleep` | Not a hybrid check: new Raft behaviour that #2239 (v0.9.0) adds with sleep, so it blocks no deletion. `AsleepIsLevel` is modelled (`FelixRaftSleep.cfg`) |

### History checker

| Check today | Under Raft | Status |
| --- | --- | --- |
| List-append, delivery, dependency-graph, register, cache linearizability, atomic commit, liveness | Unchanged. They judge what clients saw | Landed: the harness runs Raft unless `FELIX_TEST_SHARD_ENGINE=hybrid` (`felix-cluster/src/config.rs`), so the `history` cluster suite in CI and `history.yml` run these on Raft. The Raft simulation also runs the list-append and delivery checks on every seed |
| Rule 21, one leader per generation (`history/leaders.rs`) | One leader per term | Landed: a Raft member logs its open with the term as the generation (`felix-replication/src/raft/lead.rs`), and `two_raft_members_logging_an_open_in_one_term_is_a_violation` checks the rule reads it |
| Modes `lease` and `lease-free` | Retired. They choose between two hybrid read and acknowledgement rules. Raft has one | Retired. Removed with the hybrid wiring (#2259) |
| Nemesis `election` | Kept, as control plane down. It is criterion 5 of the gate | Landed: `replicas_elect_a_leader_while_the_control_plane_is_down` waits on Raft for a new leader at a later term (`await_election` in `history/liveness.rs`) and fails if rule 21 read no open |
| Duplicate-offset nemesis | New with the gate (engine page) | Landed for QUIC readers: rule 22 (`history/checker/offsets.rs`) and `no_offset_is_held_as_two_records_across_leader_faults`, which kills, partitions, machine-crashes and wipes a `Leader` stream's leader while two subscribers per list and reads from every broker record offsets. The simulator checks the same for its subscribers (`raft/deliveries.rs`). Missing: a Kafka consumer and a cache watcher as readers, and a relaxed power cut of every broker followed by a re-form, which the harness cannot run yet |

### Cluster tests

The Raft cluster tests are in `felix-cluster/tests/raft_shards.rs`.

| Tests today | Under Raft | Status |
| --- | --- | --- |
| `failures/replica_election.rs`, `failures/replica_set.rs` | Retired. Elections are checked by the simulator and by the control-plane-down failover test of #2233 | Retired. Landed in their place: `a_leader_lost_with_the_control_plane_down_loses_nothing_acknowledged` |
| `scale/failover_heal.rs` | Ported. No flag | Landed: `without_election_every_shard_of_a_killed_leader_serves_again` runs on Raft with no flag and kills the broker the groups elected. It is run by `scale-nightly.yml`'s `failover` variant |
| `failures/majority_ack.rs`, `failures/failover.rs` | Ported: an acknowledged record survives its leader. The cases about reports and finalizing are retired | Landed: `a_followers_subscriber_keeps_every_acknowledged_record_when_the_leader_dies`, `a_leader_stream_lost_with_its_leader_keeps_a_prefix_of_what_was_acknowledged`, `a_raft_cache_keeps_what_it_acknowledged_when_its_leader_dies` |
| `failures/promotion_fence.rs` (deleted in PR 6), `failures/joint_fence.rs`, `failures/fencing.rs`, `failures/fenced_caches.rs` | Retired as mechanism tests. One ported test each for streams and caches: a deposed leader acknowledges nothing | Landed: `a_cut_off_leader_acknowledges_nothing_the_group_loses_after_its_lease` for streams, `a_cut_off_cache_leader_acknowledges_nothing_the_group_loses` for caches |
| `failures/wiped.rs` | Ported: a wiped copy comes back as a learner and an acknowledged record survives (#2250) | Landed: on Raft `a_wiped_follower_is_not_promoted` checks a wiped copy does not count and every record survives, and `learners.rs`'s `a_wiped_follower_counts_only_once_it_holds_the_start` that it counts once swapped in. The simulator wipes copies (`raft_seed_2_with_wipes`) |
| `routing/generation_start.rs` | Ported: the blank entry of a term takes no offset a consumer sees | Landed: the simulator's subscribers read from offset 0 through every term, and a delivery at a blank's offset is a finding (`raft/deliveries.rs`). In process, `a_term_blank_on_an_idle_shard_ends_no_records`. The file's own tests were about hybrid moves and skipped on Raft; PR 9 deleted it |
| `failures/lease_free_reads.rs`, `failures/lease_free_sessions.rs` | Ported: a `Quorum` read or a group commit on a deposed leader is refused | Landed: both files run on Raft. `a_cut_off_leader_cannot_serve_a_quorum_read_once_a_new_leader_took_writes` and `a_deposed_coordinator_refuses_a_group_ack` partition the old leader from its peers, not from the client, and assert the refusal |
| `scale/lease_starvation.rs` | Kept. Its canary is a client cache under load, not a control-plane lease, and it runs on Raft | Landed: it runs on Raft on every pull request and nightly. It still finalizes the fleet features felixd finalizes, some of them hybrid ones the broker still reads |
| `failures/followers_word.rs` | Retired. Placement moving a leader on its followers' word is hybrid; a Raft group elects its own leader | Retired: deleted in PR 6 with the replica reports it read, and `one_leader_throughout` in `failover.rs` checks the election |
| `failures/learners.rs` | Ported to learners and membership (#2235) | Landed: the wiped-copy case runs on Raft (above), and #2235 is closed |

### TLA+ invariants

Each `FelixRaft` config is registered in `scripts/check_tla.sh`, with the
twin that must fail where there is one.

| `FelixShard` family | `FelixRaft` | Status |
| --- | --- | --- |
| `OneLeaderPerGeneration` | `ElectionSafety` | Landed: `OneLeaderPerTerm` in `FelixRaft.cfg` |
| `AckedHeldByLeader`, `AckedSurvive` | `LeaderCompleteness` | Landed: `LeaderCompleteness` and `AckedSurvive` in `FelixRaft.cfg` |
| `AckedAgree`, `NoTruncationBelowHwm` | Log matching, and no committed entry is truncated | Landed: `LogMatching` and `StateMachineSafety`; `FelixRaftTornTailKept` fails `LogMatching` |
| `AckedOnMajority`, `NoStaleCommit`, the Figure 8 configs | The current-term commit rule | Landed: `FelixRaftCommitPriorTerm` fails `LeaderCompleteness` |
| `AtMostOneServing`, the lease and margin configs | The leader lease configs (#2244) | Landed: `FelixRaftLease*.cfg` |
| `SetChangesJoint`, `NoCutOverInPiece`, `StagedCopyNeverDelaysAck` | The joint consensus configs and the learner-counted twin (#2244) | Landed: `FelixRaftMembership*.cfg`; `FelixRaftMembershipLearnerCounts` fails `AckedSurvive` |
| Wipe, vouch, doubted, readmit and `FollowerTrusted` configs | The member identity twins (#2244) | Landed: `FelixRaftIdentity*.cfg` |
| Suspicion and pre-vote configs | The sleep liveness configs (#2244). openraft's pre-vote is not modelled by Felix | Landed: `FelixRaftSleep*.cfg` |
| `EventuallyServes`, `ElectionSettles` | `ElectionSettles` and `EventuallyServes` in `FelixRaftElect.tla`, temporal under weak fairness: three voters, at most two crashes or cuts that stop, at most one colliding round, terms unbounded (`FelixRaftElectLive*.cfg`; the `Slack` configs show the term bound is never reached). `FelixRaftElectLiveSplits` drops the randomised timeout and fails `ElectionSettles`; `FelixRaftElectLiveNoOpen` drops the commit's fairness and fails `EventuallyServes`. Not shown: more faults or voters, other partitions, lost messages, repeated collisions | Landed |
| Ballot, kept-set, adoption, rename, reissue, report-order and control-plane-down configs (`AdoptedMatchesOpened`, `CpLeaderServes`, `OwnBallotCaughtUp`, `NeverRename*`, `CpDown*` and the rest) | Retired. Each guards a step between the control plane and a broker that no longer exists: the control plane does not name leaders | Retired |
| `Counters*` | Retired. A cache shard has one log and one commit index | Retired |
| `NoStaleRead`, `NoStaleGroupCommit`, `NoLostDelivery` | The same properties in `FelixRaftReads.cfg`, `FelixRaftReadsWritten.cfg`, `FelixRaftSessionsSubscriber.cfg` and `FelixRaftSessionsGroup.cfg`, each with a twin that drops the rule and fails (#2266) | Landed |
| `NoDuplicate` (idempotent failover and handoff) | `NoDuplicate` in `FelixRaftIdempotentWhole.cfg`, with the in-memory twin `FelixRaftIdempotentWholeMemory.cfg` (#2267). A handoff is a change of leader under Raft | Landed |
| `EventuallyAtFactor`, the move give-up configs | Gap 3 | Deleted with the give-up spec, which held both. The Raft twin is tracked by #2268 |

### Gaps

Each has an issue and blocks what is named.

1. **Reads and sessions on Raft.** Closed by `FelixRaftReads.tla` and
   `FelixRaftSessions.tla`, which extend `FelixRaft` with a read-index round
   and the blank-entry barrier in place of the fence round and the lease.
   `FelixShardReads.tla` and `FelixShardSessions.tla` extend `FelixShard`.
   Their properties are about clients, not the hybrid, so they are re-based
   on `FelixRaft`, not retired. Needed before PR 3: from PR 3 Raft is the
   only engine and from PR 4 the code `FelixShard` models is gone, so
   nothing else would hold `NoStaleRead`,
   `NoStaleGroupCommit` or `NoLostDelivery`. Issue #2266.
2. **Idempotent publish across a leader change.** Closed by
   `FelixRaftIdempotent.tla`: `NoDuplicate` holds across changes of Raft
   leader, with two batches in flight and for the re-send of a batch a
   change of leader cut short, with the table read from the leader's log.
   It models new two-record batches ahead of the engine, which refuses
   them until #2524. Its twin with the table in memory fails it. Issue #2267.
3. **Placement liveness under Raft membership is unmodelled**, and two
   specs that stay still speak of fences and promotions. `EventuallyAtFactor`
   and the move give-up configs need a twin over Raft membership changes.
   `FelixHeadTrim.tla` and `FelixPlacementPacing.tla` are restated. These
   are liveness checks, and membership safety is in the membership and
   placement configs (#2244). A seat swap goes through a joint entry;
   growing or shrinking the voter set is a single entry, after the leader
   has committed in its own term and with no other change uncommitted. Blocks PR 8. Issue #2268.
4. **No check that the host opens only what Raft elected.** Closed by
   `felix-sim/src/raft/opens.rs`, which replaces `adopted-matches-opened`.
5. **No test starts from a released version's data.** Not needed: there is
   no upgrade from 0.7 ("Upgrade").
6. **Retired internal numbers can be reused by accident.** Closed by PR 7.
7. **Hybrid files in a data directory.** Closed by PR 7. A broker never
   writes `replica-set`, `switch-seal` or `copy-trust`, and removes them
   unread when it opens a directory that has them. `replica` and `ballot`
   stay: Raft keeps its commit offset and vote in them.
8. **No invariants page exists.** Closed by PR 9: [`invariants.md`](invariants.md).

## Upgrade

There is no upgrade from 0.7 to 0.8. The control plane's metadata does not
carry over (no conversion from redb;
[#2234](https://github.com/GetFelix/felix/issues/2234) is not planned for
0.8), and a broker's 0.7 data would never be served or deleted under the new
group. Moving to 0.8 means stopping the cluster and starting every
control-plane member and every broker on an empty data directory (docs-site
upgrades page, "Control plane metadata in 0.8"). A 0.8 broker does not yet
refuse a 0.7 data directory
([#2438](https://github.com/GetFelix/felix/issues/2438)).

Because every 0.8 cluster starts fresh, no build switches a running hybrid
shard to Raft. That drops the bridge build, the `shard_raft` and
`hybrid_retired` fleet features, the in-place switch (#2242), the member
mark and the control-plane log latch.

A cluster formed on main before the default flipped recorded `hybrid` as
its engine and keeps it: the control plane records the engine once, when
its metadata group forms. Its control plane logs an error at start, and no
broker of this build joins it. Such a cluster is a test cluster; start it
again on empty directories to move it to Raft.

## The bug map

Issues from the 0.8 re-triage that the hybrid's deletion does not close by
itself. "Resolves" means the pull request removes the cause or carries the
fix. "Re-tests" means it carries the test that decides whether the issue
is closed or kept.

### Still applies

| Issue | Where it is settled |
| --- | --- |
| #2218 segment read can skip to the next segment | Own storage fix, before #2233. Raft reads ranges through the same reader |
| #2182 replication tests do not compile in release mode | Own fix, before the gate runs (#2243), which build in release mode |
| #2162 subscribers registered past the quiesce cap | Engine independent. Re-tested by the soak run on Raft after #2233 |
| #2135 staged move sticks when the successor's storage id rotates | Resolved by #2235 and #2250: a rotated copy is a new member, swapped in by the membership loop |
| #2133 interim routing publish copies the map under the lifecycle lock | Resolved in PR 5: the interim publish builds the table from a filtered iterator and copies no assignment |
| #2131 sim: assert a restarted broker reopens its torn segment | Added with the `power-loss` mode on Raft (#2250) |
| #2067 moves never complete under placement faults (seed 3) | The `placement` mode is gone. Raft moves are exercised by the history faults `MoveShard`, `Drain` and `InterruptedMove`; a whole-cluster Raft simulation mode is #3394 |
| #2066 placement abandon refused on a held shard | Retired in PR 6: the hybrid's `abandon_log` is gone. A Raft shard's abandon is `abandon_raft_log`, refused until every broker of its epoch is declared dead |
| #1998 fsync error must poison the log | Own storage fix, before #2233. A group stops on a storage error, so the error must be sticky |
| #1931 crash between purge and snapshot install | Track 2 (#2221, pull request #2255) |
| #1820 balancer moves caches back and forth | Placement. Re-tested after #2235, when leader balance is a transfer |
| #1774 creating streams before a broker registers skips the feature finalize | Fixed for both engines: Raft needs it too, since a member opens strict (fsync on every commit) until `raft_written_commit` is finalized. A cluster is new until a shard is placed |
| #1615 a counted copy dropped as staged | Resolved in PR 6: `keep_replicas` and `undo_staged` are gone, and a Raft shard's voters are read from its leader's report (`may_be_voting`) |
| #1006 lone unbatched publisher slower on a per-log thread | Measured by the single-node cell of #2243 |
| #2164 publishes time out forever after a whole-cluster wipe | Resolved by #2250: no voter is left, so the shard is re-formed or reported, not retried |
| #1889 a shard first seen in a snapshot waits for a rewrite | Track 3, the control plane on the segment store (`metadata-raft-design.md`) |
| #2206 a given-up leader leaves no promotable copy | Re-tested by #2235 and #2250, seed 3 |
| #2044 unclean kills leave shards unserved after the heal | Re-tested by #2250, `power-loss` mode, `election-settles` |
| #2028 a move leaves its leader fencing for good | Re-tested by #2235, seed 4. The fence around a membership step must reopen |
| #1999 seating a follower waits a full lease | Resolved by #2235. A learner catches up with the fence open and no lease is waited on |
| #1821 trim and restore seat fences fence leaders while a broker is down | Re-tested by #2235 with a member down during a membership step |

### Re-test

| Issue | Where it is settled |
| --- | --- |
| #2195 nightly seeds 649 and 1507 | Replayed at #2233 (`off`, `clocks`) |
| #2194 handoff that times out leaves a move in flight | #2235, leadership transfer |
| #2193 a leader keeps serving after a follower refused it | #2249. The lease check and its simulator checker |
| #2184 bounded-skew seed 3 leaves shards unserved | #2233, `clocks` mode |
| #2148 RF 3 64 KiB publish p99 | #2243, RF 3 steady cell |
| #2033 control plane and broker disagree on the leader | #2235. Routing takes the leader from broker reports |
| #1992 promotion-burst throughput | #2243, promotion burst cell |
| #1986 lifecycle stays locked after the heal | #2233, then PR 5. A pass holds the lifecycle lock only while it decides, and takes it briefly per action, so one slow open no longer holds every other shard's lock. A slow action still delays the pass's end-of-pass route publish. The seeds were hybrid runs and are not replayable |
| #1805 failover at 1000 workloads | #2239 and the scale run of #2243 |
| #1622 a new stream is not served for a few seconds | #2233. A new group elects before it serves; #2243 measures it |
| #1196 brokers cannot rejoin while the control plane is down | #2250. A restarted broker passes the restore check by its run witness |
| #1009, #1197 failover and groups wait on the control-plane lease | Closed when the control-plane-down failover test of #2233 passes and the gate confirms it |

The ten issues the re-triage confirmed as retired (#2047, #2032, #1993,
#1990, #1988, #1966, #1914, #1890, #1792, #1331) are closed by the pull
request below that deletes the code they name. Four of them close only
with the acceptance case `per-shard-raft.md` carries over: #1331, #1914,
#1792 and #2032.

## Pull request split

Each is safe to merge alone. All are tracked under #2167.

| # | Pull request | Depends on | Why it is safe alone |
| --- | --- | --- | --- |
| 1 (#2257) | The default. A new cluster starts on Raft, the release build includes the engine, `FELIX_SHARD_ENGINE=hybrid` is deprecated | None | Both engines stay under CI. The hybrid tests pin the hybrid |
| 2 (#2258) | Coverage hand-off. The Raft checks in the tables above that track 4 did not already land, and the `opened` checker | 1 | Tests only |
| 3 (#2259, done) | One engine at run time. `FELIX_SHARD_ENGINE` and the hybrid environment variables are retired, the hybrid wiring in the broker is cut, hybrid CI jobs and history modes are dropped | 1, 2, the gates under "Ordering", Gaps 1 and 2 | No format changes |
| 4 (#2260, done) | Delete the hybrid in `felix-replication` and the broker service, with its metrics and tests | 3 | Deletes only code nothing runs |
| 5 (#2261) | The engine trait, the write fence and the shard lifecycle in their final shape | 4 | A refactor with no behaviour change. Simulator seeds and the history run pass unchanged |
| 6 (#2262) | Control plane: no assigned leader, no generation bump, no reports, adoption, suspicion or seat fences, for durable shards. Routes removed | 3, #3066 | Removes code a Raft cluster never reaches once in-memory shards are placed on their own (#3066) |
| 7 (#2263, done) | Leftovers on the wire and on disk: retired kinds and capability bits with the reserved list and its test, the code that writes `replica-set`, `switch-seal` and `copy-trust` | 4, 6 | Nothing refers to them. Formats on the wire and on disk are unchanged for what remains |
| 8 (#2264) | Specs: delete the `FelixShard` family and its configs, re-point the spec pairing check, rewrite `docs/formal/README.md` | 4, 6, Gap 3 | Models only. Every invariant has a row in the hand-off table |
| 9 (#2265) | Tests and docs: hybrid cluster tests, seeds, harness setup, workflow inputs; hybrid pages removed; the invariants page; the size report | 4 to 8 | Tests and docs only |

## Complexity budget

Decision 6 of the engine page says size is reported and is not a pass
criterion. That stands for the gate. This section is what track 6 reports.

"Today" is the plan's starting point. "After track 6" is measured on the
branch of PR 9, with this command, which counts every `.rs` file under the
path and counts files under a `tests/` directory or named `tests.rs` as test
lines (so the Raft engine, `raft/`, is included):

```bash
find <path> -name '*.rs' -print0 | xargs -0 wc -l | grep -v ' total$' |
  awk '{ if ($2 ~ /\/tests\// || $2 ~ /\/tests\.rs$/) t += $1; else s += $1 }
       END { print "non-test", s, "test", t }'
```

Spec and config counts are `ls docs/formal/<pattern> | wc -l`, spec lines
`cat docs/formal/FelixRaft*.tla | wc -l`, and the cluster test lines are
`git diff --shortstat origin/main...HEAD -- crates/testing/felix-cluster/tests`
(and `-- crates/testing/felix-cluster/src` for the harness) on the PR 9 branch.

| Measure | Today | Removed by track 6 | Left for the Raft engine | After track 6 |
| --- | --- | --- | --- | --- |
| `felix-replication/src`, non-test lines | 27,265 | about 21,000 in 19 files, plus the hybrid half of 3 more | Under 12,000 in the crate, transport included | 27,723. PR 4 took it from 51,351 to 27,267 (98 files); the Raft engine has grown since. Not under 12,000 |
| `felix-replication/src`, test lines | 46,844 | most of it | Reported | 35,279. PR 4 removed 44,805 |
| `felix-storage` hybrid state | 2,016 in 4 files | all | 0 | 0. PR 7 deleted `set.rs`, `switch/seal.rs` and `copy_trust.rs` (2,150 lines) and cut the hybrid calls in `ballot.rs`. `ballot` and `replica` stay for Raft |
| Broker service: confirmed reads, promotion gate | 312 in 2 files | all | 0 | 0 |
| Broker service: control-plane lease | 470 in 1 file | none | 470, for in-memory shards | 470 (`cluster/lease.rs`) |
| Broker service: lifecycle and fence | 3,281 | reported | Under half, including the lease gate and reader watch in-memory shards keep | `shards/lifecycle.rs` was 2,288 lines (PR 5 cut the lifecycle and fence from 3,090 to 2,631), and is about 270 once the lifecycle and its open path are deleted. The whole service `src` is 62,386 non-test and 76,781 test lines, from 65,744 and 82,021 before PR 4 |
| Shard protocol specs | 7,994 lines, 8 specs, 426 configs | all | `FelixRaft` and its configs, reported | No `FelixShard` spec or config is left. The `FelixRaft` family is 24 specs, 14,582 lines and 723 configs, of 29 specs and 761 configs in `docs/formal` |
| Hybrid cluster tests | about 7,800 lines, 16 files | all, some ported | Reported | None left: no test skips on Raft, and the skip helpers are gone. PR 9 removed 3,294 lines and added 355 under `felix-cluster/tests` (2 files deleted), and removed 978 lines and added 66 in the harness `src`. The suite's tests are 31,217 lines, from 34,156 |
| Environment variables | 11 hybrid | 11 | 0 | 0. PR 3 retired them; `FELIX_REPLICATION_REBUILD_*` and `FELIX_SHARD_MOVE_BYTES_PER_SEC` followed in PR 4. All are listed in `RETIRED_VARS` |
| Fleet features an operator must finalize for replication | 6 | 6 | 0 | 0 to finalize: a new cluster finalizes its features at the first registration (#1774). Still defined in `felix-common/src/fleet.rs`: `generation_start`, `majority_ack`, `lease_free_reads` and `fenced_caches` in `IMPLEMENTED`, and `joint_fence`, `replica_election`, `peer_election`, `start_holders`, `fences_every_change` and `non_voting` outside it |
| Internal message kinds | 56 | 34 | 20 to 22, plus Raft's own behind one capability | 28 live of 66 numbered, 38 retired, and 15 capability bits retired (PR 7) |
| `docs/replication-design.md` | 5,873 lines | replaced | Under 1,000 | 18 lines, pointing at the v0.7.0 page. The one-engine page is track 7 |

The numbers after the last pull request go in the gate write-up and in the
release notes.

**The invariants page.** Felix has no single page that says what it
promises and what checks each promise. PR 9 adds `docs/invariants.md`: one
row per invariant, with the `FelixRaft` property, the simulator checker,
the history rule and the test that hold it. The hand-off tables above are
its first draft. An invariant with an empty cell is a gap and gets an
issue. The docs-site page `architecture/correctness-evidence.md` links to
it.

## Questions

Each has a recommendation.

1. **Is the hybrid compiled out before it is deleted, or deleted in one
   pull request?** Recommended: one engine at run time first (PR 3), then
   the delete. PR 3 is small and holds every behaviour change, and PR 4 is
   a delete a reviewer can check mechanically.

2. **Do `RECORD_TIMES`, `HEAD_TRIM` and `RECORD_HEADERS` stay as peer
   capabilities?** Recommended: no. Raft messages carry record times,
   trims and headers unconditionally, because every Raft peer is new
   enough. Decided in PR 7: `RECORD_TIMES` and `HEAD_TRIM` are retired.
   `RECORD_HEADERS` stays, because forwards with headers (kinds 51 and 52)
   still go only to an owner that offers it.

3. **Is a removed environment variable an error?** Recommended: no. It is
   reported by name as retired and ignored. Refusing to start over
   `FELIX_INTERNAL_ELECTION=false` in an old manifest helps nobody. The
   retired names leave the registry one release later. The exception is
   `FELIX_SHARD_ENGINE=hybrid`: a broker asked for an engine it no longer
   has refuses to start, so nobody believes they run the hybrid.

4. **Is the size budget enforced?** Recommended: reported, with one
   ratchet. A small check in `task docs:evidence` holds the non-test line
   count of `felix-replication/src` to the number recorded after PR 9 plus
   10%, and raising the number takes a line in the pull request that does
   it. It is cheap, and it makes growth a choice.

5. **When are the `FelixShard` specs deleted?** After the code (PR 8 after
   PRs 4 and 6) and after Gap 3. The client properties modelled only on
   `FelixShard` (Gaps 1 and 2) have their `FelixRaft` models passing
   before PR 3.
