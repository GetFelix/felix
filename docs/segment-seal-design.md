# Segment seal off the append path (design note, #3452)

Status: proposal. No code has changed. File:line references are to
`origin/main` at b1bf37864 unless marked `v0.7.3:`.

## The problem

On the `rf3-64k-b1` gate cell, every segment roll seals the retired segment
inline. The seal's first `fdatasync` takes 2.0 to 3.3 s and flushes 190 to
268 MB of dirty pages. The Raft group's openraft core awaits that append, and
every member reaches the roll at the same index, so the whole group stops for
the duration. The disk is about 60% busy on both sides of the A/B, and head
writes the same bytes per acknowledged record as the baseline (1.00 on rf3,
1.04 on rf1, run 47039367582). The periodic flush takes about 2.5 s on this
disk, so a 256 MiB segment gets roughly one flush before it fills.

## Step 1: what v0.7.3 does at a roll

First, a correction to the premise: v0.7.3 has no Raft data engine.
`FELIX_SHARD_ENGINE` and the `engine` marker do not exist at that tag, and
`gate-perf.yml:47-50` documents an empty `baseline_engine` as "a v0.7.x
hybrid". A v0.7.3 baseline is the hybrid replication running on the same
`DiskLog`.

At a roll, the storage code is the same at both refs:

| | v0.7.3 | main |
| --- | --- | --- |
| Default `rollover_threshold_percent` | 100, background roll off (`v0.7.3:log/config.rs:330`) | 100 (`log/config.rs:387`) |
| Where the inline roll runs | `append_now` on the log's `felix-append` thread, under `append_lock` and the `segments` write lock (`v0.7.3:disk_log/append.rs:236-258`) | the same (`disk_log/append.rs:549-614`, thread at `disk_log.rs:1716`) |
| What the seal does | `sync`, index sync, `set_len`, `sync_data` (`v0.7.3:segment/writer.rs:553-563`) | the same, plus a derived `.known` file written after the sync (`segment/writer.rs:516-540`) |
| Fallback when a background roll is pending | `sync_pending_seal` first (`v0.7.3:disk_log/append.rs:532`) | the same (`disk_log/append.rs:1018`) |

No commit moved the seal under the lock or onto a runtime thread.
`git log -S` finds `before_inline_roll`, `roll_in_background` and
`self.active.seal()` unchanged since the repository reorganisation (#657).
The one nearby change, #3492 (a lone small append runs on the calling task),
explicitly refuses any batch that would roll (`append.rs:581`,
`may_wait == false`), so the seal still runs on `felix-append`.

What changed is who waits for the append:

- **v0.7.3 hybrid.** A publish or a replica apply awaited the append. Leases
  and heartbeats ran elsewhere, so a slow seal delayed that shard's writes
  and nothing else.
- **main, Raft.** openraft runs every log storage call inline on the group
  core (`felix-replication/src/raft/tests/core_stall.rs:1-3`).
  `RaftLogStorage::append` (`raft_log/writer.rs:146`) awaits
  `write_until_taken` (`:319`), which reaches the same inline roll. During
  the seal the core answers no heartbeat, vote or append, and does not
  advance the commit. #3263 took flushes and purges out of that wait; the
  roll is the blocking call left in it.

So restoring v0.7.3's arrangement does nothing, because main already has it.
That does not fully explain why the v0.7.3 side of the A/B shows no stall
of the same size. Its followers roll at the same offsets too. See open
question 1.

## Step 2: the deferred seal

Most of this already exists as the opt-in background roll
(`rollover_threshold_percent < 100`): `roll_in_background` (`append.rs:740`)
swaps in a prepared segment, records the retired file in `pending_seal`, and
seals it on a blocking thread. Every flush syncs `pending_seal` before the
active segment (`flush.rs:70-95, 134-139`), and recovery already repairs an
unsealed retired segment (`recovery/plan.rs:442-522`).

That mode lost on `rf1-1k` (p99 went from 7 to 46 ms). It does nothing to
reduce I/O: the seal thread runs its own full-file `fdatasync` right away,
in parallel with the periodic flush that syncs the same file. The deferred
seal drops that extra sync.

### The change

1. **Prepare the spare early.** Build the next segment (create the file,
   sync the header and the directory: `RollPlan::build`) as soon as the
   previous roll's seal finishes, not when the threshold is crossed. The roll
   itself is then just `commit_roll` (`rollover.rs:120`): a pointer swap
   under the append lock, no fsync.
2. **No seal fsync of its own.** After `commit_roll`, the retired writer goes
   into `pending_seal` (widened from `Arc<File>` to the writer itself) and
   `roll_state` stays `Sealing`. The next flush that syncs the retired file,
   periodic or group commit, already does so before the active one. After
   that sync returns, a follow-up task on the blocking pool finishes the
   seal: index flush, `set_len`, `.known`, `note_sealed_before`,
   `store_snapshot`. Then it clears `pending_seal` and sets `roll_state` to
   `Idle`. Exactly one path finishes the seal, whichever takes the writer out
   of the slot.
3. **At most one pending seal.** If the new segment reaches the overshoot
   ceiling while the previous seal is still pending, the append falls back
   to the existing inline roll. That roll calls `sync_pending_seal` first
   (`append.rs:602`) and finishes the pending seal before sealing the active
   segment.
4. **On by default for Raft logs.** Set a threshold below 100 (for example
   90, with the 100% overshoot already allowed) for `raft_log` configs, and
   rewrite the `rollover_threshold_percent` doc (`log/config.rs:40-67`). Its
   argument against the background roll assumed a second flush. This design
   has none.

### Recovery rule

No format change and no new recovery rule. The existing one covers it,
because the invariants it depends on still hold:

- Only the segment just before the newest can be unsealed, and point 3
  keeps that true. `unsealed_retired` looks only at `sealed_ids.last()`
  (`recovery/plan.rs:463`).
- Recovery learns that a segment was pending from `durable.mark`; there is
  no new flag. A flush records the mark in the active segment only after it has
  synced the retired one (`flush.rs:134-139`, then `note_synced_since`). So
  if the mark points into the retired segment or before it, the retired
  segment may be torn past `synced_through(mark, id)`
  (`durable_mark.rs:70-76`). If the mark points into the active segment, the
  retired segment was synced whole, and any damage to it is fatal.
- The rule: a torn or zero-filled tail, or a clean cut at a record
  boundary, on the newest sealed segment is cut back to its last intact
  record, never below `synced_through`. The newest segment is kept if it
  starts exactly at the cut and deleted otherwise (`cut_unsealed_retired`,
  `recovery/plan.rs:503-522`). Any other damage stays interior corruption.
  This keeps "records are never rewritten": a pending segment only ever gets
  shorter at its unsynced end. Since preallocation uses `KEEP_SIZE`,
  `st_size` is the bytes written, so the cut point is a record boundary or a
  provable tear.

### Why no acknowledged record is lost

- **OnCommit.** An append is acknowledged only after a flush covers it. Every
  flush syncs `pending_seal` before the active segment, so an acknowledged
  record in either segment is on disk. Under OnCommit the retired segment has
  little dirty data anyway: every ack already synced it.
- **Periodic.** Records past the last flush may be lost. That is the
  documented contract, and deferral doesn't widen the window: the bytes are
  still synced by the next flush, as they would be with no roll.
- **Raft Quorum (acknowledged once a majority has written, before fsync).**
  The member's flushed position (`raise_flushed`) and its `raft-marks` log
  mark are raised only from a completed flush, which covers the retired
  segment first. A power cut keeps a prefix no shorter than what was
  reported synced, which is exactly what `FelixRaftWritten.tla:29-30`
  assumes. An unsynced suffix lost on one member is handled as it is today:
  the copy rotates (#2557) and the leader's `match` only counted fsynced
  entries.

### Interactions

- **Sparse index.** It is derived. The retired writer's in-memory index is
  seeded into the read cache at `commit_roll` (`push_sealed`, `rollover.rs:248`). The
  index file is written when the seal finishes, and a missing or short one is
  rebuilt at open.
- **Reads.** These are unchanged. The retired segment is listed as sealed at
  the swap, and its descriptor is exact because preallocation leaves its size
  alone.
- **Retention and offload.** These need a guard. `delete_head_before`
  (`retention.rs:337-356`) and `copy_pending` (`offload.rs:451-477`) skip
  only the active segment. A pending segment could be offloaded and then cut
  by recovery, or deleted while the flush holds its handle. Exclude the
  segment in `pending_seal`. The background roll has the same gap today, but
  its window is one fsync wide.
- **Truncation and a Raft truncate of an uncommitted suffix.** `truncate`
  (`disk_log.rs:2361`) and `reset_to` wait in `fence_rolls`
  (`append.rs:918`) for `roll_state == Idle`. With a deferred seal that wait
  could last a full flush. Instead, `fence_rolls` should finish a pending
  seal itself: `sync_pending_seal`, then the seal tail, then take the fence.
  The cut that follows (`cut_suffix`) may then shorten the formerly pending
  segment, as it can any sealed segment. A truncate happens on a leader
  change, and the core already waits on its fsyncs, so this adds one sync of
  the retired file to an event that is already slow.
- **`seal()`, `open_gap`, Raft purge.** The first two already call
  `sync_pending_seal` (`disk_log.rs:915, 2396`). They change to finish the
  pending seal rather than only sync it. A purge that would remove the
  pending segment finishes it first.
- **Seal failure.** Nothing changes here. A failed sync of the retired file
  goes through `record_flush_failure(had_pending_seal)` and poisons the log
  as a failed roll.

### Tests

Each new test must fail with the change reverted.

- **Power loss (sim fs).** `disk_log/tests/power_loss.rs` already runs
  `{OnCommit, Periodic} x {background roll} x {InOrder, AnySubset}`
  writeback over seeds (`:259, :274`). Add a `deferred_seal` scenario flag,
  and use `ParkedSeal` (`:280`) to cut the power at each step:
  1. after `commit_roll`, before any flush;
  2. after the flush has synced the retired file and before it syncs the
     active one;
  3. after the flush, before the seal tail;
  4. between `set_len` and `.known`;
  5. after `note_sealed_before`.

  The assertions stay as they are: recovery succeeds, every acknowledged
  record is intact, and the result is a gap-free prefix.
- **Recovery plan.** `recovery/tests.rs:311-368, 843-938` already covers a
  torn retired segment, a zeroed slack, rot (fatal), a cut below the mark
  (refused), and keeping a synced active segment. Add a case with the mark in
  the active segment and a torn retired segment, which must be fatal.
- **Ordering.** A test that parks the flush between its two syncs and
  asserts that `durable_upto` and the flushed position have not moved past
  the retired segment's end.
- **Guards.** Retention and offload skip the pending segment. A `truncate`
  issued while a seal is pending finishes the seal and then cuts.
- **Core stall.** Extend `core_stall.rs` with a roll in place of a held
  flush. With the leader's flush thread held for 3 s across a roll, the
  core's longest answer must stay under the heartbeat interval.
- **TLA.** No spec models segments. `FelixRaftWritten.tla` treats the log as
  one sequence with a `synced` prefix, and the recovery rule above keeps
  "a power cut keeps a prefix no shorter than `synced`". No model change is
  needed. The PR carries `Spec-Unaffected` with that reasoning.

### Expected effect and how to measure it

- **`rf3-64k-b1`.** The 2.0 to 3.3 s group stall per roll leaves the append
  path. Each roll costs a pointer swap. The same bytes are still flushed by
  the periodic flush, so disk utilisation should stay about the same. p99
  and p999 should drop to the level between rolls. Throughput may rise a
  little, since the 60% busy disk is not the bound.
- **`rf1-1k`.** This should be neutral. It is the cell where the background
  roll regressed, so it is the acceptance cell. The deferred seal issues no
  more syncs than no roll at all, plus one small metadata sync for `set_len`.
  If p99 still regresses, the cause is the prepare step's two syncs or the
  overshoot, not the seal.
- **How to measure.** `gate-perf.yml` with `cells=rf1-1k,rf3-64k-b1`:
  1. `baseline_ref=v0.7.3` with `baseline_engine` empty (v0.7.3 is hybrid);
  2. a paired run against the main commit the branch forks from, with
     `baseline_engine=raft`, which isolates the change from engine
     differences.

  Before quoting numbers, check the cell log for `engine check` and that the
  threshold was applied. Also compare `segment_roll_total`,
  `segment_roll_background_total` and the `sync_duration_seconds`
  histogram on both sides.

## Open questions

1. **Why v0.7.3 shows no stall of the same size.** The seal code is the same
   at both refs and hybrid followers also roll together. Count rolls and
   seal durations on the v0.7.3 side of 47039367582 (or a rerun) before
   claiming the Raft core is the whole difference.
2. **What caused the background roll's `rf1-1k` p99 regression.** The
   leading guess is the doubled sync, but that is unconfirmed. Overshoot to
   the ceiling (an inline roll) and the prepare step's directory sync are the
   other candidates. Check the run's `segment_roll_total` minus
   `segment_roll_background_total`.
3. **Can a pending seal outlast the next segment's fill?** At about 100 MB/s
   and a 2.5 s flush, a 256 MiB segment plus 100% overshoot gives about 5 s,
   and the seal waits at most two flushes. That is tight. If inline
   fallbacks show up, raise the overshoot for Raft logs before allowing two
   pending seals, which would need a new recovery rule.
4. **Is the `fdatasync` after `set_len` needed?** It only makes the release
   of preallocated blocks durable. Leaving it out is safe for recovery, but
   on ext4 it may force a journal commit (the other half of #3452). It is
   off the append path either way.
