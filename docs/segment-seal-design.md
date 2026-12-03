# Segment seal off the append path (design note, #3452)

Status: proposal; no code has changed. The design targets `FrameLog` and
`FrameStore` as they are on `origin/raft/frame-copy-3359` (97a0d54a6, which
merges `raft/frame-log-switch-3359`, PR #3556). References without a ref
point to that branch. #3359 part (iii) moves every Raft group onto
`FrameStore` and deletes the `DiskLog` Raft backend. After it lands,
`DiskLog`'s roll path (`disk_log/append.rs`, `segments/rollover.rs`,
`SegmentWriter::seal`) no longer runs for Raft groups, so fixing the roll
there would change nothing in 0.8.

## The problem

On the `rf3-64k-b1` gate cell, every segment roll syncs the retired segment
inline. That `fdatasync` takes 2.0 to 3.3 s and flushes 190 to 268 MB of
dirty pages. Every member rolls at the same index, and openraft's core
awaits the append, so the whole group stops. The disk is about 60% busy on
both sides of the A/B, head writes the same bytes per acknowledged record as
v0.7.3 (1.00 on rf3, 1.04 on rf1, run 47039367582), and a periodic flush
takes about 2.5 s on this disk.

`FrameLog` has the same stall in its own code:

- `FrameStore::append` takes `self.log.write()` (`raft_log/frame_store.rs:255`)
  and calls `FrameLog::append`, which rolls between frames once the active
  segment reaches `segment_bytes` (`raft_log/frame_log.rs:473`).
- `FrameLog::roll` (`frame_log.rs:564-578`) runs `self.active.sync()`, a
  full `fdatasync` of the retired segment. It then calls `create_segment`
  (`:1143`), which creates the file and syncs its header and the directory
  (`segment/frame/writer.rs:48-66`).
- The append runs on the blocking pool, and the core awaits it
  (`frame_store.rs:556-566`). For the whole roll, the write lock also
  blocks reads and the capture step of `sync_now` (`:300-305`).

The roll is written this way because recovery relies on "a later segment on
disk means every one before it is whole" (`frame_log.rs:562-563`, and
`docs/storage-format.md`, "A Raft log of frames"). `FrameLog::recover` scans
only the newest segment for a torn tail, and a sealed segment with one fails
the open (`frame_log.rs:224-262`).

For the record, the `DiskLog` roll in v0.7.3 and on main is the same: an
inline seal on the `felix-append` thread under `append_lock`
(v0.7.3 `disk_log/append.rs:236-258`, main `disk_log/append.rs:597-614`),
and no commit moved it. The stall stops the whole group because openraft's
core awaits log storage inline.

## Goal

Keep the `fdatasync` of the retired segment, and any file create or open,
out from under `self.log.write()`. A roll should cost a pointer swap and one
page-cache write.

## Design: a provisional successor

The retired segment's sync moves into the path `FrameStore::sync_now`
already runs off the write lock, which the `cuts` counter guards
(`frame_store.rs:300-330`). Recovery keeps the current invariant (option
(b) in the brief): the new segment does not count as a segment until its
predecessor is synced.

### On disk

- **A spare under a provisional name.** The next segment file is created
  ahead of time as `next.frames.pending`, with `next.fidx.pending` beside
  it. It is preallocated, its directory entry is synced, and its header is
  left blank. Its real name depends on its first index, which is known only
  at the roll.
- **The roll writes the header in place.** At the roll, the 36-byte header
  (first index, base offset, CRC) is `pwrite`n into the spare's open
  descriptor. The spare becomes the active segment, still under its
  provisional name, and the retired segment N goes into a pending slot.
  Nothing is synced.
- **The rename makes N+1 live.** N+1 gets its real name (`<first>.frames`)
  only after N has been synced whole, so a live name is the on-disk proof
  that N was complete.

### Recovery rule

`FrameLog::open` (`frame_log.rs:171`) first deletes every `*.pending` file
and syncs the directory, then runs as today:

- **A pending N+1.** Recovery deletes it. N becomes the newest live segment,
  its torn tail is cut by the existing newest-segment rule, and the reopen
  syncs it (`writer.rs:99-104`).
- **A renamed N+1.** N was synced whole before the rename, so the invariant
  holds and N+1 is scanned as the newest segment, as today.
- **An unused spare.** It is deleted the same way.

`segment_firsts` (`:1175`) already skips names it cannot parse, so the
delete has to be an explicit step, or a provisional file would stay in the
directory forever. The on-disk bound is the directory entry itself. No mark
file and no format change are needed, and nothing ever cuts a non-last live
segment.

### The flush sequence

`sync_now` captures the active `SyncPoint` and the pending slot (N's file
handle and a roll sequence number) under one read lock. Then, off the lock:

1. `sync_data(N)`.
2. Sync the active N+1 up to the captured point. This sync covers N+1's
   header, and it must run before the rename so that a live N+1 never has
   an unwritten header.
3. Under a seal lock, check that the slot still holds the captured
   sequence, that both syncs succeeded, and that the log is not poisoned.
   Then rename `.frames.pending` and `.fidx.pending` to their real names
   and `sync_dir`.
4. Under the write lock, check `cuts` as today, clear the slot, call
   `synced_by`, and raise `durable`.

Without a pending slot the flush is today's flush. The guards carry over
from the reviews of the `DiskLog` version:

- **Only a flush that captured the slot may finish the seal.** A flush F0
  that captured no slot started before the roll, and its sync of N can race
  N's last writes. If F0 renamed N+1, a power cut could leave N torn behind
  a live N+1, and the open would refuse the log.
- **Only a successful flush on a healthy log renames.** Linux reports a
  writeback error once. After `sync_data(N)` fails, the log is poisoned
  (`poison_on`), and a later `sync_data(N)` could return Ok without the data
  reaching the disk. A poisoned log never renames.
- **`durable` rises only after step 3.** Until then no entry in N+1 is
  reported durable, so deleting a pending N+1 at open loses nothing that
  was reported.

When it sets the pending slot, the roll requests a flush on the blocking
pool instead of waiting for the next periodic tick (`sync_every`, `:810`).
A seal then finishes about one flush after its roll.

### Why no acknowledged entry is lost

- **OnCommit.** The callback fires once `durable` covers the entry
  (`sync_through`, `:370`). For an entry in N+1, that means step 3 is done:
  N is synced, and N+1 is live and synced up to the point. For an entry in
  N, step 1 synced N, and the pending N+1 holds nothing that was reported.
- **Periodic.** Unsynced entries may be lost, as the contract already says.
  The cut lands at the last flush, where it would land with no roll.
- **Quorum on a written majority.** The callback fires at the write, but
  `flushed` and the `raft-marks` log mark rise only from `durable`, through
  the progress hook (`:325-328`). A power cut keeps a prefix no shorter than
  `durable`: a deleted pending N+1 held nothing above it, and a torn N is
  cut at or above it. An unsynced suffix lost on one member is handled as
  it is today: the copy rotates.

### Building the spare off the core path

Each roll starts building the next spare on the blocking pool: create,
preallocate and `sync_dir`, with no header, since the roll writes it. This
takes `create_segment` off the roll path. A crash leaves at most one unused
spare, which the open deletes. If a roll finds no spare ready, it falls back
to today's `create_segment` on the roll path, which costs the header and
directory syncs but still skips the sync of N. That happens only when
building a spare takes longer than filling a segment.

### The bounded fallback

At most one seal is pending. While one is, the active segment may grow past
`segment_bytes` up to a ceiling of `segment_bytes x (1 + overshoot)`. The
overshoot is sized from the log's flush p99 (`write_rate x 2 x flush p99`,
capped), and each append that reaches the ceiling is counted. At the
ceiling, the append waits for the pending seal's flush, which the roll has
already started. It never syncs or seals anything itself.

The worst-case wait is the rest of that flush: N's remaining dirty data
plus N+1's dirty data up to its point, at most about
`segment_bytes x (2 + overshoot)`. That can be longer than today's 2.0 to
3.3 s seal, so the overshoot sizing is there to make it rare. The stall it
replaces is paid on every roll.

### Truncate, purge, reset, epochs

All of these take the seal lock before they touch a pending segment.

- **Truncate** (Raft's cut of an uncommitted suffix, `frame_store.rs:600`,
  `truncate_after` at `frame_log.rs:588`).
  - A cut below N+1's first index deletes the pending N+1, cuts and syncs
    N as today, and clears the slot. The seal is then moot.
  - A cut at or past N+1's first index finishes the seal first (steps 1 to
    3), then cuts N+1 as today. Otherwise `truncate_after`'s
    `synced = last` (`:658`) would claim entries in N+1 that are not
    durable.

  The core waits on this, but only on a leader change in the window of
  about one flush after a roll.
- **Purge** (`trim_before`, `:673`, and `purge_through`,
  `frame_log.rs:690`). Purge stops before a pending segment and removes it
  on a later purge, after its seal. openraft's purge is lazy, so this costs
  only disk space, and the seal's file handle never points at a removed
  segment.
- **`reset_to` and `restart_at`** (`frame_store.rs:624`,
  `frame_log.rs:716`). They empty the slot and delete the pending file with
  the rest. The new segment is created and synced before the old ones go,
  as today.
- **`start_epoch`** (`frame_log.rs:506`). It finishes any pending seal and
  keeps its inline roll; re-forms are rare.
- **Close.** The final sync finishes the seal.

## What changes

The change stacks on part (iii):

- `segment/frame/writer.rs`: split `FrameWriter::create` into a blank
  create (no header, directory entry synced) and an `activate` that
  `pwrite`s the header.
- `segment/frame.rs`: names and parsing for `.pending` files.
- `raft_log/frame_log.rs`:
  - `FrameLog` gains `spare` and `pending: Option<PendingSeal>`.
  - `append` checks the ceiling, and `roll` uses the spare and syncs
    nothing.
  - `sync_point` also captures the slot, `synced_by` takes the sequence,
    and a new `finish_seal` does the rename.
  - `open` deletes `*.pending`.
  - `truncate_after`, `purge_through`, `restart_at` and `start_epoch`
    follow the rules above.
- `raft_log/frame_store.rs`:
  - `Inner::sync_now` runs the four-step sequence.
  - `Inner::append` starts the spare build and requests a flush after a
    roll.
  - `truncate`, `reset_to` and `trim_before` take the seal lock.
- Docs: in `docs/storage-format.md`, "A Raft log of frames", the "a segment
  is synced before the next is created" bullet becomes the provisional-name
  rule. The frame rollover text in `docs/durable-storage.md` changes to
  match.

## Tests

Each test must fail with its guard reverted. They extend the sim-fs
power-cut suites in `raft_log/frame_store/tests/crash_points.rs` and
`raft_log/frame_log/tests/crash_points.rs`.

- **A power cut at each step.** Under OnCommit and Periodic, with
  any-subset writeback, cut the power:
  1. after the roll;
  2. after step 1;
  3. after step 2;
  4. after the rename, before `sync_dir`;
  5. after step 4.

  The open must succeed, every entry whose callback fired or that `flushed`
  named must survive, and what is kept must be a prefix. Two reverts must
  make it fail:
  - Remove the open's `*.pending` delete. A never-renamed N+1 is then left
    behind.
  - Move the rename before step 2. A live N+1 can then have an unwritten
    header.
- **A flush from before the roll.** Park F0 after its capture and before
  its sync. Append, roll, append again, release F0, and cut the power. With
  the sequence check removed, F0 renames N+1 over a torn N and the open
  fails.
- **A failed sync.** Make `sync_data(N)` fail once and then return Ok, as
  Linux does. The log must be poisoned with N+1 still pending. With the
  success or poison check removed, N+1 is renamed, and a power cut leaves a
  torn N behind it.
- **Truncate against a parked seal.** With the seal parked between steps 1
  and 3, truncate below N+1 and at or past it, then cut the power. Without
  the seal lock, either the rename brings back a segment the truncate
  removed, or `synced` claims entries that are not durable, and the prefix
  check fails.
- **No sync on the roll path.** Have sim fs delay `sync_data` of segment
  files by 3 s, and append across a roll. The rolling append must return
  within the inline-append budget while the delay holds. With the inline
  `active.sync()` restored in `roll`, it waits 3 s. A `FrameStore` version
  of `core_stall.rs` checks that the leader's core keeps answering across
  the roll.
- **A prebuilt spare.** Count file creates under the write lock during a
  roll. There must be none when a spare is ready, and building the spare at
  the roll fails the test.
- **The fallback.** Fill a segment to the ceiling with the seal parked. The
  append must wait, issue no sync of its own, and finish once the seal is
  released.
- **TLA.** No spec models frame segments or their recovery. The mentions of
  frames in `FelixRaftReform.tla` and `FelixRaftRestoreRepeated.tla` are
  about entry stamping and backup points. `FelixRaftWritten.tla:29-30`
  treats the log as one sequence where "a power cut keeps a prefix no
  shorter than `synced`". This design keeps that property, so no model
  change is needed.

## Expected effect and how to measure it

- **`rf3-64k-b1`.** The 2.0 to 3.3 s group stall per roll leaves the
  append. The flush still syncs the same bytes, so disk utilisation should
  stay about the same, and p99 and p999 should fall to the level between
  rolls.
- **`rf1-1k`.** This is the acceptance cell, because the earlier `DiskLog`
  background roll regressed it (p99 went from 7 to 46 ms). This design adds
  one rename and one `sync_dir` per roll, both off the append path, and no
  extra data sync.
- **How to measure.** Run `gate-perf.yml` with `cells=rf1-1k,rf3-64k-b1`
  twice:
  1. against `baseline_ref=v0.7.3` with `baseline_engine` empty (v0.7.3 is
     hybrid and has no Raft engine);
  2. paired against the part (iii) commit the change stacks on, with
     `baseline_engine=raft`.

  Before quoting numbers, check each cell log's `engine check`. Compare
  roll counts, ceiling fallbacks and sync durations on both sides.

## Open questions

1. **Why does v0.7.3 show no stall of the same size?** Its seal code is the
   same, and hybrid followers also roll together. Count rolls and seal
   durations on the v0.7.3 side before assuming the Raft core explains the
   whole difference.
2. **How slow is the rename's `sync_dir` on ext4?** There it is a journal
   commit, the other half of #3452. It runs off the append path, but each
   roll delays `durable` for entries in N+1 by one commit. Measure it.
3. **Can a seal finish before the next segment fills?** With about
   100 MB/s of writes and a 2.5 s flush, the margin is thin. The overshoot
   sizing and the fallback counter will show how often it fails.
