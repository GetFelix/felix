# Segment seal off the append path (design note, #3452)

Status: implemented on `raft/frame-seal-3452`. The design targets `FrameLog` and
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

The `DiskLog` roll in v0.7.3 and on main is the same: an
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
(`frame_store.rs:300-330`). The new segment N+1 lives under a provisional
name until its predecessor N is synced, so a live name still means "every
segment before me is whole".

### On disk

- **Provisional files.** A provisional segment is
  `pending-<n>.frames`, with `pending-<n>.fidx` beside it. `<n>` comes from
  a counter in the open `FrameLog`, so a spare build and a fallback create
  never pick the same name. `segment_firsts` (`frame_log.rs:1175`) does
  not parse these names, so they never count as segments.
- **The spare.** The next segment is created ahead of time under a
  provisional name: preallocated, directory entry synced, header blank.
  Its real name depends on its first index, which is known only at the
  roll.
- **The roll writes the header in place.** At the roll, the 36-byte header
  (first index, base offset, CRC) is `pwrite`n into the spare's open
  descriptor. The spare becomes the active segment, still under its
  provisional name, and N goes into the pending slot. Nothing is synced.
- **The rename makes N+1 live.** N+1 gets `<first>.frames` only after N is
  synced whole.

### Reads while a seal is pending

`segments()` (`frame_log.rs:872-890`) builds the active segment's path from
its first index, and `read_from` (`:769-790`) opens that path. Under a
provisional name that is ENOENT, a fatal storage error, on the leader
reading fresh entries to replicate. So `FrameLog` keeps the active
segment's current path in a field, and `segments()` uses it. The roll sets
it to the provisional path. The rename and the field update both happen
under `log.write()`, and readers hold `log.read()`, so a reader sees one
name or the other, always the one on disk. Every other place that names
the active segment with `segment_path` (`truncate_after`, `:626-650`) uses
the field too.

### Recovery rule

A process crash (OOM, `kill -9`) keeps everything that was written: the
kernel has it. In Periodic and Quorum modes `written_commit()`
(`frame_store.rs:350`, `:569-586`) acknowledges an entry once it is
written, and openraft commits on a written majority. Every member rolls at
the same index, so deleting a pending N+1 at open would, after a majority
process crash, delete committed entries from all of them. Nothing would
report it: the gate (`raft_copy/gate.rs:1-13`) rotates a copy only on a
root that went back, not on a process crash, and `load_committed`
(`frame_store.rs:836-870`) silently lowers the commit id to the log's end.
So the open keeps a provisional N+1 when the evidence says N is whole.

`FrameLog::open` (`frame_log.rs:171`), before it lists segments:

1. Lists the provisional files. It considers keeping one only if exactly
   one `pending-<n>.frames` has a header that decodes with a valid CRC,
   and deletes blank spares and every other provisional file. It reads
   only each file's header, and a read error fails the open: a file it
   cannot read may be N+1 with written entries.
2. Takes N, the newest live segment, and runs the newest-segment scan on
   it (`scan_segment`, `follows`, `underived`, as at `:243-245`). The
   pending N+1 is kept only if all of these hold:
   - the scan found no torn tail (`torn_tail` is `None`): every frame's
     CRC checks out, the frames run contiguously from N's header, and the
     last one ends at EOF;
   - N holds at least one frame (a roll never retires an empty segment,
     `:471-473`);
   - N's last index + 1 equals N+1's header `first_index`;
   - `derived` of N's last frame header equals N+1's header
     `base_offset`.
3. If N+1 is kept: `sync_data(N)`, sync N+1, rename `pending-<n>.frames`
   to `<first>.frames`, delete `pending-<n>.fidx` (indexes are derived and
   the newest-segment scan rebuilds it), `sync_dir`. Only then
   does the open go on as today, with N+1 as the newest segment and any
   torn tail in N+1 cut by the existing rule.
4. Otherwise N+1 is deleted and the directory synced. N is the newest
   segment and is opened as today; its reopen syncs it
   (`segment/frame/writer.rs:99-104`).

A crash in the middle of step 3 is safe: N was synced before the rename,
so a renamed N+1 meets the live-name rule, and an unrenamed one is checked
again on the next open.

Why each case keeps what it promised:

- **Process crash.** The page cache holds N whole and N+1's header, so the
  check passes and every written entry survives. This is what
  `FelixRaftWritten.tla` assumes (`:27-28`, and `Crash` at `:444-448`
  leaves `log` unchanged).
- **Power cut, N torn.** The flush syncs N+1 only after N (steps 1 and 2
  below), so N+1 was never synced. It is deleted, and N's torn tail is cut. Nothing above
  `durable` was promised on disk: under OnCommit no callback fired for it,
  and under Periodic and Quorum the power-loss contract already allows
  losing an unsynced suffix, and the copy rotates as it does today.
- **Power cut, N whole on disk.** N+1 is kept with whatever prefix of it
  reached the disk; the newest-segment scan cuts the rest. The result is a
  prefix no shorter than `durable`.

Every delete of a provisional file outside the open (truncate, `reset_to`,
`restart_at`) syncs the directory before it returns, so a deleted N+1 can
never come back for the keep rule to judge. A header field, such as the
term of N+1's first entry checked against N's tail, would also work, but
the directory sync needs no format change,
it matches what `remove_segment` already does for live segments
(`frame_log.rs:1163-1171`), and it costs one directory sync on a leader
change, which is rare.

The old "unfinished" check (`frame_log.rs:970`) stays for live segments
created by `reset_to` and `restart_at`, and runs before step 1. A crash
inside `restart_at`'s segment create leaves a headerless newest segment,
and N must be the segment before it, or a pending N+1 is judged against an
empty file and deleted.

### The flush sequence

Lock order, everywhere: `sync_turn` or `trims`, then `spare_build`, then
`fence`, then `syncing`, then the seal lock, then `log`. The first two are
async locks, so a task takes them before any of the others. A flush
holds `syncing` shared across its sync of N, until a
failure has poisoned the log, and the rename takes it exclusively before
the seal lock, so truncation and purges never wait out another flush's
fsyncs. It covers only N's sync, which the live-name rule needs. N+1's
sync is not covered: a flush whose caller went away can take N+1's
one-time EIO while another flush's sync passes and raises `durable`, and a
power cut then loses acknowledged entries. That is the overlapping-flush
case `sync_turn` prevents except after a dropped future, tracked in
#3578. The exceptions finish a seal themselves: a truncation at or past
N+1's first entry and an epoch start take `syncing` exclusively too,
before the seal lock, and check the poison under it.
Nothing takes the seal lock while holding `log`, and nothing takes
`sync_turn` while holding either.

Every change the store makes to its directory (an append and the roll it
may start, a rename, a truncation, a reset, a purge, an epoch start, a
spare build, a vote or commit-id save) holds a shared `fence` from its
poison check until the change is done. `RaftStore::poison` sets the poison
and then takes the fence exclusively, so once it returns nothing changes
the directory. A crash test poisons the store and reboots the simulated
disk right away. Without the fence, a writer that had passed its check
could change the rebooted disk, for example by giving a live name to a
provisional segment whose header never arrived. Only `sync_turn`,
`trims` and `spare_build` are taken before the fence, and no thread takes
it twice. A poison can wait out one
fsync, such as a truncation's. A poison from inside the store never takes
the fence.

`sync_now` captures the active `SyncPoint`, the pending slot (N's file
handle and a roll sequence number) and `cuts` under one `log.read()`
(`frame_store.rs:302-306`). Then, with no lock held:

1. `sync_data(N)`.
2. Sync the active N+1 up to the captured point. This covers N+1's header,
   so a live N+1 never has an unwritten header.
3. Take the seal lock. Check that the slot still holds the captured
   sequence, that both syncs succeeded, and that the log is not poisoned.
   Under `log.write()`, rename `pending-<n>.frames` and `.fidx` to their
   real names, update the active path field and mark the slot renamed.
   The poison check and the rename both run inside the store's fence (see
   below), so a poison either stops the rename or waits for it to finish.
   Release `log` and the seal lock.
4. `sync_dir`, with no lock held. It is a journal commit on ext4, and
   truncate and purge take the seal lock on the core path, so neither
   waits on it.
5. Under `log.write()`, check `cuts` as today and that the slot still holds
   the captured sequence, then clear the slot, call `synced_by`, raise
   `durable`, and publish the seal's sequence on a `sealed` watch. Release
   `log`, call the progress hook, and start building the next spare.

A slot marked renamed still counts as pending until step 5 clears it: the
rename may not be on disk yet. A power cut then leaves N+1 provisional,
and the keep rule keeps it because N was synced in step 1. So purge must
not remove N, and a truncate at or past N+1 runs `sync_dir` itself before
it cuts N+1.

Without a pending slot the flush is today's flush and takes no seal lock.
The guards carry over from the reviews of the `DiskLog` version:

- **Only a flush that captured the slot may finish the seal.** A flush F0
  that captured no slot started before the roll, and its sync of N can race
  N's last writes. If F0 renamed N+1, a power cut could leave N torn behind
  a live N+1, and the open would refuse the log.
- **Only a successful flush on a healthy log renames.** Linux reports a
  writeback error once. After `sync_data(N)` fails, the log is poisoned
  (`poison_on`), and a later `sync_data(N)` could return Ok without the data
  reaching the disk. A poisoned log never renames.
- **`durable` rises only after step 4.** Until then no entry in N+1 is
  reported durable.

When it sets the pending slot, the roll requests a flush instead of
waiting for the next periodic tick (`sync_every`, `:810`). A seal then
finishes about one flush after its roll.

The requested flush is an ordinary `sync_through`, so it takes `sync_turn`
like every other flush, and two flushes normally never run the sequence at
once. One can still overlap another: `sync_turn` is released when the
caller's future is dropped, while the flush it started goes on in its
blocking task. So step 3 may find the slot already marked renamed. It then
renames nothing and still runs its own step 4 before step 5. Every flush that raises `durable` past N has itself synced the
directory after it saw the rename, so `durable` never rises on a rename
that is not yet on disk. A flush that finds the slot cleared at step 3
(finished by another flush, or given up by a truncation) stops there and
raises nothing.

### Building the spare off the core path

Step 5 starts building the next spare on the blocking pool: create
`pending-<n>.frames`, preallocate, `sync_dir`, no header. The builder
installs it under `log.write()` if no spare is there, and deletes it
otherwise. If a roll finds no spare, it creates one itself under a fresh
provisional name and writes the header, with no syncs at all: step 2
syncs the header and step 4 syncs the directory entry. It never calls
`create_segment` (`frame_log.rs:1143`), which would give N+1 a live name
before N is synced, so a power cut could leave N torn behind a live N+1
and the open would refuse the log (`:224-262`). The fallback costs a
create and a preallocate under the lock, and still skips the sync of N.

### The bounded fallback

At most one seal is pending. While one is, the active segment may grow past
`segment_bytes` up to a ceiling of `segment_bytes + overshoot`. The
overshoot is twice the most written to the new segment while one of the
last 32 seals was pending, kept between a quarter of a segment and a whole
one. That sample is `write_rate x flush time` measured directly, so the log
needs no rate estimate or flush-latency histogram, and the largest of 32
recent seals stands in for a p99. Each append that reaches the ceiling
counts in `felix_storage_raft_log_seal_ceiling_total`, and each roll that
finds no spare in `felix_storage_raft_log_roll_fallback_total`.

The wait at the ceiling holds no lock and no blocking worker. The flush
needs `log` to capture and to rename, and under sim
`felix_common::blocking::spawn` is a plain task on the one runtime
(`felix-common/src/blocking.rs`), so a blocking wait there could keep the
releasing flush from ever running. `FrameLog::append` writes frames until
the next one would need a second roll while a seal is pending, and returns
the frames it did not write with the pending sequence. `Inner::append`
(`frame_store.rs:246-290`) calls `moved` and returns them from the
blocking closure. The async `append_pending_at_timed` (`:556-566`) awaits
the `sealed` watch for that sequence (or the log being poisoned or
stopped), then spawns the second half, which takes `log.write()` again and
appends the rest. The append
issues no sync and seals nothing itself. openraft does not run another
append or a truncate on the same log while this one is outstanding, so
the split is invisible to it. A failure in the second half is handled as a
partial append today: the log is poisoned.

The wait is bounded at 100 ms per pending seal, and only a leader waits
(#3666). openraft's
core awaits the append, so a wait as long as the seal's flush, about 7 s
on `rf3-64k-b1` when the disk fell behind, held back the leader's
heartbeats and cost it the leadership. A follower's core waiting the same
way stops answering the leader, so a follower does not wait at all: the
group tells its log whether it leads (`FrameStore::set_leading`). If the
seal is still pending when the wait ends, or at once on a follower, the second
half writes every remaining frame into the active segment, past the
ceiling (`FrameLog::append_past_ceiling`), and counts in
`felix_storage_raft_log_ceiling_passed_total`. It still never rolls a
second time while a seal is pending, so the live-name rule and the
recovery rule are unchanged. Once an append has written past for a seal,
later appends write past it inline, without stopping at the ceiling,
until that seal lands (`Inner::passed_seal`). So a seal of several seconds
costs the leader one wait of at most 100 ms, not a wait or a flush request
on every append. This wait is a
backstop: a leader paces its writes to its disk before they reach openraft
once half the overshoot is unsynced and would take over 500 ms to sync, so the active segment stays short of
the ceiling, and the store starts writeback every 16 MiB written, so the
seal's flush has less left to do. See `docs/storage-performance.md`, "A
Raft leader paces its writes to its disk, off the Raft core".

### Truncate, purge, reset, epochs

All of these take the seal lock before `log.write()`
(`frame_store.rs:603`, `:627`, `:663`, `:679` today take `log` first).

- **Truncate** (Raft's cut of an uncommitted suffix, `frame_store.rs:600`,
  `truncate_after` at `frame_log.rs:588`).
  - A cut below N+1's first index deletes the pending N+1 and syncs the
    directory, then cuts and syncs N as today and clears the slot. A flush
    that captured the slot then fails its sequence check at step 3. The
    directory sync is what makes the delete stick. Without it, a new
    leader can refill N up to N+1's old first index, a power cut can undo
    the unlink, and the keep rule would accept the old N+1, putting
    truncated entries back behind entries of a newer term.
  - A cut at or past N+1's first index finishes the seal first (steps 1
    to 5 inline, or only `sync_dir` if the slot is already renamed), then
    cuts N+1 as today. Otherwise `truncate_after`'s `synced = last` (`:658`) would
    claim entries in N+1 that are not durable.

  The core waits on this, but only on a leader change in the window of
  about one flush after a roll.
- **Purge** (`trim_before`, `frame_store.rs:673`, and `purge_through`,
  `frame_log.rs:690`). Purge stops before N until step 5 clears the slot,
  renamed or not, and removes it on a later purge. openraft's purge is lazy, so this costs only
  disk space, and the seal's file handle never points at a removed
  segment.
- **`reset_to` and `restart_at`** (`frame_store.rs:624`,
  `frame_log.rs:716`). They empty the slot and delete the provisional files
  with the rest, and sync the directory before returning. The new segment is created and synced before the old ones
  go, as today.
- **`start_epoch`** (`frame_log.rs:506`). It finishes any pending seal and
  keeps its inline roll; re-forms are rare.
- **Close.** The final sync finishes the seal. `copy_frame_log` runs on a
  closed log, so it never sees a provisional file.

### Why no acknowledged entry is lost

- **OnCommit.** The callback fires once `durable` covers the entry
  (`sync_through`, `frame_store.rs:370`). For an entry in N+1 that means
  step 4 is done. For an entry in N, step 1 synced N.
- **Periodic and Quorum, process crash.** These acknowledge at the write
  (`written_commit`, `frame_store.rs:350`). The recovery rule keeps N+1,
  so every written entry survives.
- **Periodic and Quorum, power cut.** `flushed` and the `raft-marks` log
  mark rise only from `durable`, through the progress hook (`:325-328`). A
  power cut keeps a prefix no shorter than `durable`, as shown above. An
  unsynced suffix lost on one member is handled as today: the copy
  rotates.

### The TLA model

The model needs no change, since no spec models frame segments. `FelixRaftWritten.tla`
treats each log as one sequence with two promises: a process crash keeps
all of `log` (`:27-28`, `Crash` at `:444-448`), and a power cut keeps a
prefix no shorter than `synced` (`:29-30`). The implementation's `durable`
is `synced`. The recovery rule keeps both promises, as argued under
"Recovery rule": under a process crash the check always passes, so `log`
is kept whole, and under a power cut what is kept is a prefix no shorter
than `durable`. The segment split, the provisional name and the rename are
below the model's level of detail.

## What changes

The change stacks on part (iii):

- `segment/frame/writer.rs`: split `FrameWriter::create` into a blank
  create (no header, directory entry synced) and an `activate` that
  `pwrite`s the header.
- `segment/frame.rs`: names and parsing for provisional files.
- `raft_log/frame_log.rs`:
  - `FrameLog` gains `spare`, `pending: Option<PendingSeal>`, the active
    path field and the provisional-name counter.
  - `segments()` and `truncate_after` use the active path field.
  - `append` writes up to the ceiling and returns the rest; `roll` uses
    the spare (or a provisional fallback) and syncs nothing.
  - `sync_point` also captures the slot, `synced_by` takes the sequence,
    and a new `finish_seal` does the rename.
  - `open` runs the recovery rule.
  - `truncate_after`, `purge_through`, `restart_at` and `start_epoch`
    follow the rules above.
- `raft_log/frame_store.rs`:
  - `Inner::sync_now` runs the five-step sequence.
  - `Inner::append` waits at the ceiling with no lock held, starts the
    spare build and requests a flush after a roll.
  - `truncate`, `reset_to`, `trim_before` and the epoch path take the seal
    lock before `log`.
- Docs: in `docs/storage-format.md`, "A Raft log of frames", the "a segment
  is synced before the next is created" bullet becomes the provisional-name
  rule, with the open's keep check. The frame rollover text in
  `docs/durable-storage.md` changes to match.

## Tests

Each test must fail with its guard reverted. They extend the sim-fs
suites in `raft_log/frame_store/tests/crash_points.rs` and
`raft_log/frame_log/tests/crash_points.rs`.

- **A power cut at each step.** Under OnCommit, Periodic and Quorum, with
  any-subset writeback, cut the power:
  1. after the roll;
  2. after step 1;
  3. after step 2;
  4. after the rename, before `sync_dir`;
  5. after step 5.

  The open must succeed, every entry whose callback fired under OnCommit
  or that `flushed` named must survive, what is kept must be a prefix, and
  the directory must hold no provisional file after the open (checked
  with `read_dir`, since `segment_firsts` would skip a leftover). Reverts
  that must make it fail:
  - Remove the open's delete of a provisional file that fails the check.
    The directory assertion fails.
  - Keep a pending N+1 without the torn-tail or boundary check. With N
    torn, the open then refuses the log.
  - Move the rename before step 2. A live N+1 can then have an unwritten
    header.
- **A process crash at each step.** Under Periodic and Quorum, at the same
  five points, plus during a spare build: drop the `FrameStore` without
  `close`, keep every written byte, and reopen. Every entry that
  `commit_now` acknowledged through `written_commit` must be present, and
  the reloaded commit id must not be lower than the one saved. Replacing
  the keep rule with an unconditional delete must fail both the Periodic
  and the Quorum test.
- **Reads during a pending seal.** With the seal parked between steps 2
  and 3, `read_held` and `read_from_offset` across N+1 must return its
  entries, and must keep doing so while the rename runs. With `segments()`
  building the path from the first index, they get ENOENT.
- **A flush from before the roll.** Park F0 after its capture and before
  its sync. Append, roll, append again, release F0, and cut the power. With
  the sequence check removed, F0 renames N+1 over a torn N and the open
  fails.
- **A failed sync.** Make `sync_data(N)` fail once and then return Ok, as
  Linux does. The log must be poisoned with N+1 still provisional. With the
  success or poison check removed, N+1 is renamed, and a power cut leaves a
  torn N behind it.
- **Truncate against a parked seal.** With the seal parked between steps 1
  and 3, truncate below N+1 and at or past it, then cut the power. Without
  the seal lock, either the rename brings back a segment the truncate
  removed, or `synced` claims entries that are not durable, and the prefix
  check fails. The same test with the flush parked inside step 3 checks
  the lock order: it must finish within a timeout, and taking `log` before
  the seal lock in truncate makes it hang.
- **The ceiling.** Under sim, fill a segment to the ceiling with the seal
  parked before step 3. The append must wait, issue no sync of its own, and
  finish once the seal is released. With the wait moved back under
  `log.write()`, or into the blocking closure, the flush cannot run and
  the test times out.
- **A truncated N+1 stays gone.** Roll, truncate below N+1's first index,
  append under a newer term until N ends exactly at N+1's old first index,
  then cut the power with unsynced directory changes lost. The reopened log
  must hold only the newer-term entries above the cut, and no old entry.
  With the truncate's directory sync removed, the old N+1 comes back and
  the keep rule accepts it.
- **Purge and truncate do not wait on `sync_dir`.** Have sim fs delay
  `sync_dir` by 3 s during step 4. A truncate and a purge must take the
  seal lock and return without waiting for it. With the seal lock held
  across step 4, they wait 3 s.
- **The fallback without a spare.** Roll with no spare ready, then cut the
  power before step 2. The open must succeed. With the fallback using
  `create_segment`, N is torn behind a live N+1 and the open fails.
- **No sync on the roll path.** Have sim fs delay `sync_data` of segment
  files by 3 s, and append across a roll. The rolling append must return
  within the inline-append budget while the delay holds. With the inline
  `active.sync()` restored in `roll`, it waits 3 s. A `FrameStore` version
  of `core_stall.rs` checks that the leader's core keeps answering across
  the roll.
- **A prebuilt spare.** Count file creates under the write lock during a
  roll. There must be none when a spare is ready.

### As built

The tests are in `raft_log/frame_store/tests/seal.rs`,
`raft_log/frame_store/tests/crash_points.rs` and
`raft_log/frame_log/tests/crash_points.rs`. Where they differ from the list
above:

- The seal tests also run `FsyncMode::None` with written commit. No
  broker's Raft log runs `None`: `raft_fsync_mode` in
  `services/felix-broker-service/src/shards/raft.rs` gives it `Periodic`
  instead. These runs repeat the written-commit cases `Periodic` already
  covers. They are redundant coverage, not a `Quorum` test.
- The ceiling test runs on a runtime with one blocking thread. The
  simulator's clock is global to the process, so a unit test cannot install
  it; one blocking thread fails the same way when the wait holds a worker.
- The test that purge and truncate do not wait on `sync_dir` stops the
  flush at step 4 with a test gate instead of a 3 s simulated delay. Sim fs
  can delay flushes (`sim_fs::slow_flushes`), which the roll-path test
  uses, but a delayed directory sync would also slow the truncation's own.
- The core-stall check runs at the store: a read keeps answering while an
  append rolls with every file sync taking 3 s. A `FrameStore` version of
  `felix-replication`'s `core_stall.rs` needs groups to open on
  `FrameStore`, which is #3359 part (iii).
- Provisional files count as segments in sim fs, so an armed power cut
  tears appends to them too.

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
