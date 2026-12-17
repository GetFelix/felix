# Durable Storage Performance

What durability costs, measured rather than argued, plus the regression budget
the durable log is held to.

Reproduce everything here with:

```sh
scripts/bench-durable-log.sh results.jsonl
```

## How the log is built for speed

Seven techniques, each taken from a log-structured engine that has already paid
for the lesson. They are listed in rough order of how much they matter.

### 1. Group commit, the single largest lever

An `fsync` flushes the *whole file*, not one caller's bytes. So when N appends
are in flight, one flush can satisfy all N. Every appender contends for the same
flush lock; the winner flushes, and the losers wake to find their target already
durable and return without flushing again.

Measured below: 253 durable appends/second at concurrency 1, 14,387 at
concurrency 64. Same code, same disk, **57× the throughput**, purely from not
making each append buy its own device flush.

This is the mechanism behind PostgreSQL's `commit_delay`, MySQL's binlog group
commit, and RocksDB's WAL group commit. `felix_storage_sync_batch_appends`
reports the fan-in actually achieved, in records per flush (a client batch of N
records counts N). A value near 1 under concurrent single-record load means
appends are serialising on the device and something has regressed.

On a Raft shard the publish lane also merges publishes before they reach the
log. The plain publishes queued behind one are
proposed with it as one batch: one proposal, one openraft write, one commit
wait and one delivery for up to 64 publishes or 1 MiB, instead of one of each
per publish (`docs/per-shard-raft.md`, "Publishes queued on one lane are one
proposal").

### 2. One `write` per batch, not per record

Records are encoded into a reusable staging buffer and handed to the kernel in a
single `write`. At 128-byte payloads the syscall, not the copy, is what costs,
which is why batching 16 records per append is worth 4.8× to 16× the throughput
of batching one, across every row below. The gain is largest under `on_commit`
(13–16×), where a batch amortises a device flush as well as a syscall, and
smallest for a single `none` publisher (4.8×), where there was little syscall
overhead to remove in the first place.

### 3. Writes and flushes are separate operations

A `write` lands in the page cache and is cheap; only `fsync` touches the device.
Keeping them apart is what makes group commit expressible at all, and it is why
`None` and `Periodic` can acknowledge in ~1µs.

### 4. Positioned reads (`pread`)

A `seek` + `read` pair mutates the file cursor, so a shared descriptor cannot
serve two readers at once and every read costs an extra syscall. `pread` takes
the offset as an argument: one descriptor per segment serves any number of
concurrent readers with no lock. Kafka, RocksDB and LevelDB all do this on their
immutable files.

### 5. Preallocation

Appending past end of file makes the filesystem allocate blocks and update the
inode's block map on the write path, and invites fragmentation as segments from
different shards interleave. `fallocate(FALLOC_FL_KEEP_SIZE)` on Linux and
`F_PREALLOCATE` on macOS reserve the blocks ahead of the writes without changing
the file's logical length, so recovery's "valid bytes end at EOF" reasoning still
holds.

A new segment reserves 1 MiB, or a sixteenth of the segment size if that is
smaller. Each time its records pass half of what is reserved, the reservation
doubles, up to the segment size. A busy segment reaches the default 256 MiB in
about nine steps and writes into reserved blocks nearly all the time, while an
idle stream holds 1 MiB per shard instead of a whole segment. The extension runs
on a blocking thread after the append that earned it, so no append waits on it.
It is best effort: one that fails, for example on a full disk, is logged and
counted in `felix_storage_segment_reserve_failed_total`, and later writes
allocate their own blocks.
A Raft log's frame segments, and the spare made ahead of each roll, reserve
the same way.

### 6. Sparse indexes

One entry per `index_spacing_bytes`. A read binary-searches the entries, then
scans forward at most one interval. Locating an offset is `O(log n)` plus a
bounded read, instead of a scan from the head of the log.

### 7. `fdatasync` over `fsync`

An append changes file data and size, not the owner, mode or times a full `fsync`
also flushes. On macOS this is `F_FULLFSYNC` instead, because POSIX `fsync` there leaves
data in the drive's volatile cache, so anything weaker would be measuring a
promise the platform does not keep.

### 8. Releasing a commit turn wakes one publisher, not all of them

Group commit is what makes many publishers cheap; the commit sequencer is what
keeps them in order afterwards (see [durable-storage.md](durable-storage.md)).
Handing the turn on is where that ordering can quietly undo the first technique.

Waking everyone parked behind a turn makes each of them acquire the lock, find
it is still not their turn, and park again. Only one can proceed, so with N
publishers in flight a single commit costs N wake-ups to accomplish one, and
the work per commit grows with load. That is the classic thundering herd, and it
turns concurrency from a throughput lever into a throughput tax.

Waking the single waiter whose turn it now is costs one wake-up per commit at
any N. The registry is keyed by offset, so finding that waiter is a lookup, not
a scan.

End-to-end durable publishes per second, same machine and harness, varying only
the wake-up:

| Publishers | Wake all | Wake one | Gain |
| ---: | ---: | ---: | ---: |
| 1 | 662,086 | 664,694 | 1.00× |
| 2 | 405,403 | 417,018 | 1.03× |
| 4 | 255,725 | 474,678 | 1.86× |
| 8 | 222,222 | 481,490 | 2.17× |
| 16 | 156,565 | 476,683 | 3.04× |
| 32 | 82,005 | 475,677 | 5.80× |
| 64 | 40,320 | 465,560 | **11.5×** |

Read the shapes, not the absolute numbers: an M4 Max laptop, in-process, no QUIC,
`FsyncMode::None` so no device flush hides the effect. Waking all of them decays
without a floor: at 64 publishers it retains 6% of its single-publisher rate,
so adding publishers makes the broker slower in absolute terms. Waking one holds
flat at ~0.72× from four publishers on.

The step from one publisher to two costs ~38% in **both** columns. That is not
the herd. It is the price of parking and waking at all, which an uncontended
publisher never pays. Everything past two is the herd.

### 9. Each log flushes on its own thread

An `fsync` blocks, so it cannot run on a reactor thread. Handing it to
`spawn_blocking` keeps the reactor free but puts the flush in Tokio's one
blocking-pool queue, shared with reads, rollovers and every other shard's
flushes, and that hand-off gets slower the more shards flush at once.

Each log has a thread that runs only its flushes, so a flush is one channel send
and one wake-up. The thread starts on the log's first flush and exits after 10 s
without one, so quiet shards do not hold threads.

Round trip for a no-op flush, i.e. the dispatch alone (`dispatch_overhead` in
`crates/server/felix-storage/src/io/log_thread/tests.rs`, release build, 4 runtime
workers, one task per log), mean / p99 in µs:

| Logs flushing at once | macOS `spawn_blocking` | macOS flush thread | Linux `spawn_blocking` | Linux flush thread |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 7.5 / 16 | 7.3 / 15 | 38 / 166 | 20 / 46 |
| 8 | 53 / 218 | 17 / 43 | 99 / 1,066 | 36 / 106 |
| 32 | 223 / 734 | 46 / 111 | 407 / 4,579 | 124 / 248 |

macOS is an M4 Max laptop; Linux is a Docker Desktop VM on the same machine
(16 vCPUs), so read the ratios rather than the absolute numbers. On NVMe, where
a `fdatasync` can be tens of microseconds, the pool's hand-off under
contention was larger than the sync it protected.

`FELIX_STORAGE_IO_URING=1` submits flushes to one process-wide ring instead.
The kernel still runs each `fsync` on a worker thread of its own, and in the
same VM a single log's real `fdatasync` round trip measured ~47 µs through the
ring against ~24 µs on a flush thread, so it stays opt-in. The ring's thread
waits on completions and on an eventfd that callers signal, so a flush queued
while other logs' syncs are in flight reaches the kernel at once instead of
waiting for one of them to finish.

### 10. Compaction runs beside writes, not in front of them

Cache and counter compaction used to run inline: the write that pushed a log
over its threshold rewrote the whole live set under the shard lock before it
returned, and every write queued behind that lock waited too. Compaction now
runs on a background task (see `docs/durable-storage.md`, "Cache and counter
compaction"). A write waits for at most one batch of copies being staged, which
is a buffered write of 64 records with no flush, and the pass paces itself
against `FELIX_STORAGE_COMPACTION_BYTES_PER_SEC`.

An indicative before/after, on a shared and loaded laptop (load average about
20 on 16 cores), so read the shape rather than the digits. One writer put 20,000
keys of 1 KiB six times over (120,000 puts), with `FsyncMode::None` and 16 MiB
segments, so the cache compacted mid-run with about 20 MiB live:

| | total | p50 | p99 | p99.99 | max |
| --- | --- | --- | --- | --- | --- |
| inline (before), 2 runs | 19.7–22.5 s | 4.8–5.7 µs | 16–19 µs | 2.1–5.9 ms | 18.6–21.0 s |
| background (after), 6 runs | 1.0–1.8 s (one run 9.5 s) | 4.5–5.8 µs | 12–27 µs (one run 3.1 ms) | 2.8–22 ms | 33–899 ms |

Before, the one put that triggered compaction waited the entire rewrite, about
20 seconds. After, no put waited for compaction; the remaining tail tracks
segment rolls and machine load, and one run in six was slow throughout.

### 11. Appends write on the log's own thread

A `write` into the page cache blocks once the kernel throttles a process that
dirties pages faster than the device takes them, so each log's appends run on
a thread of their own, with the segment lock released during the `write` (see
`docs/durable-storage.md`, "Where the append runs").

The thread polls for its next append for 20 µs before it parks, so
back-to-back appends pay no wake-up of the thread. The thread polls only
while the last append was sent within those 20 µs of the one before it
finishing. On a quiet log, where the next append comes a full fsync later, it
parks at once instead of burning the window after every append.

Polling is capped across the process. Under four cores no thread polls,
under eight one may poll at a time, and from eight up one per core. Each busy
log polling on top of the runtime's worker per core would leave more runnable
threads than cores, and on a small machine they preempt each other and the
workers. From eight cores the cap is the core count, which is as many threads
as could poll at once with no cap, so those hosts poll as much as before. A
thread past the cap parks. The caller never polls for its result: it is on a
runtime worker, and polling there holds up every other task on that worker. A flush with
no append queued takes its bound on the caller instead of handing it to the
thread, which saves the hand-off and the thread's poll after it.

An append on a Raft log does the same when nothing is queued or running on
the thread and the batch holds at most 128 KiB of records: it writes on the
caller. With one publish in flight the thread parks between appends, because
the next one comes later than the 20 µs window. A hop trace at RF 1 with 1 KiB
records put 12 µs on waking the thread and 14 µs on the result reaching the
caller, around a 7 µs `write`. Inline, both waits go. The write blocks a
runtime worker for that copy into the page cache, which the size bound keeps
small. A `write` slower than 10 ms, which is what throttling looks like, sends
the log's appends back to the thread for a second.

The caller hears its result before the thread writes any index entries, and
the batch is freed by the caller that allocated it, so a lone publisher waits
only for the `write`. Index entries go to the file 256 at a time rather than
with the append that crossed each interval: with 4 KiB spacing that was a
second `write` on every other batch of 16. Entries still buffered at a crash
cost nothing, because the active segment is scanned in full on open and its
index rewritten.

`felix-log-tool bench`, 128-byte payloads, records/s and p50/p99 append
latency in µs, three rounds of each row run back to back, on an M4 Max with
the log on an external SSD. 200,000 records per run (20,000 under
`on_commit`), 2,000 warm-up. A container stack was running on the same
machine (load average 2.5 to 4), so read the ratios within each round. Before
is the `write` on the caller's reactor thread:

| fsync | batch | publishers | before rec/s | after rec/s | after/before per round | before p50/p99 | after p50/p99 |
| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| none | 1 | 1 | 273k–277k | 260k–264k | 0.96, 0.96, 0.94 | 3 / 6 | 3 / 4 |
| none | 1 | 8 | 99k–102k | 206k–207k | 2.05, 2.07, 2.02 | 38–43 / 410–417 | 37 / 51–53 |
| none | 16 | 1 | 2.00M–2.04M | 2.17M–2.27M | 1.13, 1.08, 1.08 | 6 / 9–11 | 4 / 6–7 |
| none | 16 | 8 | 1.46M–1.48M | 3.12M–3.16M | 2.11, 2.12, 2.17 | 37 / 1,465–1,559 | 36–37 / 51–56 |
| periodic | 1 | 8 | 100k–101k | 204k–206k | 2.04, 2.05, 2.05 | 41–42 / 409–414 | 37 / 49 |
| periodic | 16 | 8 | 1.39M–1.47M | 3.10M–3.17M | 2.27, 2.14, 2.16 | 37 / 1,365–1,551 | 36–37 / 51–57 |
| on_commit | 1 | 8 | 1.2k–2.0k | 1.6k–1.9k | 0.91, 1.51, 0.82 | 3,552–5,974 / 6,946–12,648 | 3,946–4,923 / 7,053–10,895 |
| on_commit | 16 | 8 | 19k–31k | 22k–36k | 1.20, 1.12, 1.20 | 3,740–5,982 / 7,589–12,742 | 3,582–5,381 / 6,737–11,472 |

A lone unbatched publisher pays for the hand-off: 4 to 6% of its throughput,
about a fifth of a microsecond per append, which is the round trip between two
cores; its p99 is lower. With batches of 16 a lone publisher is faster than
before, because of the index change. Several publishers on one log gain,
because they queue on the thread instead of on the segment lock across each
other's `write`, which is where the 400 µs and multi-millisecond tails came
from. The `on_commit` rows swing with the device's flush time from round to
round. Under `on_commit` a flush covers every append queued when it starts:
with 16 publishers of 4 KiB records, 15–16 appends per flush against 12–13
before, counted from `DiskLog::flushes`.

`tests/slow_disk.rs` checks the point of all this: with every segment write
held 50 ms, eight appends on four logs and two workers leave a 1 ms ticker
running, and finish faster than two workers writing in turn could. With the
write on the caller, the ticker stops for 280–340 ms.

### 12. A Raft log on a relaxed broker fsyncs on the broker's schedule

openraft counts an entry toward a commit only once the log says it is
flushed. A Raft log that fsyncs on commit therefore puts an fsync on every
copy in front of every commit, whatever the broker's `fsync_mode`: a box
profile of RF 3 `Quorum` on `periodic` counted 97 `fdatasync` calls per 1,000
messages on Raft against 0.4 on the hybrid, at 118k msg/s against 198k.

On a `periodic` or `none` broker whose run rotates its storage id after a
crash, a Raft log tells openraft an entry is flushed once it is written and
covered by the copy's synced reservation, and leaves the fsync to the periodic
flusher, so one flush serves every commit since the last
(`docs/per-shard-raft.md`, "Proposal: commit on a written majority on relaxed
brokers"). Votes and terms are still synced before a vote is answered. It is
on once the fleet finalizes `raft_written_commit`, which a new cluster does.
The log's flushed position, which a `Flushed` acknowledgement and the
root's log mark wait on, is raised by the sync that covers the entry, on the
thread that ran it, so an append wakes no flush task (a trim, or an exact
log mark, still goes through one). On a `none` broker such a log still
flushes once a second, since nothing else would move its flushed position. `periodic_quorum_commits_share_the_periodic_fsync`
counts it: 32 commits on three copies take 96 commit-path flushes when the
log fsyncs on commit, and none on `periodic`, where no flush of any kind
moves the durable offset before the timer.

### 13. A Raft log's small files do not force a journal commit

Beside its segments a Raft log keeps a few small files, and on ext4 every
rename, directory sync, or sync that changes a file's size or blocks commits
the journal. The segment flushes and appends then wait behind that commit. In
an RF 3 profile on one ext4 disk (#3428) these small syncs, a few a second per
broker, doubled the time the segment flush thread spent in `fdatasync`.

What a stream shard syncs in steady state, and when:

| File | When | Thread | Before an ack? |
|---|---|---|---|
| `replica` (commit index) | at most once a second, behind the call | blocking pool | no |
| `raft-marks` (log marks) | once a second per data root, batched | blocking pool | no |
| `ballot` and the vote mark | on a vote | blocking pool | before the vote is answered |
| `raft-reserved` | once per 1,048,576 entries | blocking pool | before entries past it count |

The ballot and the reservation are rare and keep their temporary, rename and
directory sync. The two that run every second change format instead:

- `replica` holds two slots in separate blocks. A write overwrites the older
  slot in place and syncs its data only. No rename, no directory sync, and the
  file's size and blocks do not change.
- `raft-marks` is grown with zeros 64 KiB at a time, in the same write and
  sync as the frame that needs the room. Later frames land on the zeros, so
  most mark syncs are a data flush only.

Neither change moves a sync later. Each write still returns only after its
sync, so what is durable before a vote, a commit save or a mark is answered
is unchanged. `a_crash_at_each_step_of_a_slot_write_keeps_the_old_state_or_the_new`
and `a_power_cut_at_each_step_of_a_mark_write_keeps_the_old_marks_or_the_new`
cut the power before, inside and after each write and fail if the sync is
dropped.

### 14. A Raft leader paces its writes to its disk, off the Raft core

openraft's core awaits every append to its log, and while it waits it sends
no heartbeat and answers no vote. So no append may wait long on the disk.

On `rf3-64k-b1` (RF 3, 64 KiB batches of one record) three brokers share one
runner disk and together write faster than it takes. Nothing slowed the
writes, so the page cache filled, and when the leader's first segment rolled
the flush that seals it had about 7 s of writes to push out. The append that
reached the ceiling waited for that seal. The leader went quiet for longer
than an election timeout, a follower took over, and the 32 publishes in
flight timed out at the 5 s quorum deadline (#3666). v0.7.3 seals inline on
its append thread, which slows the writes to the disk's rate at every roll,
and it has no Raft core to hold up: its stalls showed up as a p99 of about
470 ms and no errors.

Three things keep the core clear of that. The pacing applies under
`Periodic` and `OnCommit`, the rest in every mode:

- A leader paces its own writes once its last sync fell behind (the log
  took in at least as many bytes while it ran as it covered), more than
  half the ceiling's overshoot is unsynced, and syncing it at the measured
  rate would take over 500 ms. Under `Periodic` a disk that keeps up builds
  a backlog of one interval's writes and clears it in one quick sync, so it
  is never paced. The first condition matters because a sync's measured
  rate counts fsync's fixed cost and reads low: pacing on the backlog alone
  capped a healthy leader's writes and doubled p50 on `rf3-64k-b1`. Each drain of proposals waits its share, its bytes
  over the rate its syncs measured (bytes made durable over the time the
  sync took), and books its slot after the drain before it, so the braking
  is spread evenly across writes. A share under 2 ms is not slept but
  carried to the next drain, since a timer tick would round it up and the
  proposer drains one batch at a time. It sleeps in steps of at most 50 ms and
  stops once a sync brings the backlog back under the bound, so one rate
  sample far too low cannot hold a write for seconds. This runs on the shard's proposer task,
  not in the Raft core, so heartbeats and votes carry on while it waits. A
  seal then has about that much to flush, and the active segment grows
  about as much meanwhile, so it stays short of the ceiling. A disk that
  keeps up is never paced.

- An append at the seal's ceiling writes on into the active segment at
  once, on a leader and a follower alike. Once one append has written past,
  later appends go straight past without stopping at the ceiling: stopping
  each one to ask for a flush and take a second trip to a blocking worker
  doubled p50 on `rf3-64k-b1` with no backlog.

- With a segment's worth of bytes unsynced (at least 16 MiB), a leader
  holds new proposals until all that was written by then is synced, or until
  2.5 s after each was queued. It does the same once its appends have written
  past the ceiling, until that seal lands.
  That is half a publish's default quorum timeout, which runs from the same
  moment, so a held publish still has time to commit. With
  `FELIX_PUBLISH_QUORUM_TIMEOUT_MS` set below that, a held publish can time
  out. The hold is on the proposer task too. Without it the writes went on making
  the seal's flush longer, and the kernel's dirty-page throttling stalled
  the Raft core instead.

A leader's append used to wait up to 100 ms at the ceiling for the seal. On
one node writing about 280 MB/s the seal takes longer than that to land, so
the wait only stalled the core and every ack in flight: `rf1-1k` p99 went
from 6 ms to 45 ms (#3870).

The limit is on unsynced bytes because waiting only for an overdue seal let
two segments build up, the sealed one and the active one, and the hold then
lasted the sync of both. On one node whose disk takes about 265 MB/s, writes
stopped for about 2.3 s at a time, against 0.9 s on v0.7.3, which lets one
segment build up (#3887). The hold waits for everything written, not just
until the backlog is back under the limit, because the limit would be reached
again at once: many short holds touch more writes than a few longer ones.

At half the limit the leader asks for a flush rather than leave it to the
next periodic sync, so a disk that keeps up never reaches the limit.

A group that is its own only voter is held the same way but not
paced. It has no heartbeats or quorum to protect, and pacing spread a wait
over most of its writes.

Appends start no writeback of their own. Starting it every 16 MiB
written (`sync_file_range` on Linux) was meant to leave a seal less to
flush. On `rf3-64k-b1` under `Periodic`, each paired against the build
before it, p99 was 1.30 times the baseline's with writeback and 1.02
times without, with p50 level in both (#3732).

Pacing looks only at the leader's own backlog, so it does not bound a
slow follower. A follower whose disk is slower than the leader's writes
past the ceiling for as long as its seal's sync takes, and what bounds it
then is the kernel's dirty-page throttling, which blocks its writes once
enough is unwritten. Under `Periodic` the leader is not held back by one
slow follower: the other follower makes the quorum.

`felix_storage_raft_log_admit_wait_seconds` records each paced wait and
each hold.
`felix_storage_raft_log_seal_ceiling_total` counts the appends that stopped
at the ceiling, and `felix_storage_raft_log_ceiling_passed_total` those
that then wrote past it, one per seal. A wait of 100 ms on the backlog was tried and
dropped: one sync on that disk takes about a second, so the wait never saw
it land and only added 100 ms steps to p99. Pacing by bytes
over the measured rate spreads the same braking thinly across every write.

`a_seal_held_at_the_ceiling_leaves_the_leader_answering`
(`felix-replication`, `raft/tests/core_stall.rs`) holds the leader's flushes
for 3 s while writes fill segments of 64 KiB, and checks that the core keeps
answering. `a_held_write_goes_on_before_its_deadline` does the same with
writes that go through the proposer, and checks that none is held past its
deadline.
`a_paced_leader_spreads_the_wait_and_keeps_answering` in the same file
paces a leader at 150 KB/s: the writes take what their bytes take at that
rate, none waits more than about 60 ms, and the core answers within a few
ms. `a_follower_core_never_waits_on_a_pending_seal` holds one follower's
flushes the same way: its core answers within about 20 ms. The pacing tests are
in `raft_log/frame_store/tests/admission.rs`, and the pacing rule on
its own in `raft_log/frame_store/writer/tests.rs`.
The writeback tests are in `raft_log/frame_store/tests/writeback.rs`.
`a_cut_past_the_ceiling_with_the_seal_unsynced_keeps_the_durable_prefix` and
`a_process_crash_past_the_ceiling_keeps_every_written_entry`
(`raft_log/frame_store/tests/crash_points.rs`) cut the power, or kill the
process, with the active segment past the ceiling and its predecessor
unsynced.

### 15. Periodic flushes start together

Under `Periodic` every log on a runtime flushes on the same ticks (see
`docs/durable-storage.md`, "Periodic timers"). A timer that started when its
log opened would leave a broker with 2,000 Raft groups spreading its
`fdatasync` calls across the whole interval.

That spread is expensive on ext4. Preallocation keeps the file size where the
records end (section 5), so every append moves the size, and a `fdatasync`
that has to record a new size commits the journal. Spread out, each sync
starts or waits on a commit of its own, and the writes of every other log
queue behind those commits. Started together, the syncs join one running
transaction and share its commit. A GCP RF 3 `Quorum` run on `periodic`
(#3687) showed the symptom: about half as many syncs as v0.7.3, each 10 to 15
times longer, with three to four times as much dirty data per sync.

The other fix, preallocating with the size changed so a sync has no size to
record, was left out. The file would then end in zeros past the last record,
and recovery could no longer take "valid bytes end at EOF" as given; it would
have to tell a zero-filled reservation from a torn or corrupt tail, which is
exactly the distinction it refuses to guess about.

`aligned_entries_registered_apart_tick_together` registers 16 logs 3 ms apart
and checks they tick 10 times in 10 intervals, not 160. The effect on the
GCP gap has not been measured yet.

## Where the time goes

```mermaid
graph LR
    A["append() called"] --> B["encode batch<br/><i>~0.1µs, no allocation</i>"]
    B --> C["one write() syscall<br/><i>~1µs to page cache</i>"]
    C --> D{"fsync policy"}
    D -->|"None / Periodic"| E["return<br/><b>~1µs total</b>"]
    D -->|"OnCommit"| F["wait for a flush<br/><i>shared with concurrent appends</i>"]
    F --> G["device flush<br/><b>~4ms on APFS</b>"]
    G --> H["return<br/><b>~4ms total</b>"]

    classDef fast fill:#e9f5ec,stroke:#4a8a5e,color:#16301f
    classDef slow fill:#fdf0e3,stroke:#b07d3a,color:#3d2a12
    class A,B,C,E fast
    class F,G,H slow
```

Roughly four thousand times separates "in the page cache" from "on the device":
about 1µs against about 4ms. Nothing in the code can close that gap; group
commit exists to *amortise* it.

### From commit to acknowledgement

Under `ack_on_commit`, the answer leaves from the task that sees the publish
settle: the commit task for a durable write, the executor for an in-memory
one. It goes straight onto the control stream's writer queue. There is no
waiter task in between and no timer per publish.

```mermaid
graph LR
    A["commit task<br/><i>flush done, in the replay ring</i>"] --> B["writer queue"]
    B --> C["writer<br/><i>takes everything queued</i>"]
    C --> D["one QUIC write"]
    A --> E["fanout<br/><i>after the answer</i>"]
```

- The writer takes every answer already queued and sends them in one write.
  It never waits for more, so a lone ack is not held back.
- The ack timeout is one deadline queue per control stream, swept on a coarse
  tick while anything is owed. A publish that outlives it is answered with
  `Unacknowledged`, and its late result is discarded. A publish to a Raft
  shard also gets the quorum wait's deadline in a second queue of the same
  sweep, which wakes for it when it passes, so the client hears
  `quorum_timeout` on time without a timer per publish. Publishes merged
  into one Raft proposal skip the timer only when every one of them is
  bounded this way; otherwise the proposal keeps one timer for all of them.
- An answer is sent once the batch is durable under the stream's fsync mode
  and in the replay ring, and before the batch is fanned out
  (`complete_publish_answering`). It never precedes durability. A `Quorum`
  publish is answered after its quorum wait, and under the `Block` queue
  policy the answer still follows the fanout, since that policy promises the
  publisher waits for every subscriber's queue. Idempotent, forwarded and
  conditional publishes also answer after the fanout. On a Raft leader
  every batch, under any policy, is answered once it joins the stream's
  commit hold, before its fanout; the hold's single release keeps delivery
  in offset order, and past 1024 batches or 64 MiB in the hold the next
  publish waits for room. A pipelining client still gets its answers in
  request order (`AckOrder`).
- Answering first takes the subscriber loop off the ack's path. Fanout wakes
  one feeder task per subscriber, and each of those drives a lane, a
  connection writer and a QUIC send. Answered after the fanout, the ack waited
  for the subscriber loop and then queued for a worker thread behind those
  tasks.
- It does not make subscribers free. Their tasks run on the same cores as the
  publisher's, so on a host short of CPU the ack rate still falls as
  subscribers are added.

The CI fanout cell (`scripts/perf/ci_subset_fanout.yml` in `perf-pr`) shows
the second point. One acked publisher sends 256-byte records to N
subscribers, each on its own connection, on a 4-vCPU runner. "Ack last" is
the build that answered after the fanout; "ack first" answers before it and
adds the per-subscriber trims (one queue-depth update per publish, the shared frame
for a lone record). Under `Block` both answer after the fanout, so that row
prices the trims alone. Five trials per side, alternated on one runner:

| Queue policy | Fanout | Acked publishes/s, ack last | ack first | First subscriber p50, ack last | ack first |
| --- | ---: | ---: | ---: | ---: | ---: |
| `DropNew` | 1 | 6,512 | 6,545 | 154µs | 154µs |
| `DropNew` | 100 | 1,190 | 1,191 | 1,121µs | 1,112µs |
| `Block` | 100 | 1,181 | 1,188 | 1,143µs | 1,116µs |

No difference is significant. At fanout 100 a publish takes about 840µs
against 153µs alone, roughly 7µs per subscriber, either way. The broker and
all 101 clients share four vCPUs there, so the delivery work sets the rate,
not the order of the answer. The gain needs spare cores.

To compare before and after, run `scripts/perf/cloud/nats/nats-latency.sh`
with `LAT_PAIRS="oncommit inmem"` on both builds. The `inmem`
pair has no fsync, so it isolates the hand-offs. See
`scripts/perf/cloud/README.md` ("Latency").

## Measured results

**Hardware and configuration.** Apple Mac Studio (`Mac16,9`), Apple M4 Max,
16 CPUs, macOS 26.6.1 (Darwin 25.6.0), APFS on internal NVMe. 128-byte payloads,
8,000 measured records per run after a 2,000-record warm-up, 64 MiB segments,
4 KiB index spacing, preallocation on. `felix-log-tool bench`, release profile.
Latencies are per `append` call, so at batch 16 one sample covers 16 records.

| Policy | Batch | Concurrency | Records/s | p50 | p99 | p999 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `none` | 1 | 1 | 571,898 | 1µs | 2µs | 5µs |
| `none` | 1 | 8 | 252,825 | 3µs | 391µs | 730µs |
| `none` | 1 | 64 | 255,997 | 3µs | 787µs | 1.5ms |
| `none` | 16 | 1 | 2,768,326 | 3µs | 4µs | 8µs |
| `none` | 16 | 8 | 2,121,453 | 51µs | 337µs | 738µs |
| `none` | 16 | 64 | 1,843,566 | 5µs | 1.7ms | 2.2ms |
| `periodic` (250ms) | 1 | 1 | 492,106 | 1µs | 3µs | 7µs |
| `periodic` | 1 | 8 | 272,182 | 3µs | 413µs | 927µs |
| `periodic` | 1 | 64 | 267,180 | 3µs | 955µs | 2.6ms |
| `periodic` | 16 | 1 | 2,671,267 | 3µs | 5µs | 8µs |
| `periodic` | 16 | 8 | 1,990,194 | 57µs | 261µs | 690µs |
| `periodic` | 16 | 64 | 1,854,732 | 129µs | 255µs | 284µs |
| `on_commit` | 1 | 1 | 253 | 3.99ms | 6.0ms | 10.7ms |
| `on_commit` | 1 | 8 | 2,006 | 3.99ms | 6.9ms | 8.3ms |
| `on_commit` | 1 | 64 | 14,387 | 4.07ms | 8.6ms | 9.2ms |
| `on_commit` | 16 | 1 | 4,038 | 3.96ms | 6.5ms | 9.7ms |
| `on_commit` | 16 | 8 | 28,670 | 4.00ms | 9.8ms | 12.1ms |
| `on_commit` | 16 | 64 | 185,905 | 4.96ms | 8.1ms | 9.2ms |

**Recovery is fast enough not to shape restart planning.** A 1.01 GiB active
segment - 7,000,000 records - is fully validated in 0.32s, about 3.2 GiB/s.
Since only the active segment is scanned in full, restart cost is bounded by
`segment_size_bytes` rather than by total data on disk: at the 256 MiB default,
that is under a tenth of a second.

### What this says

**Durability is free until you ask for the device.** `none` and `periodic` are
within noise of each other, because the periodic flush runs off the append path, so its
cost does not appear in append latency at all. A durable stream on `periodic`
costs roughly what a non-durable one costs, plus the storage write itself.

**`OnCommit` latency is a hardware constant.** p50 sits at ~4ms in every single
row, from concurrency 1 to 64 and from batch 1 to 16. That is one APFS device
flush. No amount of software makes a single durable commit faster than the
device; the only variable is how many commits share one.

**Throughput under `OnCommit` scales almost linearly with concurrency.**
253 → 2,006 → 14,387 records/second at concurrency 1 → 8 → 64. Combined with
batching, 185,905 records/second, over 700× the single-publisher number, on the
same disk, with the same guarantee.

**Tail latency degrades with concurrency for the cheap policies.** `none` at
concurrency 64 shows p999 of 1.5ms against 5µs at concurrency 1.

The likely cause is contention on the segment write lock rather than I/O
(appends must assign offsets in order, and `none` does no device work to hide
behind), but that is an inference from the shape of the numbers, not something
measured. Confirming it needs lock-wait instrumentation on the append path,
which does not exist yet. It matters for high-fanout publishers on non-durable
streams and is the most likely place a future optimisation pays off.

## Regression budget

CI does not yet gate on these. They are the numbers a change should be measured
against, and a breach is a design conversation rather than an automatic failure.

| Guard | Budget | Rationale |
| --- | --- | --- |
| `none` / `periodic` p999, batch 1, concurrency 1 | ≤ 25µs | 3–5× the measured 5–7µs. Anything worse means the non-durable path picked up real work |
| `none` / `periodic` throughput, batch 1, concurrency 1 | ≥ 300k records/s | ~60% of measured. Guards against a per-record syscall or allocation creeping in |
| `on_commit` p50 | ≤ 1.5× one device flush | The floor is hardware. Exceeding it means an append is buying more than one flush |
| `on_commit` throughput at concurrency 64 | ≥ 40× the concurrency-1 figure | Group commit is the design. Falling toward 1× means the flush lock has stopped batching |
| `felix_storage_sync_batch_appends` under concurrent single-record load | ≥ 8 | Direct measurement of the above; alertable in production |
| Batch-16 throughput vs batch-1 | ≥ 4× | Confirms one `write` per batch, not per record |
| Recovery time | ≤ 1s per GiB of active segment | Measured at 0.32s for a 1.01 GiB segment (~3.2 GiB/s), so the budget carries about 3× headroom. Only the active segment is fully scanned |

### Segment size is a latency knob, not only a recovery knob

`segment_size_bytes` is usually presented as a recovery-time dial: only the
active segment is scanned in full at startup, so a smaller segment restarts
faster. That is true, and it is not the whole trade.

Every rollover costs several device flushes (sealing the retired segment, and
creating and directory-syncing its replacement), and those flushes land on
whichever appends are in flight. Smaller segments roll more often, so the cost
appears more often, and it appears in the tail:

| Segment size | p999, 16 publishers | Rollovers per 20k records |
| --- | --- | --- |
| 256 MiB (default) | ~0.9ms | 0 |
| 16 MiB | ~1.3ms | ~1 |
| 1 MiB | ~30ms | ~20 |
| 128 KiB | ~112ms | ~160 |

Trading a 256 MiB segment for a 1 MiB one buys about 0.25s of restart time and
costs roughly 30× on p999. Below a few MiB the log is rolling often enough that
tail latency is dominated by rollover flushes rather than by appends. Prefer the
default unless restart time is genuinely the binding constraint, and if it is,
measure the tail rather than assuming recovery is the only thing that moved.

#### What a rollover no longer costs

Those numbers are the flushes themselves, and they are irreducible. Two things
that used to ride along with them are not:

* **A rollover no longer stalls the runtime.** The segment set is behind a
  synchronous lock, so a publisher queued on it parked a Tokio worker rather
  than yielding it. Held across a rollover's two device flushes, that stalled
  everything else on the runtime (other shards, subscriber fanout, the accept
  loop) once as many publishers were queued as there were workers. Appends now
  wait on an async gate and yield.
* **Rollover contention no longer rejects appends.** An append that lost the
  race for the new segment `MAX_ROLL_ATTEMPTS` times returned `Unsupported`.
  With 128 KiB segments, 16 publishers on one shard and 4 workers, that was
  6 runs in 20. It is 0 in 20 now: the gate admits one rollover at a time, and
  the publisher that rolls appends under the same gate rather than re-entering
  the race it just won.

Neither makes a rollover cheaper, so the table above still stands.

### Rolling segments in the background does not help

The obvious fix for the table above is to stop doing rollover work on the append
path: build the replacement segment ahead of time, off the lock, and swap it in
with a pointer write. `rollover_threshold_percent` implements exactly that. It
is disabled by default, because it was measured and it is worse.

Five 200k-record runs, 16 MiB segments, 16 publishers, median across runs:

| | p99 | p999 | max | throughput |
| --- | --- | --- | --- | --- |
| Inline roll (default) | 669µs | **3.98ms** | 47.0ms | 99.1k rec/s |
| Background roll | 667µs | **7.97ms** | 50.8ms | 98.0k rec/s |

The upper tail is where it shows: the worst background-roll run reached 19.0ms
p999 against 5.0ms for the inline path. At 256 MiB and at 1 MiB the two were
within noise. The background roll was not faster in any configuration tested.

The reason is `F_FULLFSYNC`. Durability on macOS means flushing the device write
cache, and that flush does not overlap with concurrent writes, so moving a
rollover's flushes off the append lock does not hide them, it only stops
confining them. Instead of a queue behind one lock, the same cost lands on
whichever appends happen to be in flight, which is strictly worse for the tail.

Two things are worth keeping from the exercise. The first is that reasoning is
specific to a flush that reaches the device; where `fdatasync` returns once the
write is in the kernel, overlap is real and the trade may invert, which is why
the code is kept and configurable rather than deleted. The second is what the
work actually did buy: measuring it exposed an `fsync` of a freshly created
(and therefore empty) index file sitting inside the rollover path. Removing it
improved the **default** inline path from 5.12ms to 3.98ms median p999 (-22%)
and 61.8ms to 47.0ms max (-24%).

### Operating envelope

| If you need | Choose | Expect |
| --- | --- | --- |
| Lowest latency, loss acceptable on machine failure | `none` | ~1µs p50, ~500k records/s single publisher |
| A bounded loss window, latency unchanged | `periodic { 250ms }` | ~1µs p50; up to 250ms of writes at risk |
| No loss of an acknowledged record | `on_commit` | ~4ms p50 per publisher; scale with concurrency and batching |

`periodic` is the default because it is the only one of the three whose cost is
invisible on the append path while still bounding loss.

## Reading this before M5

Replication compounds the flush cost: a quorum write is at minimum one local
flush plus a network round trip to a follower that is also flushing. Two
consequences follow from the numbers above and should shape M5's design rather
than be discovered during it:

1. **Per-record replication is not viable at `on_commit`.** At 253 durable
   appends/second per publisher, a design that flushes once per replicated record
   caps a node in the low hundreds of writes/second. Replication must batch, and
   the batch must span publishers, the same argument that produced group commit
   locally.
2. **The follower's flush should overlap the leader's, not follow it.** Serialising
   them doubles a 4ms constant. Group commit already proves the machinery for
   fanning one flush out to many waiters; the replication path should reuse it
   rather than invent a second one.

## Running the Raft RF 3 comparison in Actions

`perf-raft-pr.yml` compares a branch with main on the Raft engine: three brokers on one
runner, one RF 3 Quorum stream, the same `felix-cluster` harness and `felix-loadgen` load as
the RF 3 cells of `gate-perf.yml`. It exists so a branch can be measured without the boxes
([#2646](https://github.com/GetFelix/felix/issues/2646)); the box matrix in
[`perf-raft-parity.md`](perf-raft-parity.md) stays the source of the parity verdict, against
the v0.7.2 release binary. The workflow that ran the hybrid and Raft side by side went with the
hybrid. It is not a required check and does not block a PR: a shared runner is too noisy for
that.

## Transparent huge pages

The broker's allocator is mimalloc, and it turns transparent huge pages off at start-up
(`allocator::disable_transparent_huge_pages`). With them on, a broker holding many idle Raft
members keeps each member's small, long-lived objects in separate 2 MiB pages, so resident
memory grows with the member count. Set `MIMALLOC_ALLOW_THP=1` to put them back; any value
of that variable is passed through untouched.

Measured on one hosted runner, three brokers, one RF 3 stream, two trials per size, brokers
averaged after the idle CPU settled:

| Shards (members per broker) | RSS per broker, huge pages on | off | Idle CPU per broker, on | off |
| --- | --- | --- | --- | --- |
| 500 | 524 MB | 259 MB | 7.5% of a core | 7.7% |
| 1,500 | 889 MB | 602 MB | 19.8% | 20.4% |

Memory grows 0.37 MB per member with huge pages on and 0.34 MB with them off. The saving is
mostly a lower fixed cost per broker. Instructions per message and the 1 KiB latency cells
did not move beyond noise.

## Methodology notes

- **Warm-up is mandatory.** The first appends pay for segment creation,
  preallocation and page-cache faults. `--warmup-records` defaults to 2,000 and
  those samples are discarded.
- **Each run gets a fresh directory.** Reusing one lets an earlier run's segments
  and page-cache residency skew the next.
- **Throughput is measured after a final flush.** A policy that leaves data in
  the page cache has not finished its work when the last append returns.
- **Percentiles are nearest-rank** over every `append` call, not interpolated.
- **The environment is recorded in the output.** A latency figure without the
  filesystem and device it came from is not reproducible, and that is the most
  common way benchmark results become unusable six months later.
- **These are storage-layer numbers**, measured against `DiskLog` directly. They
  exclude QUIC, framing and fanout. The end-to-end broker figures come from
  `latency-demo` and are a separate measurement.
