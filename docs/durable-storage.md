# Durable Storage

How a stream marked `durable: true` gets its records onto disk, keeps them there
across a crash, and reads them back.

Companion documents:

- [`storage-format.md`](storage-format.md): the byte layout, versioning rules,
  and exactly which corruption recovery may repair.
- [`storage-performance.md`](storage-performance.md): what durability costs,
  measured, and the regression budget.

## The guarantee

> A record that a durable publish acknowledged is readable after a restart,
> within the window the configured fsync policy allows.

Everything below exists to make that sentence true and to make its cost
explicit. The window is zero for `OnCommit`, one interval for `Periodic`, and
undefined for `None`.

The broker sends the acknowledgement after the write the stream's ack policy
asks for, and the table under "Durability policies" says what that write waited
for. `FELIX_ACK_ON_COMMIT=0` does not change that for a durable stream, which
runs on a Raft group. An
in-memory stream has no log and is answered on enqueue unless the setting asks
for commit acks.

## Layers

```mermaid
graph TB
    subgraph broker["felix-broker"]
        PUB["publish / publish_batch"]
        SS["StreamState<br/><i>in-memory ring, fanout</i>"]
        SL["StreamLog<br/><i>durable: true only</i>"]
    end

    subgraph storage["felix-storage"]
        DL["DiskLog<br/><i>AppendOnlyLog impl</i>"]
        DUR["Durability<br/><i>fsync policy + group commit</i>"]
        SET["SegmentSet<br/><i>rollover, offset routing</i>"]
        REC["recovery<br/><i>startup validation + repair</i>"]
        SW["SegmentWriter"]
        SR["SegmentReader"]
        IDX["SparseIndex"]
    end

    subgraph disk["on disk"]
        LOG[("00…00.log")]
        INDEX[("00…00.index")]
    end

    PUB --> SL
    PUB --> SS
    SL --> DL
    DL --> DUR
    DL --> SET
    DL -.->|"at open"| REC
    SET --> SW
    SET --> SR
    SW --> IDX
    SR --> IDX
    SW --> LOG
    IDX --> INDEX
    SR -.->|"pread"| LOG
    REC -.->|"validate, repair"| LOG

    classDef mem fill:#e8f0fe,stroke:#4a6fa5,color:#1a2b40
    classDef stor fill:#e9f5ec,stroke:#4a8a5e,color:#16301f
    classDef dsk fill:#fdf0e3,stroke:#b07d3a,color:#3d2a12
    class PUB,SS,SL mem
    class DL,DUR,SET,REC,SW,SR,IDX stor
    class LOG,INDEX dsk
```

Each module owns one decision:

| Module | Owns |
| --- | --- |
| `segment/format` | the byte layout and every corruption verdict |
| `io` | positioned reads, preallocation, device flush |
| `segment/index` | the sparse index and how a seek position is chosen |
| `segment/writer` | appending to one file; nothing about rollover |
| `segment/scan` | validating scans, and whether damage is a repairable tail |
| `segment/reader` | bounded range reads |
| `disk_log/append` | the append path, and when it rolls a segment |
| `disk_log/segments` | rollover, which segment holds an offset, truncation |
| `disk_log/recovery` | startup discovery, validation, torn-tail repair |
| `disk_log/sync` | when a flush happens and who waits for it |
| `disk_log/layout` | `ShardKey` and incarnation to a safe directory name |
| `broker/durable` | the ordering of append, fanout, and acknowledgement |

## The publish path

```mermaid
flowchart LR
    C(["Client"]) e1@--> P["publish"]
    P e2@--> L[("durable log<br/><small>append + assign offsets</small>")]
    L e3@--> D{{"fsync<br/><small>OnCommit only</small>"}}
    D e4@--> F["fanout"]
    F e5@--> S1(["Subscriber"])
    F e6@--> S2(["Subscriber"])
    D e7@--> A(["ack to client"])

    e1@{ animate: true }
    e2@{ animate: true }
    e3@{ animate: true }
    e4@{ animate: true }
    e5@{ animate: true }
    e6@{ animate: true }
    e7@{ animate: true }

    classDef store fill:#fdf0e3,stroke:#b07d3a,color:#3d2a12
    classDef gate fill:#fbe9d6,stroke:#b07d3a,color:#3d2a12
    classDef step fill:#e8f0fe,stroke:#4a6fa5,color:#1a2b40
    classDef edge fill:#e9f5ec,stroke:#4a8a5e,color:#16301f
    class L store
    class D gate
    class P,F step
    class C,S1,S2,A edge
```

Nothing downstream of the log observes a record before it is durable: fanout
and the acknowledgement both hang off the flush, not off the append. Ordering
is the whole design, so the same path is worth spelling out step by step:

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant B as Broker
    participant L as DiskLog
    participant D as Durability
    participant OS as Page cache
    participant DEV as Device
    participant S as Subscribers

    C->>B: publish(payload)
    B->>L: append(records)
    L->>OS: one write() for the whole batch, on the append thread
    Note over L,OS: offsets assigned on that thread, in queue order

    alt FsyncMode::OnCommit
        L->>D: ensure_durable(target)
        D->>DEV: fsync (one flush serves every waiting append)
        DEV-->>D: flushed
        D-->>L: durable
    else None / Periodic
        Note over L,D: returns immediately.<br/>A background timer flushes later
    end

    L-->>B: AppendResult { first, last }
    B->>S: fanout
    B-->>C: ack
```

### One order, not three

Offsets are assigned on the log's append thread, one batch at a time, but the
fsync wait happens after the append returns, so two concurrent publishes can
resume from a shared group-commit flush in either order. Left alone, the log on disk could read `A, B` while a
cursor replay and a live subscriber both saw `B, A`.

A per-stream commit sequencer closes that gap. After its durable append, each
publisher waits until every lower offset has been applied, then appends to the
replay ring and fans out before releasing the next in line. Disk order is the
single source of truth for cursor order and delivery order alike.

This deliberately does not serialise the durable append: offsets are still
assigned concurrently and flushes are still shared, so group commit keeps its
fan-in. Only the cheap post-flush half is ordered.

Releasing a turn wakes exactly the publisher whose turn it now is, not every
publisher parked behind it. The distinction only shows up under concurrency, and
then it dominates: waking all of them makes the work per commit grow with the
number in flight, so throughput falls as load rises. Measured at
[storage-performance.md](storage-performance.md#8-releasing-a-commit-turn-wakes-one-publisher-not-all-of-them).

### A conditional append

`publish_if`, and a commit with an expected offset, append only if the batch
would start at exactly that offset. The log checks the tail on its append
thread, under the lock that assigns offsets, and claims the batch's range in
the commit sequencer in the same step (`DiskLog::append_claimed_at`). A batch
that fails the check is never staged: it writes nothing, consumes no offset,
and reserves no range, so nothing behind it waits on a turn that will not
come. The refusal reports the tail read under that lock. A Raft member storing
the leader's entries at the leader's offsets uses the same check without the
claim (`append_pending_at`).

The append happens **before** fanout and **before** the acknowledgement. The
alternative is unrecoverable: a record delivered to subscribers and acknowledged
to the publisher but lost in a crash is a silent hole in a log that consumers
believe they have read. Paying the append latency first turns a failed write into
a failed publish, which the publisher can retry.

A storage error therefore never produces a success acknowledgement, and it never
reaches a subscriber.

## Durability policies

| Mode | Flush trigger | Acknowledged when | Loss window |
| --- | --- | --- | --- |
| `None` | seal, shutdown | bytes reach the page cache | unbounded (whatever the OS decides) |
| `Periodic { interval }` | background timer | bytes reach the page cache | one interval |
| `OnCommit` | the append itself | bytes reach the device | none |

Every open log flushes on the same `Periodic` ticks, and a tick with nothing to
flush does not flush: no unsynced bytes, no retired segment awaiting its seal,
and the durable offset already at the tail. A broker with hundreds of idle shard
logs therefore issues no fsyncs, and `felix_storage_sync_total` tracks the logs
being written rather than the number open. See [Periodic timers](#periodic-timers)
for how the schedules run.

A Raft group's frame log under `Periodic` or `OnCommit` paces a leader whose
log gets more than half a segment's ceiling overshoot ahead of its last
sync, with more than 500 ms of syncing left at the rate its syncs measure
(#3666). New writes then go at the rate its syncs measure, before they reach
openraft, so the backlog stops growing. A group with one voter is not paced.
Under the same two modes, a leader with a segment's worth of bytes unsynced
holds new writes until what is written by then is synced, and asks for a flush
at half that (#3887). In every mode, a leader whose log has outgrown its
segment ceiling while the segment before it is still being sealed holds new
writes until that seal lands (#3870). Either hold ends 2.5 s after the write
was queued. The pacing and the holds delay writes; they change
nothing about when they are acknowledged or what survives. A frame log under
`None` is never paced. Appends start no writeback or flush of their own
(#3732): see `docs/storage-performance.md`. See
`docs/storage-performance.md`, "A Raft leader paces its writes to its disk,
off the Raft core".

`None` is not "no durability": the data survives a *process* crash, because the
page cache belongs to the kernel. It does not survive a machine crash or power
loss. That distinction is the reason it is a useful setting at all.

### Group commit

`OnCommit` would be unaffordable without it. An `fsync` flushes the whole file,
not one caller's bytes, so when N appends are in flight one flush can satisfy all
N:

![Group commit: four concurrent appends queue in the page cache, a single fsync runs, and all four are acknowledged together](assets/storage/group-commit.svg)

The lock protocol behind that picture (who flushes, and what the others find
when they wake):

```mermaid
sequenceDiagram
    participant A1 as append A
    participant A2 as append B
    participant A3 as append C
    participant FL as flush lock
    participant DEV as Device
    participant DB as durable bound

    A1->>FL: acquire
    A2->>FL: (queued, watching the bound)
    A3->>FL: (queued, watching the bound)
    A1->>DEV: fsync
    DEV-->>A1: durable through offset N
    A1->>DB: publish N
    A1->>FL: release
    DB-->>A2: covered
    DB-->>A3: covered
    Note over A2,A3: return together<br/>without flushing
```

A waiter queues for the lock and watches the durable bound at the same time,
and stops at whichever comes first. One flush therefore wakes every append it
covered together; waiting on the lock alone would hand it down the queue and
wake them one after another.

Measured on a Mac Studio (Apple M4 Max, APFS): 253 durable appends/second at
concurrency 1,
14,387 at concurrency 64, a 57× gain from the same code path. The fan-in
actually achieved is reported as `felix_storage_sync_batch_appends`, the number
of records each flush covered. Records rather than appends, because the broker
merges publishes that queue on a shard into one append, and those share the
flush too. A client batch of N records counts N, so read it under
single-record publishes, or divide by the batch size. A value near 1 under load
means appends are serialising on the device instead of sharing a flush.

This is the same mechanism behind PostgreSQL's `commit_delay` and the WAL
group-commit paths in MySQL and RocksDB.

### Where the flush runs

The winner does not run the `fsync` itself: it would block a reactor thread.
Each log has a flush thread of its own, started on its first flush and stopped
after 10 s without one, and the winner hands the sync to it over a channel and
awaits the answer. The thread only ever runs that log's flushes, so a flush
does not queue behind reads, rollovers or other shards the way it would on
Tokio's shared blocking pool. The job owns the file handles it syncs, so a
caller that gives up (a disconnected publisher) cannot close a file under a
sync in progress, and the sync still completes for whoever flushes next. If a
thread cannot be started, the flush falls back to the blocking pool.
[storage-performance.md](storage-performance.md#9-each-log-flushes-on-its-own-thread)
has the measurements.

The small files a Raft log keeps beside its segments (the ballot, the replica
state, the mark log, the purged id, the snapshot) are synced on the blocking
pool. The caller awaits that sync, so a vote is still answered only after its
ballot and vote mark are on disk. A vote, an append and its flush, a commit
save, a truncation and a purge issue no sync on the thread that polls them
(`the_raft_write_path_syncs_nothing_on_the_runtime_thread`). In a profile, the
broker renames runtime workers to `felix-rt-worker` when they first park, so
syncs on threads still named `tokio-rt-worker` are on the blocking pool.

### Periodic timers

The `Periodic` flush and the retention pass do not get a task per log. Each
Tokio runtime that opens logs has one sweeper: a heap of per-log deadlines and
one task that sleeps until the earliest. When a log's deadline comes, the
sweeper asks it whether there is anything to do. An idle log answers no and
goes back on the heap one interval later, so it costs no task, no future and no
fsync. A log with work gets a task of its own for that one flush or sweep.
Raft frame logs flush on the same sweeper.

Flush deadlines sit on one grid per runtime: the sweeper's start plus whole
intervals. Every log with a flush due therefore starts its `fdatasync` at the
same moment, wherever its own schedule would have started. On ext4 a
`fdatasync` that has to record a new file size commits the journal, and syncs
that arrive together share one commit, while syncs spread across the interval
each pay for their own. Retention passes are not aligned.

That keeps the `Periodic` promise per log:

- **A write is flushed within one interval of being written, plus the flush
  itself.** A log's next deadline is the next grid point after its last one,
  never more than one interval away.
- **A slow fsync delays only its own log.** The sweeper never waits for a
  flush; it starts it and moves on to the next deadline. The fsync itself runs
  on the log's flush thread, as above.
- **A tick that overruns its interval runs again as soon as it ends**, then
  keeps the interval from there: one late flush, never a burst.
- **One flush at a time per log.** A log is back on the heap only once its
  flush has ended. The flush lock it takes is the one group commit uses, so a
  periodic flush and an appender's flush still coalesce.
- **A flush's first tick is the next grid point after open**, so at most one
  interval away. A retention pass's first tick is one interval after open,
  never at open: a sweep racing `open` could delete records before the caller
  has read anything. `enforce_retention_now` is the immediate pass.
- **A flush that overran its interval comes back to the grid.** It runs again
  as soon as it ends, off the grid, and the deadline after that is the next
  grid point.
- **Shutdown takes the log off and waits out a flush in flight**, then flushes
  once more. Retention does no final pass.

The idle check must not wait on the log's locks, since the sweeper would then
wait too. When a lock is held, as across an inline roll's fsync, the check
answers "maybe" and the flush task looks properly.

One log cannot stop the others. If asking a log for its work panics, the
sweeper logs it and puts that log back on the heap for its next interval, as it
does when the work itself panics. A runtime that shuts down drops its sweeper
with it, even if the sweeper never got to run.

None of this changes what an acknowledgement means. Under `Periodic` an append
is acknowledged when its bytes reach the page cache, and a `Quorum` write is
acknowledged once a majority has written it, before any fsync, as before.

### Where the append runs

A `write` into the page cache normally takes microseconds, but once a process
dirties pages faster than the device takes them, Linux throttles it inside
`write()` for up to hundreds of milliseconds. A reactor thread caught there
stalls every task scheduled on it. So each log also has an append thread, with
the same lifecycle as its flush thread, and every append runs there in
submission order, which is offset order. The publisher awaits the result
without polling, since it runs on a runtime worker. The thread polls for its
next append for 20 µs before it parks, so back-to-back appends do not pay its
wake-up. It polls only while appends keep arriving within that window, so a
quiet log parks straight away, and only while the process has a spin slot free.
There are none under four cores, one under eight, and one per core from eight
up. On a small host a poller takes a core from a runtime worker, so few may
poll. From eight cores, one per core is as many as could poll at once before
there was a cap. Past that the thread parks. The caller hears its result before the thread writes any index entries,
and frees its batch itself.

On a Raft log, an append of up to 128 KiB of records that finds nothing queued
or running on the append thread writes on the caller's thread instead. At one
publish in flight the thread has parked between appends, and waking it and
hearing back cost more than the write. Every job holds the thread's turn for
its whole run, index entries included, and the caller takes that turn only
when it is free and no job is counted as queued, so an inline append cannot
pass one submitted before it, and one submitted meanwhile waits for it. The
caller also gives up and hands over to the thread, having changed nothing, if
any lock it needs is held or the batch needs a roll, whose seal is an fsync.
The size bound keeps the blocking `write` on a runtime worker to one small
copy into the page cache. A throttled `write` would still hold the worker, so
after any append `write` slower than 10 ms the log keeps its appends on the
thread for a second (`a_slow_write_keeps_appends_on_the_thread`). `block_in_place` is not used: it panics on a
current-thread runtime and costs more than the write it would wrap.

> `an_append_never_passes_one_queued_before_it` and
> `a_burst_mixing_inline_and_queued_appends_keeps_their_order` check the
> order; `the_inline_turn_waits_for_a_jobs_trailing_work` checks the turn.

The batch is encoded and given its place under the segment lock, written with
the lock released, and made visible under the lock again. A reader or a flush
needs that lock only for pointer work, so neither waits on the disk behind an
append. Appends to one log run one at a time, and anything else that changes
the active segment (a background roll's install, truncation, reset, restore,
seal, close) takes the same append lock, so nothing moves the segment under a
write in flight. An inline rollover runs on the append thread with the append.

A background roll's seal runs without the append lock and ends by setting the
retired file's length. So truncation, reset and restore wait for a seal in
flight and keep the next roll from starting until they finish. Otherwise the
seal would put back the length of a segment the cut reopened, or cut off
records appended to it since. A log that has failed refuses them outright: a
flush that cannot sync the retired segment marks the roll failed while its
seal may still be running, so there is nothing safe to wait for.

> `a_seal_in_flight_does_not_undo_a_truncation`,
> `a_seal_in_flight_does_not_cut_off_appends_after_a_truncation` and
> `a_truncation_is_refused_once_a_flush_failed_a_pending_seal` hold a seal
> while a truncation runs.

A flush takes its bound on the append thread too, behind the appends already
queued there, so one flush covers every append in flight. Taken on the caller,
it would miss the appends still queued, and each would wait for a flush of its
own. The cost is that a flush also waits for an append whose `write` the kernel
is holding. When no append is queued or running there is nothing to wait
behind, and the flush takes its bound on the caller without waking the thread.

An append whose caller gives up before the append thread starts on it is
skipped and spends no offsets. An inline append runs to the end within one
poll, so its caller cannot give up partway, and an append behind a skipped one
still waits for the thread to skip it
(`an_append_behind_a_cancelled_one_waits_for_the_thread_to_skip_it`). Once started, the batch is written and kept
whatever the caller does, as it was when the write ran in the caller's own
poll: cutting it back would free the blocks preallocated past it, and a flush
may already have covered it. A caller that orders batches by offset, such as
the broker's commit sequencer, passes its sequencer to
`DiskLog::append_claimed`, which claims the range on the append thread, so a
caller that gives up after its batch is kept still releases the range and the
writers behind it are not stranded.

A started batch can therefore land after its caller has gone, so a tail read
straight from the segments may sit below it. A subscribe cursor taken at the
tail (`Broker::cursor_tail`) reads it with `DiskLog::settled_tail_offset`
instead, on the append thread behind the batches already there. Otherwise a
cancelled publish could land above a cursor taken after it: absent from the
replay ring before a restart, replayed from disk after one.

A caller with work to do once its record is in the log runs the append and
that work to the end on a task of its own, so cancelling it only stops the
wait. A cache put or delete stages there (append, then the guard that applies
the write and tells the watchers), and a counter add appends and folds there.
The broker's publish executors are never cancelled mid-claim.

Such a write can still be applying after its caller has let go of any lock it
held. A read that feeds a write, like a consumer group's cursor commit or a
dead letter's state change, uses `LogCache::get_settled_checked`, which waits
for the writes already staged to that key to apply. A plain read could see the
old value, and the write that follows would land on top of the cancelled one.
An unconditional put or delete marks its key in flight before it spawns its
task, so a caller cancelled before that task first runs is waited for too. A
conditional one marks it once staged, since it waits out the key's other
writes itself.

## Segments and rollover

A shard's log is one *active* segment plus any number of sealed ones, and the
whole of its life (filling, sealing, rolling, and eventually being trimmed away
by retention) looks like this:

<p align="center">
  <img src="assets/log-lifecycle.svg" alt="A shard's log over time: the active segment fills to the size cap, is sealed with its preallocated tail trimmed, a new segment opens at the next offset, retention later deletes the oldest sealed segment whole, base_offset advances, and a read below it returns Trimmed" width="900">
</p>

```mermaid
graph LR
    S0["segment 0<br/>offsets 0–999<br/><b>sealed</b>"]
    S1["segment 1<br/>offsets 1000–1999<br/><b>sealed</b>"]
    S2["segment 2<br/>offsets 2000–2431<br/><b>active</b>"]
    S0 --> S1 --> S2
    S2 -.->|"exceeds segment_size_bytes"| S3["segment 3<br/>offsets 2432–…"]

    classDef sealed fill:#eef1f5,stroke:#7a8699,color:#2b3444
    classDef active fill:#e9f5ec,stroke:#4a8a5e,color:#16301f
    classDef future fill:#fafafa,stroke:#c3c8d0,color:#6b7280,stroke-dasharray: 4 3
    class S0,S1 sealed
    class S2 active
    class S3 future
```

Rules that recovery depends on:

- Offsets are contiguous **within** a segment and **across** the boundary. A gap
  is corruption, not a shrug. A Raft group's log is a frame log, which keeps
  a re-form's jump in its epoch file (`docs/storage-format.md`, "A Raft log of
  frames").
- A batch is never split across segments. Rollover is decided before the write,
  from the projected size, so one append is always one `write` call.
- A record larger than `segment_size_bytes` gets a segment to itself rather than
  being split or rejected.
- Sealing syncs the data and index, then trims any preallocated tail so the file
  on disk is exactly its contents.
- The active segment reserves blocks ahead of its writes without moving the
  file size. It starts with 1 MiB and doubles the reservation, off the append
  path, each time the records pass half of it, up to the segment size. A
  failed extension never fails an append. See section 5 of
  [storage-performance.md](storage-performance.md).

## Reads

A read seeks through the sparse index rather than scanning from the head:

<p align="center">
  <img src="assets/log-append.svg" alt="The active segment and the index derived from it: records appended with ascending offsets, index entries emitted only every 4 KiB, and a read that binary-searches the index, seeks to the entry's byte position, and scans forward over real records" width="900">
</p>

The entry only says where to start. The forward scan over real records is what
answers, which is why a stale or missing index costs a rebuild rather than a
wrong answer.

```mermaid
graph LR
    R["read_range(start = 1450)"] --> F{"which segment?"}
    F -->|"base ≤ 1450 ≤ last"| SEG["segment 1"]
    SEG --> BS["binary search the index<br/>for the greatest offset ≤ 1450"]
    BS --> POS["byte position 41,984"]
    POS --> SCAN["decode forward,<br/>verifying checksums"]
    SCAN --> OUT["records 1450…, under a shared budget"]

    classDef step fill:#e8f0fe,stroke:#4a6fa5,color:#1a2b40
    class R,SEG,BS,POS,SCAN,OUT step
```

Cost is `O(log n)` over index entries plus at most one `index_spacing_bytes`
interval of sequential decoding.

Bounds that hold regardless of log size:

- `max_bytes` caps the payload bytes returned, across every segment the read
  touches. It is one budget for the whole call, not one per file.
- `max_records_per_read` caps the record count, because payload bytes alone do
  not bound a response made of empty records.
- At least one record is always returned when the range has data, so a record
  larger than the caller's budget is still readable.
- Reading at or past the tail returns an empty page. Reading *below* the
  readable base (the base offset, or a trim's floor above it) returns
  `StorageError::Trimmed { requested, oldest, trim_headers }`: those offsets
  existed and are gone, which is a different fact from "nothing here yet". A
  page can also be empty below the tail when only trim records remain; its
  `next` says where to carry on (see [Conditional head trim](#conditional-head-trim)).

`read_range` returns every record but trims, including a leader's
generation-start records (`docs/storage-format.md`). Only replication and the
paths that must see every offset read that way: replication through
`StreamLog::read_replicated_from`, which ships and compares the log as stored. Every other
reader goes through `StreamLog::read_from`, which keeps only data records
(`RecordMark::is_data`) and reads on past the rest, so a page is empty only at
the tail. The paths that read the raw log for a client (the replay ring,
consumer groups, Kafka, cache watches) apply the same predicate. In a record log, and below a Raft log's offset-rule marker, skipped
offsets stay taken: a reader sees the offset after one follow the offset
before it, and a subscriber with skip counts is told the gap held no event.
Past the marker an entry that holds no record takes no offset, so a Raft
shard leaves no gap there.
Membership and counter records are skipped the same way
(`docs/storage-format.md`, "Record kinds").

Clients reach this read directly through `stream_read`
([protocol](protocol.md#streamread)), which `Broker::read_range` serves with
one `read_from` per page and no subscriber. It reads no further than a
subscriber may: the committed mark on a `Quorum` shard, and under `OnCommit`
the durable offset, so a record whose sync has not finished is never returned.
The answer's `next_offset` steps over generation-start records, so a client
paging a range never has to guess where the next page starts.

## Resuming a subscription

Durability is only half of a resume: records surviving a restart is worthless if
a reconnecting client cannot say where it got to. A subscriber asks for a start
position (`latest`, `earliest`, or an exact offset), and delivered events carry
their offsets so the client has something to checkpoint. See
[the protocol](protocol.md#subscribe).

The hard part is not reading history. It is joining history to live delivery
without losing a record in between, and the ordering that achieves it is not the
obvious one.

<p align="center">
  <img src="assets/subscribe-join.svg" alt="Two orderings for joining stored history to live delivery: reading first leaves a window with no subscriber in it and loses a publish landing there, while registering first captures it and leaves a closed range to read from disk" width="900">
</p>

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant B as Broker
    participant R as Replay ring
    participant D as Disk

    C->>B: Subscribe(start = offset 3)
    Note over B,R: Register the live subscription FIRST,<br/>clamped to the oldest offset the ring holds
    B->>R: register_clamped(3)
    R-->>B: backlog from 16, live receiver
    Note over B,D: Only now read the older range.<br/>[3, 16) is closed: nothing can grow it,<br/>and the live edge is already pinned
    B->>D: read_durable(3 → 16), one page at a time
    D-->>B: records 3…15
    B->>C: history
    B->>C: backlog (16…)
    B->>C: live events
```

Registering first is what makes the disk range `[requested, backlog_start)`
**closed**: every record from `backlog_start` onward is already captured, either
in the returned backlog or on the subscription's receiver. Nothing can be
evicted out of the range while it is being read, and nothing published during
the read can fall between the two halves.

Reading history first and subscribing after is the version that looks natural
and loses records: a publish landing between the read and the registration
reaches neither.

Two consequences worth stating plainly:

- **History is paged, never collected.** The broker reads one bounded page at a
  time and writes it before reading the next, so a client resuming from the
  start of a large stream costs one page of memory rather than the whole
  history. A slow client turns into slower reading rather than unbounded
  buffering, because the client queues history with backpressure whatever its
  overflow policy: a record below `live_offset` waits for room, which stops it
  reading the stream, and QUIC flow control holds the broker's next write. Only
  live records past `live_offset` are subject to `drop_new`. A client that
  stops reading mid-replay therefore holds up to one stream receive window of
  its event connection until it resumes or closes the subscription.
- **A discarded offset is an error, not a silent skip.** Asking for an offset
  below what retention still holds returns `CursorTooOld` naming the oldest
  available offset. Quietly restarting at the tail, which is what a client got
  before resume existed, is the failure this exists to remove, so it is not the
  fallback.

## Recovery

```mermaid
flowchart TD
    START(["open shard directory"]) --> DISC["list segment files,<br/>sort numerically"]
    DISC --> EMPTY{"any segments?"}
    EMPTY -->|no| CREATE["create segment 0 at offset 0"] --> READY
    EMPTY -->|yes| SEALED["for each sealed segment:<br/>validate header, load index,<br/>check records after the last entry"]
    SEALED --> GAP{"offsets contiguous<br/>across segments?"}
    GAP -->|no| FAIL(["error: OffsetOutOfOrder<br/>naming shard, segment, position"])
    GAP -->|yes| ACTIVE["full scan of the newest segment"]
    ACTIVE --> DMG{"damage found?"}
    DMG -->|"none"| REOPEN
    DMG -->|"torn tail"| TRUNC["truncate to the last<br/>intact record"] --> REOPEN
    DMG -->|"interior corruption"| FAIL
    REOPEN["reopen for append,<br/>rewrite the index"] --> READY(["ready"])

    classDef ok fill:#e9f5ec,stroke:#4a8a5e,color:#16301f
    classDef bad fill:#fdeaea,stroke:#b04a4a,color:#3d1414
    classDef step fill:#e8f0fe,stroke:#4a6fa5,color:#1a2b40
    class START,READY ok
    class FAIL bad
    class DISC,SEALED,ACTIVE,TRUNC,REOPEN,CREATE step
```

Four properties:

1. **A provably incomplete tail is repaired.** A crash mid-append leaves a
   partial record at the end of the newest segment: one cut short by end of
   file, or claiming a length that could not fit. Nothing could have
   acknowledged a record that was never finished, so it is truncated away.

   A *complete* trailing record that fails its checksum is a different case and
   is **not** repaired by default. A torn write and bit rot on an already
   acknowledged record produce identical bytes, and under `OnCommit` that record
   may have been fsynced and acknowledged before rotting. Recovery refuses to
   guess: it fails to start, naming the segment and position.
   `repair_checksum_tail` opts in to truncating it, which is defensible under
   `FsyncMode::None` and is not under `OnCommit`.
   The exception is a **zero-filled tail**, which power loss leaves when the
   file size reached disk and the data blocks did not. If everything from the
   damaged record to end of file is zero (or the zeros start at a sector
   boundary inside it), no later record exists that an fsync could have
   acknowledged, so it is repaired by default. Zeros with anything after them
   are still interior corruption. Bytes past the durable mark, an unfinished
   background roll, and an empty segment a lost roll race left mid-chain are
   repaired too, never below what the mark says was synced. So is a log whose
   only segment is its first and is blank (no longer than a header, no header,
   and no durable mark past the header): its creation failed, usually on a full
   disk, before it could hold a record, and the log starts again empty (or at
   its placed base). A zeroed header on a longer first segment stays fatal,
   even if the bytes after it are zeros too. See
   `docs/storage-format.md`, "What recovery may repair".
   A **failed fsync poisons the log**, whichever path issued it. That covers
   the group commit flush, the io_uring flusher, a seal and its index, a new
   segment's directory entry, a truncation, a retention removal, and the small
   state files beside the segments (the ballot, the replica state with the
   commit offset, the generation history). A directory sync
   counts as a flush. The durable bound never moves again. The operation
   that hit the failure returns `StorageError::SyncFailed`, and so does every
   append waiting on that flush. Every later append, commit, flush, state
   write and shutdown on that log returns `StorageError::Poisoned`, which
   names the shard and the first failure. Nothing is retried.

   The log stays poisoned until it is reopened, which in a broker means a
   restart. A Raft member is the exception: it is reopened once the disk takes
   writes again, and its poisoned copy comes back under a new copy id (below). After a reboot or a power loss that is safe: recovery reads only
   what reached the disk, as it does after any crash. After a restart on the
   same boot the bytes of the failed flush can still be in the page cache,
   where recovery would read them as valid and its own fsync of them would
   succeed without writing anything. So a poisoned log leaves a `poisoned`
   marker beside its durable mark, holding the last point a sync reached and
   the fsync mode of the run that failed. It is written without a sync,
   because the page cache is enough for a process restart and the disk just
   failed. The marked point is the one held in memory, so a sync that
   succeeded counts even when writing the durable mark after it failed. The
   next open of that log goes by the mode in the marker, not its own:

   - if the failed run used `OnCommit`, it cuts the log back to the marked
     point, as a power loss would have left it: the segments after the marked
     one go, and the marked one is cut to its synced length. Nothing past that
     point was acknowledged, so nothing acknowledged is lost. The durable mark
     is then set to the cut point, even when a crash part way left nothing
     more to cut;
   - if it used a relaxed mode, those records were acknowledged, so they
     stay. The open reads every byte past the marked point back and writes it
     again before syncing, so the sync really reaches the disk;
   - writes the ballot, the replica state and the generation history again, from the values read. That is a real write, unlike an
     fsync of pages the kernel already calls clean;
   - removes the marker last, so a crash part way repeats all of it.

   A marker that cannot be read cuts and rewrites nothing; the open logs a warning and still
   writes the state files again.

   A per-shard Raft copy is the exception. On a `Quorum` stream under
   `Periodic` or `None`, a leader answers the publisher once a majority has
   written the record, before it is synced (`await_quorum_ack`). So the cut could remove a record that was acknowledged. Such a
   record is lost only if a majority of copies each lose their unsynced tail,
   by a power cut or a failed flush. Once the fleet finalizes
   `raft_written_commit`, as a new cluster does, the Raft log itself fsyncs on
   the broker's schedule too, so the same cut can also take a record that
   committed and reached subscribers. An open refuses a poisoned directory that
   holds a copy file (`raft-copy`) and leaves the marker. The copy root
   rotates the copy instead: it moves the directory aside as it is and
   starts an empty one under a new copy id. See `docs/per-shard-raft.md`,
   "Group and member identity".

   If the marker itself did not survive, the restart is a reboot or a power
   loss and the rules above apply. The run record also stops vouching for the
   boot: under every fsync mode the next start takes a new storage id, so a
   replicated shard does not trust the copy on its own word. Still, find out
   what is wrong with the disk first, and reboot the host before the broker
   starts again.

   The reason is that Linux may drop the dirty pages a failed writeback
   could not write, so the *next* fsync returns success having flushed nothing
   ("fsyncgate"). Believing it would acknowledge records that are gone, which is
   the same silent loss the checksum rule above refuses to risk. For a state
   file the failure also leaves memory and disk apart: the file on disk may be
   the old one or the new one, and memory keeps the old value. Stopping the
   log keeps anything from being decided on that difference.

   A broker with a poisoned log answers `/ready` with 503, so a load
   balancer or an orchestrator takes it out of rotation. The body has one
   line per poisoned log, naming its tenant and what stopped it, for example
   `a log of tenant acme is poisoned: a flush of the replica state failed
   (...)`, then a line telling the operator to reboot the host before
   restarting the broker. The listener has no authentication and `/metrics`
   on it carries tenant labels only, so the namespace and stream stay in the
   broker's log. The process does not exit and `/live` stays ok.
   See "A failed flush" in [replication-engine.md](replication-engine.md) for
   what a replicated shard does. A failed sync of a node record, such as the
   registration, also answers 503.

   A poisoned per-shard Raft log stops that shard's copy only, and `/ready`
   stays 200. The copy's group stops, so it takes no write, answers no read
   and casts no vote; if it led, the other copies elect a new leader. The
   broker closes the copy and reopens it under a new copy id, and the rest of
   its shards keep serving. Until the copy hears a leader again it is
   counted in `felix_broker_raft_shards_stopped_on_storage_error`,
   `shard_inspect` shows its term and error under `raft.stopped`, and a
   publish or subscribe for the shard on this broker is refused as
   `not_ready`. The refusal says the copy was stopped by a storage error but
   not what the error was, since it can name the broker's data paths; the
   broker log and `shard_inspect` have it. See `docs/per-shard-raft.md`,
   "A member that stops on a storage error".

   > `disk_log/tests/flush_failures.rs` fails each flush of an append, a
   > rollover, a seal, a truncation, a retention removal and each state-file
   > write in turn on the simulator's filesystem, then cuts the power and
   > reopens. `a_poisoned_log_is_listed_with_its_cause` covers what `/ready`
   > reports, and `a_poisoned_raft_log_leaves_the_broker_ready` in
   > `felix-broker-service`'s `observability/tests.rs` that a Raft log does
   > not fail it. The `a_restart_after_a_*` tests in
   > `disk_log/tests/durability.rs` cover the same-boot restart on the
   > real filesystem, where the failed flush's bytes stay readable: the cut,
   > the rewrite under a relaxed mode, a mode change across the restart, a
   > crash part way through the cut, and an unreadable marker.

   The flush thread poisons the log itself, before it replies. A caller
   that stopped waiting on the flush (a dropped future, a runtime shutting
   down) cannot leave a failed sync unrecorded. The thread is serial per
   log, so a later flush of that log never runs alongside a failed one.

   The io_uring flusher needs two more steps for the same result. Its
   thread poisons the log when it reaps a failed completion, before it
   replies. And the ring runs fsyncs concurrently, while Linux reports a
   writeback error to only one fsync of a file: with two of one log's
   fsyncs in the ring, the later one could succeed, be reaped first, and
   acknowledge records whose pages the kernel dropped. So a log submits its
   next fsync only after the ring has answered the last one, whether or not
   the flush that issued it is still waiting, and checks for a poison first.
   An fsync the ring never answers counts as failed. If the ring's thread
   panics, every fsync it held poisons its log before that log's next fsync
   can start. Without that, the next flush would find the ring gone and fall
   back to a plain fsync of the same file, which can succeed after the lost
   one used up the kernel's error.
   A roll started by `roll_now` runs in its own task, so a caller that gives
   up cannot leave the roll slot taken or a failed roll unrecorded.
   A background roll seals the retired segment on its own thread, and until
   that seal is done every flush syncs the segment too. The seal's sync can
   take the error while the flush's sync passes. So once its own syncs are
   done, a flush waits until no seal sync is running, by which point any
   failure is recorded, before it reports a durable bound. The inline sync
   of a pending seal is counted the same way.

   A frame log (the Raft log of a stream or cache group) runs one sync at a
   time. The sync's blocking task holds that turn until it returns, so a
   caller that stops waiting cannot let a second sync start beside the
   first. Otherwise the second sync could pass on a file whose error the
   first took, and raise the durable bound before the first poisoned the
   log. Under fsync on commit that bound is what lets Raft count the member
   toward a commit.

   A log's directory is synced by more than one path with no lock in
   common: a seal's rename, a new or spare segment, the vote, the commit id
   and the other state files. So once a sync of a log's directory fails,
   every later sync of it fails too, and a sync that passes first waits
   for every sync of the directory that started before it ended. A frame
   log opened again at the same path in the same process keeps the
   failure, since its open rewrites nothing the failure may have dropped.
   A record log's open does (it cuts a poisoned log back to its durable
   mark), so it starts clean once its recovery is through, even while a
   clone of the closed log lives. An open that fails before then leaves
   the failure standing. A
   log opened while an older one's syncs of the directory still run waits
   for them and fails with them: a closed log's clone can still sync a
   cache snapshot. A frame log keeps its directory locked until a running
   seal is done, so it does not get there. The old log's syncs keep waiting too, and a failure among
   the syncs they waited for still fails them after a new log's open
   cleared it, so a cache snapshot is never counted durable on a sync that
   passed beside the failed one. A sync whose caller panicked before it was
   counted as finished counts as failed. Removing the directory, moving it
   aside as a rotation does, or restarting the process forgets the failure.
   A directory whose syncs never failed is forgotten when the last handle
   on its log is dropped. Without that, a vote whose sync passed after a
   seal's took the error could be granted with its rename lost, and the
   node could vote twice in one term. A frame log also poisons itself when
   a sync fails while it makes a spare, saves the vote or saves the commit
   id.

   > `a_flush_waits_for_a_failed_seal_to_poison_the_log` (in
   > `disk_log/tests/rollover.rs`) holds a failed background seal before it
   > records the failure, and checks that no `OnCommit` append is
   > acknowledged meanwhile.
   > `a_dropped_flush_keeps_its_turn_until_its_sync_returns`,
   > `a_seal_after_a_spare_whose_directory_sync_failed_raises_nothing` and
   > `a_vote_after_a_failed_directory_sync_is_refused` (in
   > `raft_log/frame_store/tests/dropped_flush.rs`, and the last also in
   > `disk_log/tests/flush_failures.rs`, built with the `sim` feature) fail
   > one fsync on the simulator's filesystem before another sync of the
   > same file or directory has finished.
   > `a_reopened_log_waits_for_an_old_clones_failed_sync` (in
   > `disk_log/tests/flush_failures.rs`) and
   > `a_reopened_store_waits_for_an_old_seals_failed_sync` (in
   > `raft_log/frame_store/tests/dropped_flush.rs`) open the log again while
   > the old one's failed directory sync has not finished.
   > `a_waiting_sync_fails_with_the_one_it_overlapped_after_a_reopen` and
   > `a_cleared_failure_still_fails_a_sync_that_overlapped_it` (in
   > `io/dir_syncs/tests.rs`) open the directory again while an old log's
   > sync that passed waits on, or has yet to see, one that failed.
   > `a_reopen_over_a_live_clone_of_a_poisoned_log_starts_clean` (in
   > `disk_log/tests/flush_failures.rs`) reopens a poisoned record log while
   > a clone of it lives, and `a_failed_reopen_leaves_the_old_failure_standing`
   > (same file) checks that one that cannot recover leaves the failure. And
   > `an_old_logs_syncs_are_tracked_after_a_newer_log_goes` and
   > `a_sync_dropped_before_it_finished_counts_as_failed` (in
   > `io/dir_syncs/tests.rs`) cover a closed log's syncs and a sync dropped
   > before it finished.

   Failing to open a directory to sync it is not a failed sync. No sync was
   issued, so nothing can have been dropped, and the operation just fails.

   **The same rule beside the logs.** Three kinds of file outside a log's
   segments are synced too, and each follows the fsyncgate rule its own way:

   - *Node records* under the durable root: the storage id, `run-state`,
     the registration, `head-trimmed`, `record-headers`,
     `encrypted-storage`,
     `replaced-storage`, `lost-copy`, `rotated-ids`,
     `relaxed-crash-id`,
     `last-rotation`, `registered-at`,
     `run-token`, `controlplane.view`
     (written or removed), the stream incarnation markers under `.streams/`,
     and moving a deleted stream's directory into `.deleted/`. There is no
     log to poison, so a failed sync of one stops every later durable record
     under the durable root for the rest of the process. These changes run
     one at a time, so a sync that fails for one record is recorded before
     another record's sync of the same directory can report success. The
     write that failed returns
     `StorageError::SyncFailed`, and so does any later one, the same record
     included. The broker counts it as a poisoned log: it attests no trusted
     copy, the run record stops vouching for the boot, and a stop is not
     clean. `/ready` answers 503 with a line such as `a sync of the node
     record registration failed: (...)`. The control-plane view writer stops
     writing instead of trying again every tick. Because the run record no
     longer vouches for the boot, the next start gives the directory a new
     storage id, and peers send it their copies again.
   - *Offloaded copies* (see "Tiered storage: offload"). A failed sync of an
     uploaded object or of a directory above it, or of the directory a
     retired shard's copy was removed from, stops offloading to that archive
     for the rest of the process. So does a failed sync while creating the
     archive directory. A retry would sync directories it does not change
     again, and could then record a copy that never reached the disk and let
     retention delete the only one. Directory syncs in an archive run one at
     a time for the same reason as node records. Retention keeps every
     segment without a recorded copy, as it does while passes fail. This
     stop does not turn `/ready` false, because no acknowledged record
     depends on it: it shows as an error in the broker log and as
     `felix_storage_offload_failures_total` rising on each pass with a segment to copy.
   - *The cache's key index snapshot.* A failed sync of the file is tried
     again by the next compaction. Each try writes a new file, and a
     snapshot that a crash lost or left stale costs a full replay on the
     next open, never a wrong read. A failed sync of the directory poisons
     the cache shard's log like any failed flush of it, since that sync may
     have taken an error the log's own syncs of the directory needed. The
     shard refuses writes, `/ready` answers 503 naming the log, and a
     restart (after a host reboot) reopens it, replaying the log if the
     snapshot did not survive.

   > `a_failed_flush_poisons_the_log_after_its_caller_gives_up` (in
   > `disk_log/tests/durability.rs`) drops a flush during a failing sync.
   > `a_dropped_ring_flush_that_fails_still_poisons_the_log` and
   > `a_later_flush_is_not_made_durable_past_an_earlier_one_still_in_the_ring`
   > (in `disk_log/tests/cancelled_flush.rs`) drop a flush whose fsync is
   > still in a stand-in ring, fail it afterwards, and in the second run a
   > later flush whose fsync succeeds first.
   > `a_dropped_uring_flush_that_fails_still_poisons_the_log` does the
   > second through the real ring on Linux.
   > `a_ring_thread_that_panics_mid_flight_poisons_the_log` panics the
   > stand-in ring's thread with a flush in it, and
   > `a_panicking_service_thread_fails_its_in_flight_flushes` (in
   > `io/uring_fsync/tests.rs`) panics the real one.
   > `a_failed_node_record_sync_is_not_retried` (in
   > `disk_log/tests/flush_failures.rs`) fails the file sync and then the
   > directory sync of each node record, and
   > `a_failed_incarnation_record_sync_is_not_retried` does the same for the
   > incarnation record. The offload cases are
   > `a_failed_upload_sync_stops_offloading_to_the_archive` and
   > `a_failed_removal_sync_is_not_retried`, and the snapshot case is
   > `a_failed_snapshot_sync_is_retried_and_a_crash_reads_right`.

   Readers stop at the durable bound once the log is poisoned. The batch whose
   flush failed is still written past it, and its publish was refused, so a
   resumed subscription, a Kafka Fetch (and its high watermark) and a group
   poll all end at the last durable offset rather than at the tail. A `Quorum`
   stream's readers already stop at the committed index, which only counts
   records a majority holds.

   A **failed write does not poison the log.** A batch is one `write` into
   the page cache, and `ENOSPC` or `EIO` there can still leave a prefix of
   the batch in the file. The writer truncates the segment back to its last
   good byte and returns the error without consuming any offsets, so the
   publish is refused, nothing of it survives, and the next append lands
   where it would have. Nothing already written is in doubt, so the log
   carries on as soon as the disk does. If the truncation itself fails, the
   writer no longer knows the file's length and refuses every later append
   and flush until a restart, when recovery repairs the tail as a torn one.

   On Raft the entry cannot be refused, because openraft already holds it and
   stops the member on any append error. So the Raft log holds the append and
   writes it again, backing off up to a second, for up to a minute. Meanwhile
   the entry is not reported written and the member answers nobody, so it
   counts toward no majority. The publisher gets an outcome-unknown error
   once its wait runs out, and the entry may still land once the disk takes
   it. A failure that poisons the log (a failed rewind among them), or one
   that lasts past the minute, goes to openraft and stops the member. A member
   being shut down or moved gives up the held append at once, so its stop
   does not wait out a full disk.

   A stopped member does not wait for a restart. The broker closes it and,
   once a probe write and fsync at the data root succeed, opens it again from
   its directory the way a start does: the segments are scanned and a torn
   tail repaired. A log a failed write left is the same copy again and catches
   up from its leader. A poisoned log is never reopened as itself: it comes
   back as a new copy id (the old directory is kept as `.kept`), so nothing
   a failed fsync touched is read again. With other copies alive it catches
   up from the group. With one copy, or when every copy rotated, the shard is
   held until an operator re-forms it (`felixctl raft reform`) and serves
   nothing meanwhile. See
   `docs/per-shard-raft.md`, "A member that stops on a storage error".

2. **Committed data is never silently discarded.** Corruption anywhere else is a
   startup error naming the shard, segment and byte position. Refusing to start
   is better than losing acknowledged records quietly.
3. **Recovery is idempotent.** Reopening an already recovered log changes
   nothing, so a crash *during* recovery is safe.
4. **Indexes are derived, never trusted.** A missing, short, or mismatched index
   is rebuilt from its segment, and a rebuilt index is byte-identical to one
   written during append.

**Cutting a log back is crash-safe too.** Replication's truncation and
`reset_to` delete whole segments newest first, and sync the directory after
each unlink. A power loss partway through leaves a longer log that ends at a
segment boundary. The records past the cut are the ones the truncation was
discarding, and replication cuts them again, as it would after a crash before
the truncation began. It never leaves a gap. A reset deletes every
old segment before it creates the new one, so after a crash the directory
holds either a prefix of the old log or the new empty one. The state that
describes the records, such as the generation history, is rewritten after
them, so both rewinds keep a `rewind-pending` marker on disk while they run,
and an open that finds it finishes the rewind before it hands the log out
(`docs/storage-format.md`). Retention and
compaction delete from the head, so they go oldest first under the same
rule.

> `a_power_loss_during_truncation_leaves_no_gap` and
> `a_power_loss_during_a_reset_leaves_old_or_new` stop the pass after each
> unlink and open crash images of every stop (Linux only).

**A lost generation history is not a reason to refuse an open.** A missing,
short or corrupt `epochs` file reads as empty, and no record is lost with it.

> `replica::tests::lost_history` damages the file each of the three ways and
> checks the log still opens.

**New directories are flushed into their parent.** A new directory entry is
only durable once its parent directory is synced. The store roots (streams,
`caches/`, `counters/`) and each shard directory are
created with every new path component synced into its parent. Without that, a
power loss on a fresh node could drop a whole root, and the acknowledged records
in it, before anything else happened to sync the storage directory. Opening an
existing root syncs its parent again, so a root that an earlier run created but
never synced becomes durable then. Opening a log syncs the shard directory
itself once, after its first segment, index and durable mark exist and before
the open returns, so all three entries are durable before anything can append.
If a new log's open crashes before that sync, nothing was acknowledged in it:
the next open finds it fresh, or finds it already placed when it is placed at
the same base again.

> `a_fresh_root_keeps_its_acknowledged_record_through_a_power_loss`,
> `a_created_directory_survives_a_power_loss` and
> `an_unflushed_directory_is_made_durable_when_opened` (Linux only);
> `opening_a_log_flushes_its_directory_once`.

**The power-loss suite checks all of this against simulated reboots.** A
workload runs against a real log while a test layer records what each flush made
durable, then builds the directory a reboot could find (unsynced pages dropped,
torn or zeroed, unsynced directory changes undone) and opens a log on it. Every
record acknowledged as durable must come back, and what recovery keeps must be a
gap-free prefix. The workload races a background roll against appends, so one
seed does not replay one interleaving, and a missing sync can hide behind a
handful of lucky seeds. Every pull request runs eight workload seeds per
scenario, from `0x5eed0001`, plus pinned seeds that caught a bug the range
missed: `0x5eed0009` is the first to fail with the directory sync after writing
`durable.mark` removed. The nightly `power-loss-nightly.yml` workflow runs 110
seeds per scenario from a random base, printed in the job summary; replay one
with `FELIX_POWER_LOSS_SEED=<seed> FELIX_POWER_LOSS_SEEDS=1`.

> `on_commit_survives_any_writeback`,
> `periodic_with_background_roll_survives_any_writeback` and
> `no_fsync_keeps_what_explicit_syncs_covered` in
> `crates/server/felix-storage/src/disk_log/tests/power_loss.rs` (Linux only).

The simulator's in-memory filesystem models the same crash, so the contract is
also checked on any platform and without touching the disk. See
[the simulated filesystem](simulation.md#the-filesystem).

> `on_commit_acknowledged_records_survive_every_crash` and
> `an_unsynced_tail_is_repaired_and_the_synced_prefix_survives` in
> `crates/server/felix-storage/src/disk_log/tests/simulated_fs.rs` (`sim`
> feature).

Idempotent producers' state is derived the same way, before the log takes its
first append: each producer's place comes from the marks its records carry,
replayed from the `producers` snapshot saved at the last rollover. The marks
after the snapshot are in the active segment, which the full scan above has
already read, so a current snapshot adds nothing to startup. A missing or
stale one is replaced by reading the sealed segments' marks, which
`felix_storage_producer_state_rebuilt_total` counts. See
the producer snapshot section of `docs/storage-format.md`.

Each record also carries a generation, and the open refuses a log whose
known generations fall, inside a segment or from one segment to the next. A
crash that cuts the 36-byte header, generation included, is a torn tail like
any other. A Raft log stamps the generation its leader leads at; every other
log stamps 0, an unknown writer that is never compared. The floor that keeps
generations from falling survives a roll, a reopen and a truncation. See
`docs/storage-format.md`, "Generations".

A segment of any version other than 9 is refused at open, before any record
is read, so recovery never cuts it as a torn tail.

### Batch frames

Every stream and cache Raft group stores each entry as one batch frame
(`docs/storage-format.md`, "Batch frames"), in a log of frame segments
(`docs/storage-format.md`, "A Raft log of frames"). Only the control plane's
metadata log is still a record log. The frame store has its own group commit: one sync
answers every append waiting when it starts, and an append counts as durable
only once a sync that began after its write has returned. The fsync runs
without the log's lock, so appends and reads go on during it, and it counts
only what was written before it began, or nothing if a truncation came in
between.
A frame write the disk refuses is cut back off and tried again, as a record
write is.

A frame store's segment roll syncs nothing under the log's lock. openraft's
core awaits every append, and an inline `fdatasync` of the retired segment
held every member of a group for seconds at each roll, since all members
roll at the same index. The roll takes a spare segment built ahead of time,
writes its header and asks for a flush. That flush syncs the retired
segment, syncs the new one, gives the new one its live name and syncs the
directory, in that order, with the lock held only to capture and to rename.
Until it finishes, the new segment's entries are not durable and the old
segment is not purged. If the new segment fills before then, the append
waits for the seal with no lock and no blocking thread held. A failed sync
of the retired segment poisons the log and leaves the new segment
provisional. `docs/storage-format.md`, "A Raft log of frames", has the
recovery rule, and `docs/segment-seal-design.md` the full design.
Recovery treats a frame the way it treats a record above, so the unit it
keeps or drops is a whole batch. A cut anywhere inside a frame drops that
frame and everything after it, and the log ends at the previous whole frame.
No recovery keeps part of a batch. A frame that is all there and fails its
checksum, with anything after it, is interior corruption and stops the open,
unless it sits past the log's durable mark (`frames.mark`, written after each
sync). Past the mark nothing was ever synced, so a power cut that lost one
page and kept a later one left an unfinished write, and the tail from the
damaged frame on is cut.
Recovery never renumbers: it only cuts the file at a frame boundary, and each
kept frame carries its own Raft index and base offset.

Under `OnCommit` a member counts an entry only after the fsync that covers
its last byte, so an acknowledged frame is never a torn tail; damage to it is
rot and is fatal. The exception is rot between a mark that a power cut left
behind and the last sync: it reads as a torn tail, as it does for records. A copy that counts entries before their fsync (relaxed
fsync) can lose its last frames to a power cut. The scan drops them whole,
and the Raft layer's reservations keep their offsets from being given out
again (`docs/raft-batch-entries-design.md`).

**Upgrading from 0.8.0-preview.2.** That release and older ones kept a Raft
shard's log in record segments, with its commit in a `replica` file. This
release reads a Raft shard's log only from frame segments, and there is no
in-place upgrade. A broker refuses to open a Raft copy directory that holds
record segments or a `replica` file, and names the directory, instead of
opening it as an empty log. The copy file, the vote and the purged id would
survive such an open, and the records would not. To upgrade, start this
release on empty data directories. Copy out anything you need with the
release that wrote the data first.

### What is validated at startup

Fully checksumming every segment is `O(bytes on disk)`: minutes for a large
shard, which is the difference between a rolling restart and an outage. By
default:

- The **active** segment is always scanned in full. It is the only one that can
  have a torn tail, and it is bounded by `segment_size_bytes`.
- **Sealed** segments get their header validated, their index loaded, and the
  records after the last index entry checked, which is bounded by one index interval.
  Everything else is verified lazily, because every read verifies the checksum of
  every record it returns.

Set `verify_all_on_open` to trade startup time for eager detection of bit rot in
cold data.

### Plan, then apply

Recovery decides everything before it writes anything. `plan_recovery` in
`disk_log/recovery/plan.rs` reads the directory and returns the writes it
needs (segments to remove, indexes to rebuild, a retired segment to cut) and
how the log ends up: fresh, resumed with the active segment's torn tail to cut,
or refused with the corruption and its place. Where a repair changes what a
later check reads, as when an unsealed retired segment is cut and the chain is
checked again, the plan reads the files as if the earlier writes were made.
Startup then makes the writes in order and opens the log. A refusal still
makes the writes planned before the damage was found, as recovery always has.

`felix_storage::inspect` runs only the plan, which is what lets
`felixctl data inspect segments` report startup's verdict on a data directory
without changing it. The plan never writes, and the `segment_recovery` fuzz
target checks that the plan and the recovery that follows agree.

### A gap at the head left by an older build

Up to 0.6.0-preview, retention unlinked segments without syncing the
directory after each one. After a power loss, the device could keep a newer
unlink and lose an older one. The shard then fails to open with an error like
this:

```text
corruption detected: offset out of order (expected 6, found 12) (shard=t/ns/s/0, segment=4, position=0)
```

`segment=4` is the first segment after the gap, and `found` is its base
offset. Recovery does not repair this itself. A gap left by a deletion looks
the same on disk as a segment lost to damage, and dropping the segments below
the gap would silently discard acknowledged records if the cause was damage.

To repair a gap left by a deletion, by hand:

1. Check that this is a gap at the head. The shard's broker must have
   retention configured (`FELIX_DURABLE_RETENTION_BYTES` or
   `FELIX_DURABLE_RETENTION_SECONDS`). The segments below the gap must be the
   log's oldest, with no other gap among them. Anything else is damage: restore from
   a replica or a backup point instead.
2. Stop the broker and copy the shard directory somewhere safe.
3. Delete `<id>.log` and `<id>.index` for every segment id below the one named
   in the error. Names are zero-padded to 20 digits, for example
   `00000000000000000003.log`.
4. Start the broker. The log opens with its base at `found`, and a read below
   that offset returns `Trimmed`, just as if retention had finished.

The records you delete are ones the interrupted sweep was already removing.

A shard with offloaded segments does not need this. When the offload manifest
covers the gap and records a copy of every segment below it, recovery deletes
those segments itself and opens with its base at `found`. See
[Tiered storage: offload](#tiered-storage-offload).

## Configuration

Durability is opt-in. With `FELIX_DURABLE_STORAGE_DIR` unset the broker is
in-memory only, and a stream the control plane marks `durable: true` is **rejected
at registration** rather than silently downgraded to a guarantee the broker
cannot keep.

Durability is immutable while a stream is registered. Remove and recreate a
stream to change it between ephemeral and durable; this explicitly invalidates
old handles and prevents durable offsets from diverging from existing in-memory
cursors. Once the fleet has finalized `stream_incarnations` the recreated
stream starts empty; see [Deleting a stream](#deleting-a-stream).

| Variable | Default | Meaning |
| --- | --- | --- |
| `FELIX_DURABLE_STORAGE_DIR` | unset | Root directory; setting it enables durable streams |
| `FELIX_DURABLE_FSYNC_MODE` | `periodic` | `none` \| `periodic` \| `on_commit` |
| `FELIX_DURABLE_FSYNC_INTERVAL_MS` | `250` | Interval for `periodic` |
| `FELIX_DURABLE_SEGMENT_BYTES` | `268435456` | Rollover size |
| `FELIX_DURABLE_INDEX_SPACING_BYTES` | `4096` | Sparse index interval |
| `FELIX_DURABLE_MAX_RECORDS_PER_READ` | `10000` | Record cap on one range read |
| `FELIX_DURABLE_PREALLOCATE` | `true` | Reserve segment blocks ahead of the writes: 1 MiB at creation, doubling as the segment fills |
| `FELIX_DURABLE_VERIFY_ALL_ON_OPEN` | `false` | Checksum every segment at startup |
| `FELIX_DURABLE_REPAIR_CHECKSUM_TAIL` | `false` | Truncate a complete trailing record that fails its checksum (see below) |
| `FELIX_STORAGE_IO_URING` | `0` | Submit device flushes to `io_uring` instead of the log's flush thread (Linux only) |
| `FELIX_STORAGE_COMPACTION_BYTES_PER_SEC` | `67108864` | I/O budget for cache and counter compaction, per store; `0` is unlimited |
| `FELIX_DURABLE_OFFLOAD_DIR` | unset | Refused: a broker does not start with it set, because a Raft shard cannot offload; see [Tiered storage: offload](#tiered-storage-offload) |

Invalid combinations fail at startup, not at the first publish.

A shard's log is a Raft log of frames, and four settings of the record log do
nothing for it: `FELIX_STORAGE_IO_URING`,
`FELIX_STORAGE_COMPACTION_BYTES_PER_SEC`,
`FELIX_DURABLE_ROLLOVER_THRESHOLD_PERCENT` and
`FELIX_DURABLE_MAX_OVERSHOOT_PERCENT`. A broker that sets one logs a warning at
start that names it.

Sealed segments are opened lazily: an open reads only each sealed segment's
header and last index entry, and the first read that reaches a segment opens
its file and loads its sparse index into a cache shared by every log opened
with the same `LogConfig::sealed_cache` (a provider's logs together when it
is unset), bounded by `LogConfig::max_open_sealed_segments` (default 256 for a
standalone log; the broker sets 1,024 through
`FELIX_DURABLE_MAX_OPEN_SEALED_SEGMENTS` and shares one cache across all its
logs; least recently used evicted). The loaded indexes are also held to 1 MiB
for each segment the cache may hold, all together, so 1 GiB on a broker at the
default. That bounds the cache alone: the index of each log's active segment,
and the indexes that reads in flight hold, come on top. A read in flight when a
segment is deleted, truncated or its log closed may still use the handle it
opened, but never caches it.

A Raft shard's log (`<id>.frames` segments) shares the cache and its bound,
and keeps only the sparse index there: each read opens the segment's file and
closes it again. An index takes about 6 MiB for each GiB of small entries at
the default spacing, and less for entries larger than 4 KiB, so at the default
setting the 1 MiB for each segment starts to limit the cache at about 170 GiB of
small entries. What a read needs of it depends on the read:

- Appends, and reads of the active segment and of the segment being sealed,
  use the index their writer holds. A read that starts at a sealed segment's
  first entry, or past its last index entry, needs no index either.
- A page read from inside a sealed segment loads its index on the blocking
  pool, with the log's lock let go. Readers that arrive meanwhile wait for
  that one load. The index is checked as it is at open, and one that is
  missing or stale is rebuilt from the frames and written back. If a damaged
  frame stops the rebuild, a file that still ends at the entry it should is used
  as it is, and only the reads that reach the damage fail. With no such file,
  every read from inside the segment that needs the index fails.
- Looking up one entry (its offset, or the entry that holds an offset) loads
  nothing. It takes the index from the cache or searches the file in place. If
  the file is missing or cut short, the lookup walks the frames and has the index
  loaded and repaired in the background.

A purge, a truncation or a snapshot install drops the removed segments' indexes,
and no load still running can put them back.

Retention chooses segments and deletes their files outside the segment lock;
the lock is held only to drop them from the list.

### Opening and closing shards

The stream provider (`DiskLogProvider`), the cache (`LogCache`) and the
counters (`CounterStore`) each
keep one open log per shard. Two opens of the same shard coalesce into one,
because two writers over one directory would corrupt it. Opens of *different*
shards do not wait on each other: the store's map lock is held only to find a
shard's slot, and the open, including the scan of the active segment, runs
under that slot's own lock (`felix-storage/src/shard_slots.rs`).

A shard is closed when the assignment feed shows this broker has no role left
in it: not a voter of its group, not the destination of a move, or its stream
is gone. The close runs in the same pass as the Raft engine's take, so its
tail is already flushed and its readers ended. It closes
the stream log, or a cache shard's log and its counters, and drops the broker's in-memory `StreamState`.
`DiskLog::close` flushes, then fences the files:

- A handle given out earlier fails every read, append and flush with
  `StorageError::Closed`.
- A write already waiting for its sync when the close runs is answered by
  whether its batch is on disk, not by the close. This covers appends,
  commits and syncs under fsync-on-commit, and Raft's waits for a sync.
  A batch the close's final flush covered is answered Ok, so the client
  does not retry a record a reopen will serve. A batch written before the
  close that the final flush did not cover is answered `Closed`, or with
  the flush's error, never as written. An append that reaches the log
  after the close shut its segments is answered `Closed` and is not in the
  log. Under periodic and no fsync an append is answered when it is
  written, as always, and the close's final flush is what puts it on disk.
- An open of the shard while the close is running also fails with `Closed`
  rather than opening a second writer over files still being flushed. It is
  retryable: once the close finishes, the next open recovers the shard afresh
  from disk.
- A cache or counter operation that found the shard before the close and gets
  its lock after it is refused with `Closed`, and a compaction pass stops at
  its next step.
- A broker open racing the close either installs its state before the close
  clears it, or sees its log closed and fails instead of installing it.

The close runs on its own task, so a caller that stops waiting does not leave
the shard stuck half closed.

#### When the open-file limit runs out

Every open shard keeps files open, so a broker can run out of file
descriptors. An open that hits the limit (`EMFILE` for the process, `ENFILE`
for the system) fails with `StorageError::OpenFileLimit`, whose message says
the open-file limit is exhausted. Nothing was opened, the files the open had
already opened are closed, and the log is not poisoned.

The Raft engine treats that failure as temporary, whichever step of the
open hit it: the stream, group, cache or counter log, the ballot or a kept
copy. The shard stays unopened, so it does not serve, and it is tried again on
the next assignment pass, so it starts serving once descriptors free up. The
warning for a held open is logged at most every 30 seconds per shard. Every
other shard keeps serving. Any other open failure is tried again on the next
pass too, and counts in `felix_broker_shard_open_failures_total`. A Raft member
that runs out of descriptors while it reads its kept copies fails its open the
same way, rather than holding the group as if those copies were unreadable.
`felix_broker_shard_open_file_limit_total` counts the opens put off this way.
How to set the limit is in
[Open files](../docs-site/src/content/docs/deployment/production.md#open-files).

`felix_storage::open_files::raise_soft_limit` raises the soft limit to the
hard one. The broker calls it at start. The felix-replication and
broker-service unit test binaries raise it before `main`
(`raise_soft_limit_at_start!`), and felix-sim and the felix-cluster harness
call `raise_soft_limit_once`, so those suites pass under a soft limit of 1,024
without a manual `ulimit -n`. The hard limit stays where
it was, so a test that leaks descriptors still runs out.

What this does not cover: a log opened while the broker has no role in the
shard stays open until the broker gains and then loses a role in it, or
restarts. Registration opens shard 0 of every stream, and replication working
from a route it read before a close can reopen the log just closed.

`FELIX_STORAGE_IO_URING=1` replaces the hand-off to the log's flush thread
with `IORING_OP_FSYNC` (with `DATASYNC`, like the thread's `fdatasync`) on one
process-wide ring. It is Linux-only and default off: a kernel too old for the
opcode, or a container that forbids the syscall, falls back to the flush thread
rather than failing, because durability must not depend on an optimisation
being available. If submitting to the ring fails (other than `EINTR`, `EAGAIN`
or `EBUSY`, which only delay it), every outstanding flush is failed with that
error, which poisons its log; the file stays open until the kernel reports the
operation done. The kernel runs the sync on a worker thread of its own, so a
single log's flush is not faster this way; see
[storage-performance.md](storage-performance.md#9-each-log-flushes-on-its-own-thread).

```sh
FELIX_DURABLE_STORAGE_DIR=/var/lib/felix/streams \
FELIX_DURABLE_FSYNC_MODE=on_commit \
  cargo run --release -p felix-broker-service --bin felix-broker
```

### Deleting a stream

Once the fleet has finalized `stream_incarnations`, a stream deleted and
created again under the same name is a new stream. A new cluster finalizes it
at its first broker registration (see `docs/control-plane.md`, "Fleet
features"); a cluster upgraded from an older release waits for the
operator. A control plane that no broker registers with (brokers without
`FELIX_NODE_ID`) never finalizes it, so there the create is refused with `409`
("Deleted names" in `docs/control-plane.md`). It starts with a new log: no
records, no idempotent producer state, no consumer-group positions and no
dead letters, on every broker, including one that was down for the delete.

**A delete answers once the old groups cannot commit.** Each broker closes
its Raft member of a deleted stream only when it applies the delete, and until
a majority of a group has, the group keeps leading and acknowledging writes,
which then go with the deleted data. So `DELETE` on a durable stream or a
cache (or the namespace or tenant holding one) records a fence: for each
shard, every voter set its group could be running. Those are the placed
brokers, the voters a leader last reported committed, and every target the
control plane stored for the shard at that incarnation, including ones it
replaced before the group reached them. A leader changes voters only to a
stored target, one step at a time, through a joint configuration, so every
configuration a group can commit under is one of these. The history starts
at the first applied entry that needs metadata level 57, which the leader
proposes once every member is there, so every control-plane member keeps the
same one. That entry seeds each shard's history with its current target and
the voters a leader last reported committed. A target stored and replaced
before the control plane reached level 57 is not in it. A new control plane
of this release reaches the level within seconds of forming, so in practice
the gap is only on a group upgraded from an earlier preview build. Nothing is dropped from it
within an incarnation, since a stale leader or a lagging member may still run
an older target, so it grows by one entry per distinct target the shard had. Each broker's heartbeat answer lists
the fences naming it; the broker reports one stopped on its next beat once its
marker records the deleted incarnation and no member of it is open. Both
outlive a restart: the marker refuses a registration of the incarnation, and a
member opens only for a registered one. A shard is fenced once a majority of
each of its sets has reported, since Raft commits only with a majority of its
configuration, and of both halves of a joint one. A broker whose data
directory an operator declared dead (`POST /v1/nodes/{node_id}/declare-dead`)
counts as stopped, which lets a delete finish without it. Declaring dead a
node that is only marked down, because it lost the control plane, while it
may still be running, is the operator's word that it will not vote again:
the same assertion as abandoning a lost group. Deleting a node
record does not, since it stops nothing on the broker, so `DELETE
/v1/nodes/{node_id}` answers `409` for a node a fence still waits on until
it is declared dead. A node whose record went before the fence named it can
be registered again with `POST /v1/nodes` and then declared dead. The delete
reads the fence from the control-plane leader, so one answered by a member
that has not applied the delete yet still waits. Only then does the delete
answer `204`, so no write to the deleted incarnation is acknowledged after
it, at any ack level or fsync mode. A minority member still open cannot win an
election or commit, as both need votes or acknowledgements from the stopped
majority.
Reads can outlast the answer briefly: a leader that has not applied the delete
may serve the old records until its lease (`FELIX_SHARD_RAFT_LEASE_MS`, 1.5
seconds by default) runs out, and its followers with it. After that every read
needs a majority that no longer answers.

If the fence is not complete within 20 seconds the delete answers `503`
`deleting`. The stream is deleted, but its name is held: a create of it
answers `503` `deleting` too, and a retried delete waits on the same fence
instead of answering `404`. The fence is replicated control-plane state, so a
control-plane leader change mid-delete keeps it. A stream in memory runs no
group and has no fence, and neither does a shard whose group never formed: a
broker forms a group only on a target the control plane stored, so a shard
with no target now or in its history, no reported voters and no epoch record
has no member that could commit. A cache is held the same way, under its own
name. Below metadata level 57 a delete records none, as
before.

**Each creation has its own directories.** After the finalize the control
plane gives every stream it creates an incarnation, higher than any earlier
one of the same name (see `docs/control-plane.md`). The catalog carries it,
and each shard assignment stores the one of the stream it was written for.
The stream's shard directories end in the incarnation (see `docs/storage-format.md`), and every
store caches open logs per shard and incarnation. A stream created before the
finalize is incarnation 0 and keeps the directory names it always had, so
upgrading moves nothing.

**A marker records what the broker holds.** A durable stream has a marker
under `.streams/` in the stream store's root naming the incarnation
registered here, whether a delete of it is unfinished, and, once the control
plane has said so, the incarnation through which the name is deleted. An
ephemeral stream gets one once it has an incarnation, since its group state is
on disk too. A marker is replaced whole through a flushed sibling and a rename,
so a crash leaves the old one or the new one. A marker that does not parse is
read as unknown, and nothing is deleted on its account.

**A name never moves back.** A name's incarnations only increase, so a
registration naming one below the incarnation held here (registered, or named
by the marker and not deleted), or one the catalog deleted, comes from a
catalog view older than one already applied: a Raft member behind the one read
before, since each member answers from its own applied state, or a restart
seeded from one. The broker refuses it and leaves the stream as it is, logs a
warning and counts `felix_broker_stream_incarnation_refused_total`. A record
without an incarnation for a name this broker has seen incarnated is refused
the same way, never mapped to the held incarnation. That covers a held
incarnation other than 0, and a missing or unreadable marker while an
incarnated stream of the name has directories here. A higher incarnation
replaces the held one: the old one stops serving and its logs close, and its
data stays until a delete covers it
(`an_older_catalog_never_replaces_the_live_incarnation`,
`a_new_incarnation_replaces_the_registered_one`).

**Data goes only on the control plane's word.** A broker deletes a stream's
data on a `Deleted` change carrying `deleted_through` (or, without it, a
payload naming a non-zero incarnation), a tombstone in the catalog snapshot,
or an operator's or tool's `Broker::remove_stream`. Each names an
incarnation, and every incarnation of the name up to it goes from the stream
store. A stream's consumer groups are entries in its own log, so they go with
it.

The order is fixed. The broker first writes the marker with `retiring 1` and
the deleted incarnation; that write is the commit point. If the registered
incarnation is covered it unregisters it and ends its subscriptions, then
closes its logs (a handle held elsewhere fails with `StorageError::Closed`).
With offload on (the library only), each covered shard's copies are deleted from the offload
directory next: every key its manifest records, then its node's prefix for
that shard, recorded or not. A copy that cannot be removed, or a manifest that
cannot be read for an I/O reason, fails the delete and leaves the shard's
directory and manifest for the retry; a copy already gone counts as removed.
A manifest that does not decode is skipped with a warning, so only the
prefix is cleaned
(`retiring_a_stream_deletes_its_offloaded_copies`,
`a_manifest_that_cannot_be_read_keeps_the_shard_for_the_retry`). Each covered directory is renamed into `.deleted/` under its store's root and
the rename flushed, on the blocking pool rather than an async worker, as are
the marker and floor reads and writes and every store's directory lookups. One background thread per root removes what
`.deleted/` holds, listing it again if more arrives while it works, so a
cascade over a namespace's streams costs one thread per store
(`retiring_many_directories_runs_one_purge_worker`). The next start removes
whatever a crash left there. Last, the marker is rewritten with `retiring 0`, keeping
the deleted incarnation as a floor. Every store is tried even when one fails.
A delete cut short by a crash or an I/O error is finished at start
(`Broker::finish_pending_deletes`), by the next delete, or by the next
registration of the name, before anything opens. Applying a tombstone already
applied costs one marker read. Registering and deleting one name must not
overlap, since each reads the marker and writes it back; the broker service
runs both from its single catalog-sync task.

`remove_stream` deletes the registered incarnation. For one other than 0 the
marker keeps it as deleted, as a tombstone would; for incarnation 0 the marker
is removed, so a broker that registers its own streams can create the name
again.

**A deleted name is not created again before the finalize.** The control
plane refuses with 409 to create a stream under a name that was deleted on
the cluster until `stream_incarnations` is finalized, and a cache likewise
until `cache_incarnations` is (see `docs/control-plane.md`, "Deleted
names"). At incarnation 0 the new stream would open the deleted one's
directories on every broker, each holding whatever it had of the deleted
stream, and a new leader's first writes could disagree with records the
other members hold as committed
([#1447](https://github.com/GetFelix/felix/issues/1447)). Finalizing first
gives the new stream an incarnation and directories of its own. A new
cluster finalizes both at its first broker registration; a control plane that
no broker registers with never does.

**A delete from before the finalize keeps the data.** A `Deleted` change with
neither `deleted_through` nor an incarnation in its payload is of a stream
created before incarnations and deleted before the finalize. The broker
unregisters it, ends its subscriptions and closes its logs, and keeps the
data, as brokers always have. If the name is created again at 0 it reopens the
old logs. That is deliberate: the data goes only
when a tombstone covering incarnation 0 arrives, which can happen only after
the finalize, when nothing is created at 0 any more. A delete without
`deleted_through` delivered again therefore deletes nothing
(`a_delete_naming_no_incarnation_keeps_the_data_for_a_create_at_0`,
`a_tombstone_for_0_takes_kept_data`).

**A broker that was down still deletes.** The catalog snapshot carries the
tombstones, and the broker applies them before the snapshot's streams. One
that missed a delete and the create after it learns of the delete from the
tombstone and deletes the old incarnation's data
(`a_snapshot_tombstone_deletes_a_stream_missed_while_down`). A registration of
a higher incarnation alone never deletes the lower one's data. Most of a
snapshot's tombstones name streams the broker never held, as on a broker
joining the fleet. Those have nothing to delete, so only their floors are
recorded, all in `.streams/.floors`, replaced and flushed once for the
snapshot. A floor there refuses a registration as a marker's would, and
survives a marker lost to a crash
(`a_snapshots_tombstones_record_floors_and_delete_held_data`,
`a_tombstone_floor_outlives_its_markers`).

**A new incarnation is a new Raft group.** A stream shard's group id is its
shard key plus a group epoch, and the epoch is the stream's incarnation
(`docs/per-shard-raft.md`, "Group and member identity"). Members of a deleted
stream never hear the group of the stream created again under its name, so the
new stream inherits none of the old one's votes, commit index or log
positions, whatever generation its shards were assigned.

**A delete is applied once.** A delete names the incarnation through which the
name is gone, so a delete delivered again after the create that followed it
leaves the new stream alone. The catalog sync loop moves its cursor past each
change as it applies it and keeps that progress when a later change fails, so
one change that fails every time does not make it apply the ones before it
again.

**Nothing opens a stream at the wrong incarnation.** The first time a broker
sees a stream with an incarnation (registering one or a shard assignment
naming one), it records that in
`.streams/.incarnations`, flushed, and from then on opens a stream's logs only
at the incarnation the catalog registered (`Broker::require_registered_streams`).
At start it reads that record, or any marker naming an incarnation, before a
shard task or peer can open anything
(`Broker::require_registration_if_in_play`), so a restart is covered before the
catalog seeds. It does not wait for the fleet's features, which arrive only
after the catalog seeds. A broker that has never seen an incarnation, which is
every broker before the fleet finalizes `stream_incarnations`, behaves as it
always did: a follower takes records for a stream its catalog has not
registered yet, and a shard opens as soon as it is assigned.

Once registration is required:

- A shard assigned before its stream is registered here, or while the catalog
  still has another incarnation than the assignment names, stays `Opening`
  and opens on the first assignment pass after the registration catches up.
  It holds up no other shard and is never marked failed for it.
- A log opens only at the incarnation asked for (`Broker::shard_log_for`),
  which refuses before creating anything, so a delete and create landing
  between a check and the open cannot hand a request the new stream's log, nor
  create it at the old stream's base.
- A shard opening for an assignment opens at the incarnation the assignment
  names.
- The wait asks the catalog sync to poll at once instead of at its next
  interval (`Broker::request_catalog_refresh`), so a lagging catalog costs one
  poll, not `FELIX_CONTROLPLANE_SYNC_INTERVAL_MS`. Asked-for polls start 100 ms
  apart and double, up to the interval, while they fail or bring nothing new,
  so a fleet waiting on a slow or absent control plane does not hammer it; one
  that brings something resets the gap.

**Restoring to a backup point.** `felixctl data restore-point` rewrites each
stream's marker to the incarnation the point names, with no deletion floor,
because the operator's restore is the evidence. The broker then takes the
point's incarnation even if it registered, or saw deleted, a later one after
the point. It deletes nothing: directories of incarnations created after the
point stay until a tombstone covers them
(`a_restore_to_a_backup_point_takes_the_points_incarnation`). A control plane restored to an
earlier point while its brokers keep running is another matter. A broker
holding a later incarnation than the restored catalog names refuses that
stream, since it never moves a name to a lower incarnation. Run
`restore-point` with the matching backup point, or delete the stream and
create it again; the new create gets a higher incarnation from the control
plane's clock.

What this does not cover:

- Data of a name deleted before the finalize and never deleted again after it
  stays on the broker, as it did before incarnations. Nothing opens it unless
  the name is created again at 0, which only happens before the finalize.
- Offloaded copies of a shard deleted by an earlier release, or while
  offload was off, stay in the offload directory.
- Offloaded copies of a shard deleted while the offload archive is unmounted.
  A missing copy counts as removed, so the delete finishes and the copies stay.
- Recorded copies outside the node's own prefix, when the shard's manifest does
  not decode.
- A stream created again at incarnation 0, before the finalize, continues the
  deleted stream's logs on each broker. The control plane refuses that create
  for a name it recorded as deleted, so this is left to names deleted before
  it recorded them (before every member reached metadata level 18). To drop
  the old records, finalize `stream_incarnations`, then delete the stream and
  create it again, which opens new logs.

### Deleting a cache

Once the fleet has finalized `cache_incarnations`, a cache deleted and created
again under the same name is a new cache: no entries, no counters, on every
broker, including one that was down for the delete. It is the stream design
above, applied to the cache store (`caches/`) and the counter store
(`counters/`):

- **Each creation has its own directories.** The control plane gives each
  cache it creates an incarnation, and each cache shard assignment carries it
  (see `docs/control-plane.md`). A cache shard's directory, and its counter
  shard's, end in the incarnation; a cache from before the finalize is
  incarnation 0 and keeps the directory names it always had, so upgrading
  moves nothing and an existing cache's entries and counters stay readable
  (`a_cache_from_before_incarnations_survives_the_upgrade_until_deleted`).
- **A marker records what the broker holds.** One per cache under `.streams/`
  in the cache store's root, in the stream marker's format, with the floors
  file and the in-play record beside it. None is written for a cache at
  incarnation 0 that has none yet, so nothing new lands on disk before the
  finalize.
- **A name never moves back.** A registration below the held incarnation, at
  or below a deleted one, or without an incarnation for a name seen
  incarnated is refused and counted in
  `felix_broker_cache_incarnation_refused_total`
  (`an_older_incarnation_is_refused`,
  `a_deleted_incarnation_is_not_registered_again`). A higher incarnation
  closes the held one's logs, ends its watches, and keeps its data until a
  delete covers it. Its Raft group closes in the same step, so an operation
  that arrives before the new group opens is refused as retryable and never
  reaches the old one
  (`a_recreated_durable_cache_keeps_what_it_acknowledged_before_the_next_pass`).
- **Data goes only on the control plane's word**: a `Deleted` change with
  `deleted_through` (or a payload naming a non-zero incarnation), a snapshot
  tombstone, applied before the snapshot's caches, or an operator's
  `Broker::remove_cache`. Every covered incarnation goes from both stores
  through a retiring marker and `.deleted/`, and a delete cut short is
  finished at the next start (`a_recreated_cache_starts_empty`,
  `a_tombstone_deletes_a_cache_deleted_while_the_broker_was_down`,
  `a_delete_cut_short_is_finished_at_start`). A delete from before the
  finalize names no incarnation and keeps the data, as before
  (`a_delete_naming_no_incarnation_keeps_the_data`).
- **Nothing opens a cache at the wrong incarnation.** Once a broker has seen a
  cache with an incarnation it records that on disk, and from then on opens a
  cache's and its counters' logs only at the registered incarnation
  (`logs_open_only_for_the_registered_incarnation`).
- **A cache store with no log** (a broker without durable storage) drops a
  deleted cache's entries when the delete finishes or a different incarnation
  registers.
- **Restoring to a backup point** rewrites each cache's marker to the
  incarnation the point names, as for streams.

Forwarded cache operations are still checked by generation only, as are
forwarded publishes (#1209).

## Observability

| Metric | Answers |
| --- | --- |
| `felix_storage_append_duration_seconds` | how long a durable publish takes end to end |
| `felix_storage_sync_duration_seconds` | how much of that is the device |
| `felix_storage_sync_batch_appends` | group-commit fan-in in records per flush; near 1 under single-record load means no batching |
| `felix_storage_unsynced_bytes` | data a crash would lose right now |
| `felix_storage_sync_failures_total` | non-zero means acknowledged durability is in doubt |
| `felix_storage_full_total` | writes and log creations refused because the disk or quota was full; none of them wrote anything |
| `felix_storage_segment_roll_total` | rollover rate |
| `felix_storage_recovery_duration_seconds` | startup cost |
| `felix_storage_recovery_truncated_bytes` | bytes discarded from a torn tail |
| `felix_storage_producer_state_rebuilt_total` | opens or truncations that read sealed segments to rebuild idempotent producers' state, because the snapshot was missing or out of date |
| `felix_storage_offload_segments_total`, `felix_storage_offload_bytes_total` | segments and bytes copied to the object store, verified and recorded |
| `felix_storage_offload_failures_total` | offload passes that failed, a missing or read-only directory included; while they keep failing, retention cannot delete a segment without a copy or any after it |
| `felix_storage_offload_failing_logs` | logs whose last offload pass failed; non-zero means local disk is growing past retention |
| `felix_storage_offload_held_bytes` | bytes retention would delete but keeps until offload copies them |

Of these, a broker's shards record only the `felix_storage_sync_*` series and
`felix_storage_full_total`. The rest come from the record log, which only the
library opens. A Raft shard's retention reports
`felix_broker_raft_retention_trims_refused_total` instead.

In the library, the first two together answer the question that actually comes
up: *is durability the bottleneck?* If sync dominates append, the fsync policy is the cost.

## Storage identity

A broker with durable storage keeps a random 16-byte id in `<root>/storage-id`
(format in `docs/storage-format.md`). It is read at startup, before any store
opens and before the broker registers, and sent with the registration as
`storage_id`, 32 lowercase hex digits. A broker without durable storage
makes up a new id each time it starts and never writes it down, since a
restart of such a broker has kept nothing.

The id names the data, not the node. A restart after a clean stop keeps it.
A wipe gives a new one: anything that removes the file, whether a deleted or reformatted data
directory, a replaced disk, or a fresh volume mounted at the same path, means
the next start finds no file and writes a new id. Deleting, emptying or restoring a shard's
directory and leaving the rest of the data directory in place keeps the id, so
that loss is not detected. A Raft member whose directory went back by less
than one log-mark interval can vote for a candidate that lacks an acknowledged
record, so an acknowledged write can be lost (#2376; `docs/per-shard-raft.md`,
"Questions", 11). Never change one shard directory. To recover a broker's
storage, stop the broker and replace or wipe its whole data directory. An upgrade from a build
without storage ids looks the same, so the first start on this release gives
every broker a new id even though its shards are intact. A file that does not
decode is replaced with a new id. `felixctl data restore-point` also writes a
new one, because restored logs are an older copy of what peers last saw here,
and so does `felix-broker rotate-storage-id`; both record the restore for a
standalone broker (see below).

A machine crash under `Periodic` or `None` (a power loss, a kernel panic, a
reboot) keeps the directory but can lose the unsynced tail of a log, records
the broker may already have acknowledged to a client or a leader. So the
broker gives the directory a new id when it starts after one. A crash of the
broker's process alone (`SIGKILL`, an OOM kill, a panic) loses none of them:
every acknowledged record was handed to the kernel with `write` before it was
acknowledged, and the page cache that holds it outlives the process and is
still written back. So on Linux the id stays. `<root>/run-state` (format in
`docs/storage-format.md`) records which it was:

- **At startup**, before any store opens, the broker reads the id and the
  record. If the last run was under `Periodic` or `None` and did not record a
  clean stop, it writes a new id unless the record names the boot of the
  machine still running ([#1367](https://github.com/GetFelix/felix/issues/1367)).
  Keeping the id that way first calls `syncfs` once for each filesystem
  under the data directory (one per device among the root and every
  directory below it, so a shard on another mount is covered). What the
  crashed process left to the page cache is then on the device before the
  id is announced, and a later clean stop vouches only for what is there.
  Without it, a retired segment the crashed run never sealed would stay
  dirty, and a power loss after the next clean stop would lose it under the
  same id. The sync also reports a writeback error the crashed process never
  saw. If it fails, the id rotates. It has no timeout: a dead or very slow
  disk holds startup here, as recovery would anyway.
- **Linux only.** macOS's `sync` only queues the writes, so nothing there
  can say the page cache reached the device, and a relaxed crash on macOS,
  or any platform but Linux, rotates the id as it did before: a process
  crash under `periodic` or `none` still costs a re-copy there.
  Then it records that a run is under way, under which mode, and in which
  boot, and syncs that with the directory before any store opens. Recovery is
  this run's first write, and only the id this returns is sent to peers or the
  control plane.
- **On a stop**, after every store (streams, caches, groups, dead letters,
  counters) is flushed, the broker records a clean stop. Only if the flush
  succeeded, no drain step that can write ran past its deadline (one still
  running may write after the flush; deregistering and heartbeats do not
  count), and no log was poisoned during the run: a failed fsync may already
  have dropped pages that run acknowledged. A
  `felixctl data restore-point` that finishes records a clean stop under the
  id it wrote.
- **Anything else is a crash**: `SIGKILL`, an OOM kill, a power loss, a panic
  that ends the process, or a drain that ran out of time. A panic inside a
  task the runtime contains does not stop the process, and the stop that
  follows is judged like any other. So is a record that does not decode or
  names another id.
- **A failed fsync forgets the boot.** The kernel may drop the pages it could
  not write, so from then on the page cache no longer vouches for what the run
  acknowledged. The first failed sync of a segment, and the first log
  poisoned in the process, rewrite the record without its boot, and so does
  a stop whose flush failed. The record of an `OnCommit` run, which names no
  boot, is rewritten as a relaxed run without one. A crash after that
  rotates the id in any boot. That rewrite is not synced: only a process crash
  has to find it, and a machine crash rotates anyway. When the rewrite fails,
  for example because the disk is full, the record is cut to nothing in place
  instead. An empty record reads as a relaxed crash in an unknown boot, so it
  rotates too, and the cut needs no new file, nor a free block on ext4 or XFS.

A rotation after a relaxed crash can also keep the Raft marks. Before it
rotates, the start compares the root's mark sequence with the run witness's
copy and the control plane's copy for the old id. When it is at or above
both, with at least one of them there, `raft-marks` is renamed to
`raft-marks-before-<old id>` rather than removed. Each Raft copy minted
under the old id is judged against those marks when it opens, and one that
still holds its vote is kept as a power cut, so a re-form counts that vote.
A directory older than its registration keeps no marks and is recorded as
a restore. See `docs/per-shard-raft.md`, "A relaxed crash keeps the marks it
can vouch for".

The boot is the kernel's boot id, `/proc/sys/kernel/random/boot_id`, read
once at startup (macOS records `kern.bootsessionuuid`, but never keeps an id
on it). Every restart, kernel
panic and `kexec` gives a new one. A container sees its host's, which is the
right one, since the page cache is the host's too. A volume moved to another
machine meets a different boot id and rotates, as it should. Where there is
no boot id, on another platform or when it cannot be read, a crash rotates as
if the machine had gone down, and so does a record an older release wrote,
which names no boot. Silence never keeps the id.

One rollback the boot id cannot see: restoring a VM or container from a
memory snapshot, or a disk snapshot taken with the machine running, puts
the broker back in a boot whose id has not changed, with the page cache and
the disk both older than what peers last saw. A run that crashes after such
a restore keeps its id. Where snapshot restores are part of operations, run
`felix-broker rotate-storage-id` on the restored data directory before the
broker starts, as for any restored copy (see "Restoring to a backup point"
and [#1334](https://github.com/GetFelix/felix/issues/1334)). On a standalone
broker that is the only way: deleting `storage-id` by hand records no
restore, and its Raft shards stay closed.

A crash under `OnCommit` keeps the id, since every record it acknowledged was
synced first. The record names the mode of the run that crashed, so changing
the mode across a restart does not hide one. A clean stop keeps the id under
every mode. The cost of a machine crash is one copy started over per shard
the broker holds: each Raft member comes back as a new copy, and its group's
leader catches it up as a learner.

Keeping the id after a process crash rests on one property of the write path:
nothing is acknowledged while it is still only in the process's memory.

- A batch is encoded into a staging buffer and handed to the kernel with one
  `write` on the log's append thread. The append is acknowledged only after
  that `write` returned, so a record a client or a leader heard about is in
  the page cache.
- No log uses `O_DIRECT`, `mmap` or a user-space write buffer for data. The
  optional `io_uring` path (`FELIX_STORAGE_IO_URING`) submits only `fsync` and
  polls, never a write, and under `OnCommit` the acknowledgement waits for its
  completion.
- What is written behind is derived: a segment's sparse index and a cache's
  key index (`keys.idx`), both rebuilt from the segment when short, and the
  `durable.mark`, which only bounds what recovery may call damage.
- The one exception is a Raft log's committed index, which is written
  behind in every fsync mode, at most once a second, and once more
  after the last advance, since it moves on almost every entry and openraft
  waits for `save_committed` before it applies ([storage-format.md](storage-format.md),
  "`replica`: the accepted generation and the commit offset"). After a crash
  it can read back behind. It is not a record and not what the id vouches
  for: openraft re-learns the commit index from the leader.

The first start on a release with this record finds none. It rotates only if
the id was already there and startup would repair a shard: a torn tail, a
rollover left half done, or damage it refuses (it runs the recovery plan for
every shard to find out, which reads the active segments once more). An
orderly roll therefore keeps every id. A crash of the older release that left
no torn tail, which a power loss on page boundaries can, is not detected on
that one start. A downgrade after a clean stop keeps the id: a clean stop is
written in the layout older releases read. A relaxed run under way is written
in a newer layout that names the boot, which an older release does not
decode and so reads as a relaxed crash, as it would its own record of that
run: a downgrade after a crash rotates, as it did before. A record written by
the release before boot ids (#1284) names no boot, so the first crash after
moving up rotates. A crash under a release older than #1284, before moving up
again, is not detected.

**A directory older than the node's last registration also gets a new id**
([#1334](https://github.com/GetFelix/felix/issues/1334)). A data directory put
back from a volume snapshot or a copy keeps its id and can hold less than peers
counted, under any fsync mode, `OnCommit` included. Nothing in the directory
shows that, but the node's registrations can. `<root>/registration` (format in
`docs/storage-format.md`) holds the node incarnation the control plane gave at
the broker's last registration, rewritten at every registration, including a
second one in the same run. At startup a cluster member with durable storage
asks the control plane for its node's current incarnation (`GET
/v1/nodes/{node_id}`, which needs `node.view:cluster:*`, the permission its
catalog feeds already need) before any store opens. If the control plane is
ahead of the record, the node registered at least once that this directory
never saw, and the start writes a new id before the `running` record. The same
answer carries the storage id the node last registered with. When it names
another id than the one this start runs under, the copies the node held are
gone or set aside, and each of its Raft members comes back as a new copy that
its group catches up as a learner. It records that in a `replaced-storage` file under the data root
before it registers the new id, and never removes it, so later starts know
too once the control plane holds the new id. The file also names the new id
and the incarnation the control plane held, so a start from the
control-plane view can tell a view registered since from an older one.

- **Unreachable control plane:** the broker opens nothing and announces no id
  until it answers, asking again with backoff up to 5 seconds. A stop while
  it waits leaves the directory as it was. A refusal fails the start; a 401 is
  waited out, since a refreshed credential may still arrive. The metrics
  listener is bound before the wait: `/live` answers `200` and `/ready`
  answers `503` with the reason, so a liveness probe does not restart a
  broker that is waiting. The full server takes over the same socket once
  the broker is built. With `FELIX_START_WITHOUT_CONTROLPLANE` on, a
  directory that qualifies starts from its control-plane view instead. It
  qualifies only with a run witness (see "The run witness" below), which a
  restored directory does not have. This check still runs once the control
  plane answers, before the broker registers: a directory found behind is
  marked replaced, gets a new id and the broker stops
  (`docs/control-plane.md`, "Starting while the control plane is down").
- **No evidence keeps the id:** no record (a new directory, or the first start
  on a release that writes one), a node the control plane has never
  registered, or a control plane behind the record, which was itself restored
  or forgot the node. A record that does not decode reads as older than any
  registration.
- **A crash between a registration and its record** makes the next start
  rotate. That costs a copy and loses nothing.

A rotation for this reason is treated like one after a crash: the broker
leads nothing from the copy it led before. It does not catch a snapshot
taken during the node's current registration. That snapshot recorded the
incarnation the control plane still holds, which is what the live directory
would show after an `OnCommit` crash, so the id is kept. Nor does it catch a
snapshot from before the node was deleted (`DELETE /v1/nodes/{node_id}`): the control
plane registers it again at incarnation 0, so the check stays quiet until the
control plane passes the old incarnation again. Restoring such a snapshot
still needs `storage-id` deleted by hand; see
`docs-site/src/content/docs/deployment/backup-and-restore.md`.

**A start that rotated the id leads nothing from a copy that may be short
of what it acknowledged** ([#1295](https://github.com/GetFelix/felix/issues/1295)).
Each of its Raft members comes back as a new copy that its group does not
know, and the group's leader catches it up as a learner before it votes, so
records the crash may have cost it are never counted. The ballot keeps the
vote the copy gave, synced whatever the fsync mode, and the start records the
id it rotated away in `rotated-ids` (`docs/storage-format.md`).

A standalone broker has no other copy to catch a rotated one up. The start
records a relaxed crash's rotation in `relaxed-crash-id`, and each Raft group
of one then re-forms itself from its own kept copy: it keeps every record
that reached the disk, including ones past the saved commit, and starts its
next offsets above everything the crashed run reserved. What it loses is the
unsynced tail `Periodic` allows.

A standalone data directory put back from a backup or a snapshot holds the
reservation of the moment it was copied, not of the run that came after it.
Started as it is, its groups would hand out offsets that run already handed
out, in every fsync mode: under `OnCommit` nothing rotates at all, and a
re-form from the copy starts only above the copy's own reservation. So after
putting one back, run `felix-broker rotate-storage-id` with the broker
stopped. It records the restore in `relaxed-crash-id` as well as rotating
the id, and each group then re-forms from its restored copy with its next
epoch on the backup-point restore's time line: 2^14 offsets per
millisecond of the broker's clock, plus 2^40. That is above every offset
given out since the copy was taken: a leader gives out at most 2^13
offsets per millisecond plus a bounded burst, which it enforces when it
proposes, and the clock must not have gone back. What it loses is what was acknowledged after the copy.

The tool writes `restore-pending` before it starts and removes it once the
evidence and the new id are on disk. A start that finds it refuses, naming
the command to run again, so a tool that crashed part way cannot leave
restored data under the old id. Nothing in a directory can show it was put
back without the tool: a copy made by hand, a volume snapshot rolled back or
a VM restored is not detected and can reuse offsets
([#3048](https://github.com/GetFelix/felix/issues/3048)). See
`docs/per-shard-raft.md`, "A standalone broker re-forms itself".

0.7's replication protocol (the hybrid) also kept `replica-set` and
`switch-seal` in a shard directory and `copy-trust` and `copy-trust-kept` at
the durable root. Nothing reads them now: a log's open
(`crates/server/felix-storage/src/disk_log/retired.rs`) and a start
(`remove_retired` in `crates/server/felix-storage/src/run_state.rs`) remove
them unread. A root that holds a hybrid shard directory, a directory with
segments and no Raft copy file, is refused before the start runs
(`refuse_hybrid_data` in `services/felix-broker-service/src/node/startup.rs`),
clustered or standalone, so it keeps its `copy-trust`, which a rollback to 0.7
reads. 0.8 does not migrate such data: the message tells the operator to point
`FELIX_DURABLE_STORAGE_DIR` at an empty directory. See
`docs/storage-format.md`, "Retired files".

A ballot can also mark its vote committed, meaning a majority granted it.
That bit is format v2 of the file, written only for a committed vote, and
a Raft log's `DiskLog::save_vote` writes it for openraft's committed vote. A
save writes the
ballot before `replica` (a Raft log's `save_vote` leaves `replica` to its next
commit write), so a crash at any step of it opens with the vote
from before the save or the vote it saved, never a mark on a vote that did
not reach the disk. See `docs/storage-format.md`, "`ballot`".

A peer's handshake carries its storage id and node incarnation
(`crates/server/felix-replication/src/peer/identity.rs`), so a wiped data
directory is told from a restart.

### The control-plane view

A cluster member also keeps `<root>/controlplane.view`: a copy of what the
control plane last told it about its own shards. That is the fleet's
finalized features, the assignment of every shard the node is in, the
addresses of the nodes those assignments name, and the catalog entries those
shards open at. It is there so that a broker restarted while the control
plane is down can start from it
([#1196](https://github.com/GetFelix/felix/issues/1196)).

It is read at startup only with `FELIX_START_WITHOUT_CONTROLPLANE` on, and
only when the startup lookup found the control plane down. A broker uses it
only if it names this node, the storage id on disk is the one it was
registered under, it was registered after any `replaced-storage` marker on
the directory, the run witness names the directory (see "The run witness"),
and this build reports every feature it lists; otherwise the broker waits for the control plane. See `docs/control-plane.md`, "Starting while the control plane is
down".

A background task builds the view from what the broker holds in memory and
rewrites the file when the view changed, at most once a second and once more
at a clean stop. A second in which no route, node address, catalog entry,
fleet feature or registration changed builds nothing. It writes nothing until the broker has registered in this
process and taken a routes snapshot and a catalog snapshot from the control
plane, so every part of a view on disk is an answer the control plane gave
this broker. Routes a start seeded from the view do not count as that
snapshot. The parts
are read one after another, so they can differ by as much as the routes and
catalog feeds differ at any moment on a running broker. The file is replaced
whole by a synced rename, so a crash leaves the older view or the newer one.
Losing the last second of changes leaves an older view.

A broker that deregisters removes the view durably before the request goes
out, and puts it back only when the request never connected. A node that has
left may already have had its shards moved to sets without it, so a later
start must not stand or vote from the old ones: with no view it waits for the
control plane. A crash between the two steps leaves no view, which is the
same wait.
A broker that stops because the control plane refused it, or found its
directory restored or registered under another storage id, removes the view
too. A node an operator deregistered, or one expired while it was down, keeps
its view. Each Raft group elects its own leader, and a start from the view
opens no Raft member until the control plane has answered the restore check
(`qualify` in `services/felix-broker-service/src/node/from_view.rs`).

A file that is damaged, cut short, from another format version, or another
node's reads as absent, and the broker then waits for the control plane as
before. The format is in `docs/storage-format.md`, "`controlplane.view`".

### The run witness

A start from the control-plane view needs to know the directory was not put
back from an older copy, and nothing in the directory can show that: a
restore brings back every file, the view and the storage id included. With
the control plane up, the node's registrations show it. Without it, the
broker looks outside the directory
([#2071](https://github.com/GetFelix/felix/issues/2071)).

Every start, with the control plane or without it, writes a new random token
to `<root>/run-token` and the same token to a **run witness** in `/dev/shm`,
with the machine's boot id and the directory's path. `/dev/shm` is memory: a
restore of the directory or a rollback of the disk does not bring an old
witness back, and a reboot clears it. The start removes the old witness first
and fails if it cannot, so no witness ever names a token older than the
directory's last start.

A start from the view goes ahead only when the witness names this directory,
this boot and the token on disk. So:

- **A process restart on the same Linux machine, in the same boot,** finds
  the witness its last run wrote and starts from the view. So does a
  container restart inside a live Kubernetes pod, since the pod owns
  `/dev/shm`.
- **A fresh container** (`docker restart`, a Compose restart, a new pod) gets
  a new `/dev/shm` with no witness, and the broker waits.
- **A copy put back from before the last start** holds an older token, and the
  broker waits for the control plane.
- **After a reboot, on a new machine or pod, or at another path,** there is no
  witness, and the broker waits. Nothing local can tell a restore apart then.
- **Platforms without `/dev/shm`**, macOS included, never start from the view.
- **Brokers under different users** keep separate witnesses: the file name
  carries the user id, since `/dev/shm` is sticky and a start could not
  remove another user's file.

A copy taken during the last run and put back before the next start holds
the current token. The control plane's check cannot see that case either,
since the copy recorded the incarnation the control plane still holds; such a
restore needs `storage-id` deleted, or `felix-broker restore-point`.

Beside the run witness, the Raft storage keeps a `.restore` file holding
each shard's highest witnessed epoch base and log bound for the boot. The
next run leaves it alone, so a standalone broker restored from a backup
taken before an earlier restore epoch still checks the restore time line
against that bound while `/dev/shm` survives.

### Raft copy marks

Under the Raft engine each data root also keeps `raft-marks`: per shard, the
copy id, the highest vote and the last log id the copy reached on disk. An
open compares a shard directory with them, and a directory below either mark
was put back, so its copy is replaced under a new id. Every synced write of
the file raises the root's sequence, which the run witness and the control
plane copy (see `docs/per-shard-raft.md`, "The root sequence").

The vote mark is synced, and the witness told, before a vote is answered. The
log mark is batched: once a second one synced write carries the flushed
position of every shard on the root that moved. It names only what a flush
has already covered, so it is never above the log, and a member that opens
marks what it recovered at once. The cost is a window: a shard directory, or
the whole root in the same run, put back to a state no older than the last
mark write (about a second, up to about six while a mark write hangs) with
no vote since is not caught. A failed write of `raft-marks` stops appends
and votes for every shard on the root until the disk takes writes again. Then
the file is rewritten whole from the marks as last synced, through a synced
temporary, and the stopped members open again. Nothing is read back from the
failed file and the failed write is not tried again: every mark queued behind
the failure fails, so no caller told of the failure is later told its mark is
synced. A write
that hangs fails nothing: once the marks are five seconds old the batched
shards' appends wait for the next batch, and votes wait on the same writer,
so both resume when the disk does. Restoring a single shard
directory is unsupported for that reason. See `docs/per-shard-raft.md`, "What
this does not catch".

The file is grown with zeros 64 KiB at a time, in the same write and sync as
the frame that needs the room, and later frames are written over the zeros.
Most mark syncs then change neither the size nor the blocks, so they flush
data without a journal commit, and the segment flushes do not wait behind
one (`writes_land_on_zeros_ahead_of_the_frames`). Zeros never decode as a
frame, so an open reads them as the end of the frames and keeps them. A
torn write over them is cut as before (`a_torn_last_write_is_cut`).

## Restoring to a backup point

A backup point (see
`docs-site/src/content/docs/deployment/backup-and-restore.md`) records one
committed offset per shard. The shard's directory is copied while its broker
keeps writing, so the copy usually holds more than the point, and
`felixctl data restore-point` cuts it back with `raft_copy::restore_copy`.
`raft_copy::check_copy` says, reading only, whether a copy could be cut:
`restore-point --check` runs it on a copy just made.

Copying a live shard is safe because **records are never rewritten**. Once a
record below the point is in a segment, those bytes are final: later appends
only add bytes past them, rollover seals and starts a new file, and
preallocation reserves blocks without moving the file size. A copy taken after
the point therefore holds every byte below it, and whatever it caught past it,
a torn last record included, is either repaired by recovery on open or cut by
the restore. The small files are copied before the segments, so none of them
claims more than the segments copied after them hold. A shard's directory
holds `.frames` segments and its own small files (`frames.mark`, `ballot`,
`raft-purged` and others), and the runbook copies all of it
(`the_documented_copy_takes_a_whole_raft_shard_directory`).

Ordinary truncation refuses to cut below the commit offset, because those
records were acknowledged on a majority and this copy may be the last one. A
restore goes back in time on purpose. `restore_copy` drops the entries past
the point and saves the point as committed. It refuses a copy that ends before
the point, begins after it, or holds state past it that no cut takes back.
Running it again on a restored copy changes nothing.

Only a Raft copy can be restored. Before storage opens, the restore looks at
every stream, cache and counter log in the data directory, whether the point
names it or not. If one is a plain log, such as 0.7 wrote, or a Raft copy with
no `raft-copy` file, it names them all and changes nothing, storage id included
(`a_log_that_is_not_a_raft_copy_is_refused_and_nothing_changes`). No broker
would start on such a directory. `felix-broker rotate-storage-id` makes the same check
(`a_directory_with_a_plain_log_is_refused`).

Before it cuts any log, the restore gives the data directory a new storage id
(see [Storage identity](#storage-identity)), so a restore that fails part way
does not leave older data under the id peers know. Removing a follower's copy
of a restored shard is safe only on a broker the restore also ran on, since
that is what gave it a new id; a missing shard directory alone keeps the old
one. A broker the restore skipped starts with an empty data directory.

## Tools

`felixctl data inspect segments <data-dir>` reports, read-only, without starting a broker, every shard's
segments, whether their records and indexes verify, and what startup would do
with each one. It reads a Raft shard's frames through the same checks an open makes, and
a directory it cannot read is an error. It takes no key, so it checks a sealed file's
stored bytes and names it as not opened. For the record logs of releases before 0.8,
`felixctl data inspect records <data-dir> <tenant/namespace/name/shard> --offset N`
decodes the records around one offset: read-only, seeking with the sparse index (checked, not
trusted), and stopping at the first record that does not verify. It runs the same recovery plan
to tell a torn tail from damage and to leave out a rollover's leftover segments. See "A broker
will not start" in the docs site's `deployment/diagnosing.md`.

```sh
# Write, then verify what survived.
felix-log-tool write  --dir /var/lib/felix/streams/shard --records 100000 --fsync on_commit
felix-log-tool verify --dir /var/lib/felix/streams/shard --payload-bytes 128

# Measure one policy.
felix-log-tool bench  --dir /tmp/bench --records 20000 --concurrency 8 --fsync on_commit
```

Every log directory has a lock: an exclusive `flock` on the directory
itself. Whatever writes inside a log directory holds it while it writes:

- an open log, from its open until it is closed or shut down. Stream,
  cache, counter, dead-letter and Raft logs all take it, before recovery
  looks at the tail. A close or a shutdown lets go of it before it
  returns, whatever clones of the log are still alive: those clones can no
  longer write. A log that is only dropped lets go when its last clone goes
  and any file work it started (a roll, a flush, a read) has finished. A
  reservation extension waiting to start does not hold it; one already
  reserving holds the log until its fallocate returns, and a close waits
  for it before letting go. A broker stopping,
  a shard closing and a store shutting down all close their logs, so an
  open in the same process right after never finds the directory busy.
  Code that serves a `Broker` itself must call `Broker::shutdown_storage`
  before opening its directory again. Aborting the serve loop is not
  enough: each client connection it spawned keeps the broker, and so its
  logs, until that client goes.
- a Raft copy's open, from the first look at its copy file through any
  rotation into the open log.
- a re-form's stop, its start, and a group of one's re-form, from the
  first check to the last write, including the opens they make on the way.
- `felix-broker restore-point` cutting a Raft copy back, and an older
  build's half-finished cache or counter compaction being settled before
  the log opens.

A second taker is refused at once with "resource busy" and the directory's
name; nothing waits for the lock. That includes a second open in the same
process.

Every `felix-log-tool` mode opens the log for writing, `verify` included:
opening runs recovery, which cuts a torn tail. So each one is refused on a
directory a running broker holds. Stop the broker first, or use
`felixctl data inspect`, which only reads.

A broker also locks its data directory itself, the same way, for as long
as it runs. That lock covers the directory's own files, which no log's lock
does: the run record, the run token, the storage id, the marks, the
registration and rotation records, the control-plane group and view files,
and the offload node id. It is the first thing a start does with the
directory, before it reads or writes anything there, so a second broker
pointed at the same directory stops at startup, before it is ready, with an
error that names the directory and says another broker process holds it.
It never gets as far as writing its run record or rotating the storage id
under the first. The broker lets go of it only once its storage is shut
down, whichever way the run ends: after the drain, or after a start that
failed once storage was open (a listener port already taken, say). Before
letting go it stops every task that can write under the directory, the
Raft members, the restore gate, cache expiry and, on a late failure, the
listeners, membership and the catalog sync, then closes storage and records
the stop. A start that failed this way returns only after all of that, so a
broker started again in the same process finds the directory free and its
stop recorded as clean. A running broker dropped without stopping closes
on a task of its own, and if that cannot finish the lock stays held until
the process exits. All of this runs against the drain timeout
(`FELIX_SHUTDOWN_DRAIN_TIMEOUT_MS`). A task or client connection that has
not stopped by then, or a drain step that may write and was cut short,
means the stop is not recorded as clean, so the next start reads it as a
crash, and the lock stays held until the process exits. The broker still
exits on time. A simulated broker holds the lock too.

Two directories a broker uses outside its data directory are not locked,
because they are shared: the library's offload directory, an archive several
brokers may write to, and
the run witness directory under `/dev/shm`, which every broker on the
machine uses.

`felix-broker restore-point` and `felix-broker rotate-storage-id` take the
same lock and hold it until they finish, so each is refused while a broker
runs on the directory, and a broker started while one runs is refused.
`felix-broker inspect` and `felixctl data inspect` only read and take no
lock, so they work on a running broker's directory. Copying a directory
for a backup takes no lock either.

The lock goes away with the process that holds it, so a crash or a kill
leaves no stale lock behind and the next start goes ahead. See "One open at
a time" in `docs/storage-format.md`.

Some filesystems cannot lock a directory. On Linux NFS `flock` is emulated
with byte-range locks, which a directory cannot take, and some FUSE mounts
do not support it. On such a filesystem the lock on the data directory
fails at startup, before the broker is ready, and the broker does not
start. The error names the directory
and says to keep it on a local disk. `felix-log-tool` fails the same way at
its open. Other network filesystems may grant the lock on each host
separately, which keeps two opens on one host apart but not two hosts that
mount the same share. Keep the data directory on a local disk.

The end-to-end demo (publish, crash, restart, recover) is:

```sh
cargo run --release -p felix-broker-service --bin durable-restart-demo
```

It verifies its own claims rather than narrating them, so a regression makes it
fail rather than print the wrong numbers.

## Testing

| Suite | Covers |
| --- | --- |
| `felix-storage` unit tests | format round-trips, golden vectors, rollover, index equivalence, every recovery verdict |
| `tests/crash_recovery.rs` | a real process `SIGKILL`ed mid-append, per fsync mode, including repeated crash cycles |
| `tests/format_fuzz.rs` | seeded mutation fuzzing: no panics, no unbounded allocation, no silent loss |
| `fuzz/` | libFuzzer targets exploring the same properties much further, plus the cache and counter records and the per-shard state files; run nightly (see `docs-site/src/content/docs/development/fuzzing.md`) |
| `felix-broker-service --test open_file_limit` | a shard opened with no descriptors left fails with the open-file limit error, leaks none, does not serve while the held shard keeps serving, and opens once descriptors free up ; each step of the open, run out of descriptors in turn, leaves the shard opening (never failed) and the retry opens it |
| `felix-broker/tests/durable_streams.rs` | ordering, restart, rejection without storage, durable vs non-durable isolation |
| `felix-cluster --test backup` | a backup point taken under load is committed and misses nothing acknowledged before it (`a_point_under_load_is_committed_and_misses_nothing_acknowledged_before_it`), and a live copy restored to it keeps every earlier acknowledgement and nothing past it (`a_live_copy_restored_to_the_point_keeps_every_ack_before_it_and_nothing_after`) |
| `felix-cluster --test failures writes::` | a real broker whose segment writes fail with `ENOSPC` or `EIO`, every time or once, injected the same way: a refused write is never acknowledged, on a `Leader` or `Quorum` leader, a follower that refuses one is not counted toward a `Quorum` majority, and once the disk takes writes again the log holds every acknowledged record in order (on Raft a refused one may also land, once) |
| `felix-cluster --test failures fsync::` | a real broker whose fsyncs are slow, fail with `EIO`, or fail once and then succeed, injected through `FELIX_STORAGE_FAULT_FILE`: no acknowledgement rests on a failed flush, nor on anything after it on that log. A `Quorum` record whose leader's fsync failed is acknowledged only if a majority of the other copies synced it first (see `docs/cluster-harness.md`) |

## Limits today

- **Retention is off unless configured.** `retention_bytes` and `retention_age`
  are both unset by default, so an existing deployment keeps growing without
  bound exactly as before. Setting either bounds the log: whole sealed segments
  are deleted from the head, `base_offset` rises, and offsets below it report
  `Trimmed` (storage) or `CursorTooOld` (broker) rather than a short read. See
  [Retention](#retention) below.
- **No tiered storage.** A Raft shard cannot offload, so a broker with
  `FELIX_DURABLE_OFFLOAD_DIR` set refuses to start. The record log can copy
  sealed segments to a directory, and nothing reads the copies back. See
  [Tiered storage: offload](#tiered-storage-offload) below.

## Retention

A durable log grows until something deletes from it. Two bounds, both optional
and both off by default:

| setting | meaning |
| --- | --- |
| `retention_bytes` | delete oldest sealed segments once the log exceeds this size |
| `retention_age` | delete sealed segments whose newest record is older than this |
| `retention_check_interval` | how often the bounds are evaluated (default 60s) |

These properties are worth knowing, because each rules out a class of surprise:

- **Whole segments, from the head only.** Records are never rewritten, which is
  what lets recovery keep trusting "valid bytes end at EOF". A partial segment is
  never trimmed.
- **The active segment is never deleted.** A log therefore retains at least the
  records written since its last roll, and a size cut always leaves at least
  `retention_bytes` of the newest records. When `retention_bytes` is below
  `segment_size_bytes`, the log rolls smaller segments to keep overhead bounded.
- **Age comes from the records, not the filesystem.** `timestamp_micros` on the
  newest record in a segment decides, so restoring or copying a directory does
  not reset the clock. The *newest* record is the one that counts, which is the
  conservative end: a segment survives until everything in it has expired.
- **It runs on its own timer, never on an append.** Retention is bulk file
  deletion; putting it on the publish path would trade a bounded disk for an
  unbounded p999. The timer is a deadline on the runtime's sweeper (see
  [Periodic timers](#periodic-timers)), and each due sweep runs on a task of
  its own, so one slow sweep does not hold back another log's.
- **A power loss mid-sweep leaves a longer log, never a gap.** Segments are
  unlinked oldest first, and the directory is synced after each unlink.
  Without the syncs the device could keep a newer unlink and lose an older one.
  The surviving segments would then have an offset gap, and recovery treats a
  gap as corruption.
- **A log held at its commit offset stops there.** With the hold
  (`DiskLog::hold_retention_at_commit`, set through `LogConfig::retention_hold`)
  a segment holding any offset at or above the log's commit offset is kept,
  whatever the bounds say, and so is everything after it, since records up
  there may not be committed. The same floor applies to compaction's head
  trims. The hold is written to the shard's `replica` file and read back at
  open, before retention starts. A log nobody advances the commit offset on is
  not held.

What a reader sees after a trim is the point of the feature. `read_range` below
`base_offset` returns `StorageError::Trimmed { requested, oldest, .. }`, which the
broker translates to `BrokerError::CursorTooOld`. That distinction between "those
records existed and are gone" and "nothing here yet" is what lets a
resuming subscriber tell a real gap from an empty tail. A trim landing
*mid-replay* surfaces the same way rather than silently ending the history
early. `earliest` means the oldest record still retained, so it keeps working on
a trimmed stream instead of becoming an error.

**Per stream.** A durable stream's `retention` in the control plane
(`max_size_bytes`, `max_age_seconds`) bounds that stream's shard logs. A bound
it leaves unset falls back, one at a time, to the broker's
`FELIX_DURABLE_RETENTION_BYTES` and `FELIX_DURABLE_RETENTION_SECONDS`. The
broker applies it when it registers the stream, before any shard opens, and
again on every update, which reaches logs already open: `DiskLog::set_retention`
swaps the bounds the next sweep uses and starts the timer if it was not
running. The control plane refuses a zero bound, which no log could meet.
A shard that runs on Raft takes the same bounds, but its leader enforces them with a head trim to
where a sweep would start the log, so the records are hidden on every member.
Once the cluster finalizes `raft_stream_purge`, each member then frees the
disk below that floor by purging its Raft log, as below. See
`docs/per-shard-raft.md`, "Retention". `DiskLog::retention_cut` names that
offset without deleting anything.

> `a_retention_cut_names_the_sweeps_base_and_deletes_nothing`

> `a_streams_retention_bounds_its_log_and_updates_in_place`

> `retention_held_at_the_commit_offset_stops_below_it` and
> `a_head_trim_held_at_the_commit_offset_stops_below_it`

An operator can force a pass with `StreamLog::enforce_retention_now` instead of
waiting out the interval.

> `a_power_loss_after_retention_leaves_no_gap`: every crash image built after a
> sweep under `FsyncMode::None` recovers without a gap (Linux only).

## Conditional head trim

`trim_before(stream, before)` lets a client delete a durable stream's history
below an offset, but only if the stream's tail is still the one it expects.
Storage stores trim records, applies their floor, deletes below it and
rebuilds it at open. The broker's call, `Broker::trim_before_at`, puts every
reader on the readable base (see [The broker](#the-broker)), replication
ships the record, and a client sends it as `trim_before` behind the
`stream.trim` grant (see [The call](#the-call)). The Rust, Python,
TypeScript, C and C# clients (`trim_before`) and `felixctl stream trim` send it.

The trim is a log record (`RecordMark::Trim`) that carries the exact `before`
the client asked for and the caller's headers. The broker is to append it
under the same lock and tail check as `publish_if` (see
[A conditional append](#a-conditional-append)), so a trim from a writer whose
expected tail is stale writes nothing and consumes no offset. `before` may be
at most the offset the record lands at. Storage does not check that; the
broker must, under the append lock. A trim with `before` at or below the
current floor writes nothing either, but the tail is checked first: a no-op
from a stale writer is refused like any other trim.

### The floor and what a reader sees

The logical floor is the largest `before` among the trim records below the
log's apply bound: the durable offset, and on a log held at its commit offset
(`DiskLog::hold_retention_at_commit`, the `Quorum` case) the commit offset as
well. A floor from a record that a crash or a truncation could still take
away would hide records nobody asked to hide. A batch that holds a trim is
therefore synced before it is acknowledged under every fsync policy, so its
floor applies by the time the append returns on a log that is not held.

`DiskLog::readable_base` is the higher of the floor and `base_offset`, where
the oldest segment starts. `read_range` below it returns
`StorageError::Trimmed { requested, oldest, trim_headers }`, with `oldest` the
readable base, which the broker turns into `CursorTooOld` as it does for
retention. `trim_headers` holds the headers of the first trim to set the
floor whenever a trim applies, including when a read starts below a base that
has passed the floor. That is how a writer fenced by the tail learns that a
newer writer trimmed past it. `DiskLog::head_trim` returns the same record.
`read_range_with_trims` ignores the floor: replication ships from the
physical base. Readers skip trim records, as they skip generation-start
records. With no trim waiting for the bound, `readable_base` costs two atomic
loads beyond `base_offset`, and a read checks the same two.

Because trims are skipped, a page can be empty below the tail when only trim
records lie between the start and the tail. `read_range` returns a
`ReadPage`, whose `next` is where the next read starts: one past the last
record returned, or for an empty page the tail the read ran to. A caller
paging to the tail carries on from `next` and never spins.

> `a_trim_applies_once_it_is_durable`,
> `a_held_log_applies_a_trim_below_its_commit_offset`,
> `the_first_trim_to_set_the_floor_tags_it`,
> `a_page_of_only_trims_names_where_to_go_on`

### Deleting below the floor

Segment boundaries differ between replicas, so the floor is logical and the
base catches up later. Retention's timer deletes the whole sealed segments
that end below the floor, oldest first with a directory sync after each, as
retention does. The timer starts with the first trim, even on a log with
retention off. Deletion never reaches the trim record that set the floor, so
the floor can always be read back from the log, and on a held log it never
passes the commit offset on disk, so a restart never reads back a commit
offset below the base. The active segment is never deleted. A trim deletes
less than it asks for, never more.

Retention can delete the record that set the floor. The floor then comes
from the trims left, which can be lower, but the base has already passed the
old floor, so nothing below it becomes readable again. Only the headers are
lost. That is one reason a stream that relies on trims to fence stale writers
runs with retention off. Compaction and recovery are unchanged, and a torn
trim record is cut like any other torn record.

> `deletion_stops_below_the_floor`,
> `deletion_never_reaches_the_record_that_set_the_floor`,
> `a_held_log_deletes_only_below_the_saved_commit_offset`

A Raft log (`LogConfig::raft_log`) applies a trim's floor only once the trim
record is below its commit offset, since an entry above it may still be cut
by a later leader. Its retention sweep deletes no segment below a floor,
because only openraft's purge may move a Raft log's start. That purge is
what frees the disk: on the same retention timer (or a 60-second reclaim
timer when `retention_check_interval` is 0, which leaves retention itself off)
every member seals an active segment of at least 1 MiB once the offset-rule
marker is in place and the floor covers every record in it, writes a snapshot
at the last entry ending at or below the floor (including zero-offset trim
and group entries sitting at the floor), stores the floor in force and its
headers to `raft-floor` before recording `raft-purged` or dropping segments,
and purges its log up to that point once the cluster finalizes
`raft_stream_purge`. Until then the records stay on disk, unreadable. A
small `retention_bytes` still weighs sealed segments only and does not empty
an active segment; a stream holding atomic commits refuses trims. A leader
purges no further than the match of a member that still answers; a member
that is down is not waited for, and installs the snapshot when it is back.
See `docs/per-shard-raft.md`, "Head trims" and "Purging below the floor".

openraft makes the purge call on the member's Raft core, which also sends
its heartbeats, so the purge waits on no fsync it does not need. It writes
the purged id, synced, and returns; the segments below it are unlinked
behind it. A crash part way leaves segments whose records are not
entries; the open ignores them and the next purge removes them. An unlink
that fails stops the log, since its segment is already off the log's list
and a later reset would leave it beside the new base. A close waits for a
removal already under way and stops any that has not started. Once the
close returns, nothing unlinks a segment in that directory, which a
reopen, a copy or a restore may own by then. The next purge removes what
a stopped removal left. Two kinds of purge
still wait for every queued flush first, under the log's flush lock: one
that empties the log (at or past its last entry, as after a snapshot
install), since it drops the records those flushes wait on, and any purge
on a log that hides purges past its stored snapshot, which removes its
segments inline. A read that started before a purge starts
again above the new first index, so it never returns a purged entry whose
segment is still on disk.

> `crates/server/felix-storage/src/raft_log/tests/crash_points.rs`,
> `a_cut_at_each_step_of_a_purges_removal_leaves_the_log_after_its_id`,
> `a_failed_unlink_behind_a_purge_stops_the_log_before_a_reset`;
> `crates/server/felix-storage/src/raft_log/frame_store/tests.rs`,
> `nothing_reaches_the_directory_after_a_close`;
> `crates/server/felix-storage/src/raft_log/tests/purge.rs`,
> `a_read_over_a_purge_whose_removal_is_held_returns_nothing_purged`;
> `crates/server/felix-replication/src/raft/tests/core_stall.rs`,
> `a_leader_core_keeps_answering_while_a_purge_waits_on_a_slow_flush`

> `crates/server/felix-storage/src/raft_log/tests.rs`,
> `a_trim_entry_applies_once_it_is_committed`;
> `crates/server/felix-storage/src/raft_log/tests/purge.rs`,
> `a_trim_entry_deletes_no_segment`;
> `services/felix-broker-service/src/shards/raft/tests/purge.rs`,
> `a_leader_keeps_the_log_a_lagging_member_needs` and
> `a_leader_purges_past_a_member_that_stopped_answering`

### The `head` file

The floor is derived, like the indexes. Each trim record the log holds is one
entry `(record offset, floor, headers)`, kept in memory. The `head` file
saves an open from reading the sealed segments for them. Every log writes it
at each roll, as of the new segment's base, after the
retired segment is sealed, like the producer snapshot, and not flushed (format
in `docs/storage-format.md`).

At open, the file is used only if its checksum holds, it is not from past the
tail, and every entry at or above the base names the trim record the log
holds at that offset. Entries below the base were deleted with their records.
The trims after the file's offset come from the sealed segments in
between, read header by header, and from recovery's scan of the active
segment. Without a usable file the open reads every segment the same way
and saves a fresh file. A truncation forgets the entries it cuts and removes
the file durably before anything is written past the cut, and a reset
forgets every entry.

A crash recovers a floor the model allows: one set by trims that survived and
are below the apply bound. A trim not yet synced is cut if torn, and its
floor goes with it. A crash part way through deletion leaves a longer log
with the same floor, since the record that set it was never a candidate.

> `the_floor_is_rebuilt_whatever_the_head_file_holds`,
> `a_file_from_an_earlier_roll_is_read_on_from`,
> `a_truncation_below_a_trim_drops_its_floor`,
> `a_crash_part_way_through_deletion_keeps_the_floor`,
> `a_crash_before_a_trim_is_synced_leaves_no_floor_or_its_floor`

> `a_power_loss_during_deletion_below_the_floor_keeps_the_floor`,
> `a_power_loss_during_a_roll_keeps_the_floor` and
> `a_power_loss_before_a_trim_is_synced_leaves_no_floor_or_its_floor` (Linux
> only)

### The broker

`Broker::trim_before_at(handle, before, expected, headers)` writes the trim
record as a conditional publish is written: the record takes its offset and
its place in the commit order under the append lock, only if it lands at
`expected`, then waits for durability, then reaches the replay ring in its
turn. A refusal is `OffsetMismatch` with the tail, and writes nothing.

- **The tail first.** The tail is checked before anything else, so a trim at
  or below the floor is answered as a no-op, with nothing written, only when
  its tail is current.
- **Never past its own record.** `before` may be at most `expected`, the
  offset the record can only land at, so checking it there is checking it
  under the lock (`TrimPastTail`).
- **Not on a commit stream.** A stream holding an atomic commit refuses the
  trim (`TrimOnCommitStream`), since a commit's state lives in its record.
  The broker reads the log below `expected` once for commit records, from
  where its last scan stopped, and the trim then lands only at `expected`.
  A commit being appended refuses trims until its outcome is known, with an
  error that can be retried (`TrimBehindCommit`), and one refused for its
  `expected_offset` leaves them allowed. A truncation forgets
  where the scan stopped, so the next one starts over. The rules are in
  `docs/per-shard-raft.md`, "Atomic commits".
- **Answered once the ring has it.** A trim on a `Quorum` stream is held from
  the ring until the committed mark passes it, as a publish is, and the call
  returns only after that. A no-op waits for the mark to reach `expected`.
  On a log held at its commit offset the broker then moves the commit offset
  past the record, so the log's floor applies by the time the trim is
  answered. On a `Leader` stream an acknowledged trim can be lost at a
  failover like any record there.
- **Only once the node allows it.** A follower that predates trim records
  would stop replicating at one, so trims are refused with
  `HeadTrimNotEnabled`, writing nothing, until startup says either that the
  broker runs alone (no `FELIX_NODE_ID`) or that it is a cluster member, in
  which case it trims only while its fleet has finalized `head_trim`
  (`Broker::allow_head_trims_when`). The default refuses. The gate is a fact
  of the process, not of the shard's route, which is empty at startup and
  changes as followers are added. How a Raft shard enforces retention is in
  `docs/per-shard-raft.md`, "Retention".
- **The waits are bounded.** The committed mark and the ring are waited on
  for 30 seconds; after that the trim answers `TrimTimedOut`, and may still
  land.
- **A trim whose caller stopped waiting may have landed.** A retry with the
  same `expected` is then refused as `OffsetMismatch` on a log where the trim
  record took an offset. On a Raft shard past the offset-rule marker it took
  none, and the retry finds its floor in force and writes nothing.

When the record reaches the ring, the ring drops every entry below the floor
under its lock, so no resume is served below it from memory once the trim is
answered, and the next publish reports the record's offset as skipped. A
resume, from a cursor or an offset, also checks the readable base after it
registers, so the ring is never the only check. Every
reader starts at `StreamLog::readable_base` rather than the oldest segment:
`subscribe_from`, `read_range`, `read_durable`, earliest, hydration of the
ring at startup, offset lookups by time, state view rebuilds, group cursors,
and the Kafka listener's fetch, `ListOffsets` earliest and `log_start_offset`.
A read below the floor is
`CursorTooOld` carrying the setting trim's headers in `trim_headers`.

A consumer group whose cursor is below the readable base moves to it on its
next poll, and a trim record past the cursor is settled as a skip, like a
generation-start record. A Kafka consumer never receives a trim record:
fetches below the floor are `OFFSET_OUT_OF_RANGE`, and one caught up to a
trim at the end of the log is moved past it with an empty batch. Readers
paging through the log carry on from `ReadPage::next`, so a page holding
only trims neither ends the read nor spins.

> `a_read_below_the_floor_is_too_old_and_names_the_trim`,
> `the_ring_drops_what_the_trim_hides`,
> `a_no_op_trim_is_refused_when_its_tail_is_stale`,
> `a_floor_past_the_trim_record_is_refused`,
> `a_commit_stream_refuses_a_trim`,
> `a_commit_off_its_offset_does_not_stop_a_trim`,
> `a_trim_racing_a_publish_lands_in_one_order`,
> `a_quorum_trim_is_answered_once_the_ring_has_it`,
> `a_resume_below_the_floor_is_refused_before_the_ring_drops`,
> `a_quorum_no_op_trim_waits_for_the_mark`,
> `a_trim_is_refused_until_the_node_allows_it`,
> `a_trim_follows_the_fleet_gate`,
> `a_no_op_trim_times_out_waiting_for_the_mark`,
> `a_commit_replicated_below_an_old_scan_refuses_a_trim`,
> `a_restart_with_trims_at_the_tail_refills_the_ring`,
> `a_group_below_a_trim_resumes_at_its_floor`,
> `a_trim_is_a_floor_and_never_a_record`

### The call

On the wire the call is `trim_before`, with the shard, `before`, the
expected tail and the caller's headers, sent only to a broker that advertised
`FEATURE_HEAD_TRIM` (see `docs/protocol.md`, "TrimBefore"). It goes to the
shard's leader and is not forwarded. The
answer is `trim_ok` with where the record landed and the new floor, or
`publish_refused` with `offset_mismatch` and the tail, as for `publish_if`.
Each other refusal has a code of its own: `feature_not_enabled` before the
fleet finalizes `head_trim`, `stream_has_commits` (retryable only while a
commit is in flight, with reason `commit_in_flight`), `invalid_request` with a
reason for a floor past the record or a stream with no log, and
`unacknowledged` with `trim_timed_out` when the waits run out. The cursor
error a reader gets below the floor carries `trim_headers`, sent only to a
client that offered `FEATURE_HEAD_TRIM`, so a reader that predates trims
sees the same frame as before.

A trim needs `stream.trim` on the stream, which `stream.manage` also grants.
A publisher or reader cannot trim. The control plane leaves `stream.trim` out
of broker tokens until the fleet has finalized `head_trim`, because a broker
that predates the action refuses a token naming it (see `docs/auth.md`,
"Head trims").

A trim record goes into the log's segment like any other record. A cluster
writes one only once the fleet has finalized `head_trim`. A lone broker trims
from the start, so its data directory could later join a fleet that has not
finalized it. So before its first trim writes anything
the broker records a `head-trimmed` marker in the data directory
(`run_state::record_head_trimmed`), synced with the directory, and a trim
whose marker cannot be written is refused with nothing written. A broker
whose directory holds the marker checks each registration's answer: if the
fleet has not finalized `head_trim` it deregisters and stops with an error
that says so. It reads one file, not every log.

> `a_trim_hides_history_and_a_stale_one_is_refused`,
> `a_viewer_or_publisher_cannot_trim`,
> `refusals_are_coded`,
> `the_first_trim_marks_the_directory_before_it_writes`,
> `a_trimmed_directory_refuses_a_fleet_without_head_trim`,
> `a_trimmed_directory_joins_a_fleet_with_head_trim`,
> `stream_trim_is_minted_only_once_head_trim_is_finalized`

## Cache and counter compaction

The cache (`LogCache`) and the counters (`CounterStore`) are projections of
their own logs, and those logs collect superseded records: an overwritten key,
a deleted one, a counter's folded deltas. Compaction reclaims them. It runs on a
background task, never on a write, and follows the same rules as everything
else here: records are never rewritten, and the index is derived.

A pass starts when a write leaves the log more than four times its live bytes
(and past a floor: 1 MiB for a cache, 64 KiB for counters). One pass runs per
shard at a time. It:

1. **Seals the active segment.** Its base becomes the *cut*: every record below
   it is now in a sealed segment. The roll is the background rollover, so its
   flushes are off the append path.
2. **Copies the live records below the cut to the tail**, in batches of 64. A
   cache copy is an ordinary put of the same value and expiry; a counter copy
   is a checkpoint of the current sum. Each batch is staged under the shard lock
   like a write (claim offsets, reserve a commit turn), committed outside it,
   and applied in commit order. The shard lock is held only for staging; the
   reads of the old values and the flush are outside it.
3. **Flushes the log**, whatever the fsync mode, so every copy is on the device.
4. **Deletes the sealed segments below the cut**, oldest first, syncing the
   directory after each unlink.
5. **Writes the key index** (caches only) to `keys.idx` in the shard
   directory, through a flushed temporary and a rename, so the next open
   replays only the records past it instead of the whole log. The file and the
   checks an open makes before trusting it are in
   [storage-format.md](storage-format.md#keysidx-a-caches-key-index).

Writers keep going throughout. A cache key with a write staged but not yet
applied is not copied: the copy would land after that write and bring the old
value back on replay, and the write itself lands above the cut anyway. A pass
that finds live records still below the cut after three rounds leaves the
segments alone and lets the next pass trim them.

**Crash safety.** A copy restates a value the log already holds, so a crash
after any number of copies replays to the same cache or sums. Nothing is
deleted until every live record has a copy above the cut and that copy has been
flushed. A crash partway through the deletes leaves a longer log, not a broken
one: the unlinks are synced one at a time, oldest first, so a power loss can
only bring back segments at the head of the chain, never leave a gap in it.
A crash before the key index is renamed leaves the previous one, which covers
less than the trimmed log begins at and is ignored, so the open replays the
whole log. Recovery needs nothing compaction-specific.

**Offsets never rewind.** Copies are appended at the tail, so an offset names
the same record for the life of the shard, and replication ships copies like
any other record. After a pass the log's base is the cut; a reader below it
gets `StorageError::Trimmed`, exactly as after retention.

**The I/O budget.** Each store's passes share one pacer:
`FELIX_STORAGE_COMPACTION_BYTES_PER_SEC` (default 64 MiB/s, `0` for unlimited).
A cache copy costs twice its record's payload, one read and one write. The
budget bounds how hard compaction can lean on the device; it does not delay a
write, because a write never waits for compaction.

**Shutdown.** `LogCache::shutdown` and `CounterStore::shutdown` stop every
pass at its next step, including one waiting on the budget, and wait for them
before flushing. A pass cut short leaves only redundant copies, which the next
pass after a restart reclaims. Closing a shard stops its pass the same way.

> `writes_do_not_wait_on_a_slow_compaction` and
> `adds_do_not_wait_on_a_slow_compaction`: a held pass delays no write.
> `a_crash_mid_compaction_replays_to_the_same_cache`,
> `a_crash_mid_compaction_keeps_every_sum` and
> `a_crash_mid_trim_leaves_a_longer_log`: a crash anywhere in a pass recovers.
> `a_power_loss_anywhere_in_a_pass_keeps_every_live_value`: the same under a
> simulated power loss, with `FsyncMode::None` (Linux only).
> `a_key_with_a_write_in_flight_is_not_copied`: a copy never undoes a write.
> `shutdown_abandons_a_held_compaction`: shutdown does not wait on the budget.
> `compaction_leaves_a_snapshot_a_restart_replays_past`: a restart starts from
> the key index and still sees the puts and deletes after it.
> `a_snapshot_written_but_not_renamed_is_not_used`,
> `a_snapshot_ahead_of_its_log_is_ignored`,
> `a_snapshot_behind_a_trimmed_log_is_ignored`, `a_corrupt_snapshot_is_ignored`
> and `a_snapshot_of_a_log_cut_and_rewritten_is_ignored`: a key index that does
> not match its log costs a full replay, never a wrong read.

**Upgrading from 0.6.0-preview or earlier.** Older builds compacted by
writing the live set into a sibling `<shard>.compacting` directory, renaming
the shard directory to `<shard>.retired`, renaming the compacted one into its
place, and deleting `<shard>.retired`. Each rename was followed by a sync of the
parent directory. A shard can therefore be found stopped anywhere in that
sequence. Opening a cache or counter shard settles it first, the same way the
old code did:

- If the shard directory is missing and `<shard>.retired` is present, the crash
  fell between the renames. `<shard>.retired` is the whole pre-compaction log,
  so it is renamed back. The compaction is lost and nothing else is.
- If the shard directory is present, any `<shard>.compacting` was never
  swapped in and any `<shard>.retired` was already replaced, so both are
  deleted.

Current builds never create either directory.

> `a_shard_left_mid_swap_by_an_older_build_opens_whole` and
> `a_shard_left_mid_swap_by_an_older_build_keeps_every_sum` run a port of the
> old swap, stop it after each step, and reopen.

## Tiered storage: offload

Offload is the first part of tiered storage
([#172](https://github.com/GetFelix/felix/issues/172)). The design for the rest
(a shared tier recorded through Raft, and cold reads) is in
[`tiered-storage-design.md`](tiered-storage-design.md). Offload copies sealed
segments to an object store, and it makes retention wait for a copy before it
deletes a segment.

**No broker runs it.** It is part of the record log, and every shard a broker
serves keeps its log as Raft frames, which cannot offload yet
([#2285](https://github.com/GetFelix/felix/issues/2285)). A broker with
`FELIX_DURABLE_OFFLOAD_DIR` set refuses to start
(`an_offload_directory_is_refused`), since it would copy nothing and retention
would delete the only copy. The rest of this section describes the library,
where `LogConfig::offload` turns it on for stream logs. Cache, counter and
consumer group logs never offload. The only backend so far is a directory,
through the `object_store` crate's local filesystem backend.

A pass runs on the retention timer (`FELIX_DURABLE_RETENTION_INTERVAL_SECONDS`),
before retention, and the timer runs whenever offload is on, with or without a
retention bound. For each sealed segment that has no recorded copy, oldest
first, the pass:

1. uploads the segment's bytes to
   `<node id>/<shard directory name>/<base offset>-<segment id>.segment`
   under the offload directory, computing their CRC-32 as it reads them;
2. fsyncs the object and the directories above it, then reads it back and
   checks its size and CRC-32;
3. adds an entry to the shard's `offload.manifest` and fsyncs it (see
   `docs/storage-format.md`).

Retention then picks segments as it always has, and deletes only the leading
run of them that the manifest records. A segment with no copy stays, and so
does every segment after it. With no retention bound nothing is deleted and the
offload directory holds a second copy. Reads below the local head still return
`Trimmed`: nothing reads the copies yet.

**Key layout.** Keys start with the node id so that brokers can share one
offload directory. Replicas of a shard have the same shard directory name and
the same segment ids and offsets on every broker, so without it two replicas
would write to the same key and one could replace a copy the other had
recorded. The node id is `FELIX_NODE_ID` when it is set. A broker without one
generates an id the first time it offloads and keeps it in `node-id` under
`FELIX_DURABLE_STORAGE_DIR`, so it survives restarts. A node id must be
letters, digits, `-`, `_` and `.`, not starting with `.`; any other value fails
startup. The manifest records each copy's full key, so a node id that changes
(the file is lost, or `FELIX_NODE_ID` is set later) only puts later copies
under the new id. Copies made by 0.6.0-preview.3, which had no node id in the
key, stay where they are and their manifest entries still name them.

**Crash safety.** A segment's local file is unlinked only after its copy is
verified and the manifest entry recording it is on disk. A crash after the
upload and before the manifest leaves the local segment and an unrecorded
object, which the next pass replaces. A crash after the manifest and before the
unlink leaves both, and the next pass unlinks it. A crash after the unlink
leaves the recorded copy. So every record is in the local log or in a recorded,
verified copy, at every point. A recorded copy is never rewritten: only
segments without a recorded copy are uploaded.

**When the archive is down.** Opening a log does not touch the offload
directory; the first pass creates and opens it. So a missing mount, a
read-only one or a full one never stops a stream log from opening or taking
publishes. A pass that cannot open the directory or write a copy fails, adds
to `felix_storage_offload_failures_total` and is tried again on the next tick.
A failed sync is the exception: it stops offloading to that archive until the
broker restarts (see "The same rule beside the logs" under "Recovery").
The broker logs `offload pass failed` at the first failure and then at most
every 30 seconds, backing off to every 15 minutes, with the shard, the
directory and the number of failed passes. When a pass succeeds again it logs
`offload is copying again`.

Retention does not give up on a copy. While passes keep failing, a segment
past the retention bound with no recorded copy stays on local disk, however
long that lasts, because deleting it would lose records nothing else holds. So
an archive outage turns into local disk growth at the publish rate.
`felix_storage_offload_held_bytes` says how much retention is keeping for that
reason, `felix_storage_offload_failing_logs` how many logs are failing, and
with each failure report the broker logs at error level `retention is keeping
segments past their bound until offload can copy them`. Fix the archive (mount
it, make it writable, free space on it) before the local disk fills; deletion
resumes on the first pass after it is back. If the disk fills first, writes to
it are refused as with any full disk (`felix_storage_full_total`); opening the
log without `LogConfig::offload` lets retention delete without a copy, which
gives up the copies of those segments.

**Recovery.** The manifest is authoritative, like `replica`: a manifest that
does not decode fails the open. A gap in the local chain is still corruption,
with one exception. If the manifest covers the gap and records a copy of every
local segment below it, recovery deletes those segments and the log opens with
its base at the end of the gap. Every record below that base has a verified
copy.

**Truncation and reset.** A truncation drops the manifest entries holding
offsets at or after the cut, and a reset drops them all. The manifest is
written before the log is cut, so an entry never outlives the records it
describes. The objects stay in the store, unrecorded.

**Deleting a stream** deletes its copies too, before its local directories
go (see [Deleting a stream](#deleting-a-stream)).

**Cost.** A pass reads each segment twice, once to upload it and once to verify
the copy, in 8 MiB chunks, so its memory does not grow with segment size. The
manifest is rewritten whole for every copy it records.

> `brokers_sharing_an_archive_do_not_overwrite_each_others_copies`: two
> replicas of one shard copy to one directory without touching each other's
> copies.
> `retention_with_offload_deletes_only_recorded_segments`,
> `a_copy_that_fails_verification_is_not_recorded_and_its_segment_stays`:
> retention waits for a verified copy.
> `a_crash_after_the_upload_and_before_the_manifest_keeps_the_segment`,
> `a_crash_after_the_manifest_and_before_the_unlink_keeps_both` and
> `a_crash_after_the_unlink_leaves_a_recorded_copy`: a crash at each step
> loses nothing, and a pass afterwards finishes the job.
> `a_power_loss_at_any_offload_step_loses_nothing`: the same under a simulated
> power loss (Linux only).
> `recovery_accepts_a_head_gap_the_manifest_covers` and
> `recovery_still_refuses_a_gap_the_manifest_does_not_cover`.
> `truncation_forgets_the_copies_it_cuts_into`.
> `an_unreachable_archive_does_not_fail_the_open_or_publishes`,
> `retention_keeps_and_reports_segments_while_the_archive_is_down_then_resumes`
> and `a_read_only_archive_does_not_fail_the_open_and_nothing_is_deleted`: an
> archive outage costs local disk and nothing else.

Still to come: a cold read path (ranged reads of a copy, using its index),
a bound on a local cold cache, cloud backends, and tail latency numbers for
cold reads. The manifest records each copy's oldest and newest record
timestamps, so a time lookup can narrow to one copy before it reads any.

The log was already shaped for this:

- **Sealed segments are immutable and self-describing.** Once sealed, a segment
  is fsynced, trimmed to exactly its contents, and never written again, so it is
  safe to copy while the log keeps running.
- **Reads already route per segment.** A read is planned as a list of spans,
  one per segment, under a single shared budget. A cold copy can be another
  kind of span; nothing above it needs to change: not `read_range`, the
  trimmed-offset error, or the byte and record bounds.
- **`StorageError::Trimmed` already distinguishes "gone" from "not yet".** A
  reader asking for an offset that has left local storage gets a distinct,
  actionable error rather than an empty range, which is the signal a cold
  read will hang off.
