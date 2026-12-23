# Raft entries as record batches: design

Status: built. Steps 1 to 10 shipped (#3359), and format v9 is frozen. The
notes below record what each step did. Of step 3, the log of
frame segments and the entry-to-frame mapping are built
(`raft_log::frame_log`, `raft_log::entry_frame`), and the frame log takes a
re-form epoch's start past its base. `RaftLog` runs over a storage trait
(`raft_log::store`) with two stores, the record log and a frame store
(`raft_log::frame_store`) that has its own group commit, vote and commit
id. Every stream and cache group opens on the frame store; only the control
plane's metadata log stays on the record log (#3567). Of step 5, a
leader's floor report carries its next offset and the control plane keeps
the highest one (`raft_floor.next_offset`, metadata level 60). From
metadata level 62 that holds for a shard that started on Raft as well as for
one that switched. Below 62 a shard that started on Raft keeps no floor, so its re-form
plans record no lost range and a loss reads as skipped by re-form.
`raft-reserved` and `raft-epoch` are at version 2 with their offsets, and a
re-form records its base's first offset and lost range end (metadata level
61). A copy starts a re-formed epoch at the first offset its base records,
and once the fleet finalizes `raft_reform_offsets` a control-plane re-form
takes that offset from the offset bounds (see "The fleet gate for offset
bounds"). The re-form survey reports each copy's next offset and the
offset after each probed entry, so the plan reads the base's and each
copy's next offset from the log. A leader's propose task caps the offset
rate with the token bucket below. Groups of one and abandons still start
their offsets at the first index.

Step 6's wire is built: the `u8 skip_reason` in the 0.8 event batch layout
and `skipped_reason` on group records, surfaced by every client. The broker
reports a run that overlaps a re-form's gap (the frame log's
`[base next offset, epoch first offset)`) as skipped by re-form, and every
other run as removed. A run inside the epoch's lost range,
`[base next offset, lost_end)` with `lost_end` read from the copy's
`raft-epoch`, is lost in re-form instead (`FrameLog::reform_skip`), and the
broker logs the first such run once per log. A run that holds both a removal and a re-form gap carries the more
serious reason; the split across two batches described below is not built. A cache
watch change carries `skipped_before` and `skipped_reason` too, reserved for a
future skip and sent only to a client that offered `0x0800`. The broker never
passes over a hole in a cache watch today (a resume below what a member kept, a
re-form gap, a trim or a snapshot install ends in a resnapshot or
`cache_watch_lagged`), so the count is 0 and neither is sent.
Step 7 is built: once the fleet finalizes `raft_batch_entries` (metadata
level 63, after `raft_snapshot_offsets` and `raft_reform_offsets`) a stream
shard's leader proposes a plain, conditional or idempotent publish of
several records as one entry, a data frame of those records on disk, and
dedupe holds the batch whole. Apply takes both shapes whatever the gate
says. A batch of one and a Kafka producer's records (each a batch of one)
still go as an entry per record. Once the feature is finalized the control
plane blocks a re-form plan that cannot use offset bounds.
Step 8 is built: no build writes a piece. Before the fleet finalizes
`raft_batch_entries` a plain publish of several records is still an entry
per record, and a conditional or idempotent one of several is refused with
nothing written. A log or snapshot that holds a piece is refused when the open or a read reaches it (see
"Logs that hold pieces"). `FelixRaftCond` stays, without its piece
configurations (see "The TLA models").
Step 9 is built: once the fleet finalizes `raft_cache_batch_entries` (which
needs `raft_batch_entries`) the cache writes a shard's leader drains
together go as one entry, and write `p` takes the entry's base offset plus
`p`, applied or refused. Cache shards never took the offset-rule marker, so
their versions were still entry indexes until this step. A blank or
membership entry in a cache log takes one offset, as it always did, so logs
and snapshots from before the step read the same. A cache snapshot whose
end is not one past its index carries the end (snapshot version 3).
`FelixRaftCache` models entries of several writes (`VersionNamesItsWrite`,
`AppliesWholeEntries`). It does not model the split between an entry's index
and its offset, so the rule that a snapshot carries its end only when it is
not index + 1 is checked by the code's tests alone.

Cache packing has its own fleet feature because a build with step 7 but not
step 9 can already finalize `raft_batch_entries`, and it refuses a packed
cache entry, which would hold its copies at that entry and lose the shard's
quorum. A broker reports `raft_cache_batch_entries` only if it applies
packed cache entries. Every new cluster finalizes it right after
`raft_batch_entries`; a stream shard's batching stays on the older feature.
Until it is finalized each cache write is an entry. Once it is finalized, no
broker may be downgraded to a build that does not report it. A cache
snapshot is written as version 3 only when the log holds such an entry, so
it follows from the feature and no other path reads it.
Tracks
[#3359](https://github.com/GetFelix/felix/issues/3359). Building starts once
#3351, #3353 and #3329 are on main, and everything that changes bytes on disk
lands before format v9 freezes (see "Format v9 freeze" below).

Decided: in 0.8 a Raft entry is a record batch, with the base offset and the
record count in the batch header. A record's offset and its entry's Raft index
become separate numbers. Entries that hold no record take no offset, and a
batch commits or is cut as a unit.

## What the code did before

The code as it stood at `7c5f53d`, before step 2. Everything in this section
is what the change removed.

`felix_storage::raft_log` stores one record per openraft entry, and the
record's offset is the entry's index (`raft_log.rs` module doc,
`codec::entry_from_record`). A publish of `n` records is `n` entries
(`felix-replication` `raft/propose.rs`, the `commands` built per record).
The issue's four costs hold, with these corrections and additions:

- **Not every batch is rebuilt after a cut.** `RecordMark::Piece` marks the
  records of an idempotent producer's batch and `CondPiece` those of a
  conditional batch. A plain batch, with no producer and no expected
  offset, carries neither. A leader change that commits a prefix of it
  leaves that prefix readable as data while the publisher gets an unknown
  outcome. The issue understates the first cost.
- **One more kind of entry takes an offset.** A conditional publish that
  lands at the wrong index is stored as a blank (`EntryCodec::blank_at`),
  and so is every piece of a cut conditional batch. Both are counted in
  `skipped_before` with blanks, membership, trims and group writes.
- **Cache shards share the problem.** A cache write's version is the index
  of its entry (`raft/cache/state.rs`), and a cache watch resumes from an
  index. Blanks and membership changes take versions too.
- **The offset floor is an index.** The control plane's `offset_floor` is
  the highest committed index a leader reported, and a re-form pads its base
  up to it: the epoch's first frame starts a segment past that base, and
  the copy's `raft-epoch` file records the jump (`docs/storage-format.md`,
  "A Raft log of frames").
- **Sharing a group needs more than this.** Separating index and offset is
  needed for several streams to share a group (#3365), but not enough: the
  batch would also have to name its stream, and each stream keep its own
  next offset. This design reserves the stream id in the frame header and
  does not decide the rest of #3365.
- **Two docs are stale.** `docs/storage-format.md` says nothing writes a
  conditional piece and the client read paths do not resolve one, and
  `RecordMark::Membership` says nothing writes one. `propose.rs` writes
  conditional pieces for any conditional batch of more than one record,
  `StreamLog::read_log_from` (`felix-broker` `durable.rs`) resolves them, and the Raft codec writes
  membership records. All three go away with this change.

## The entry

An entry is one batch. Its header names what it is, the generation of its
leader (its term plus one, as now), and the offsets it holds:

| Kind | Count | Notes |
| --- | --- | --- |
| data | 1 or more | a publish; an idempotent one also carries producer id and first sequence |
| commit | 1 | an atomic commit record, as now |
| cache | 1 or more | a cache shard's writes; see "Cache shards" |
| blank | 0 | a new leader's no-op |
| membership | 0 | payload is the engine's |
| trim | 0 | carries the floor, an offset |
| group | 0 | a consumer group's write |
| refused | 0 | a conditional batch that did not land at its expected offset |

`base_offset` is the offset of the batch's first record. For an entry with
count 0 it is the next offset, so a reader can find it but it holds none.

**Every member derives the base offset.** Entry `i` starts where entry `i-1`
ends: `base(i) = base(i-1) + count(i-1)`. By log matching, two members that
agree on entry `i-1` agree on `base(i)`, so it needs no extra agreement. The
leader stamps it in its own append, as `blank_at` decides at the final index
today. A follower computes it and refuses an append whose stamped value
differs; that is a bug, never a guess. Two places set a start that is not
derived: a snapshot carries the next offset after its last entry, and a new
re-form epoch carries the next offset of its base (see "Re-form" below).

**Every member decides a conditional batch from its own derived base.**
The entry carries the batch and its `expected` offset. Each member, leader
and follower alike, compares `expected` with the base offset it derived for
the entry and stores either the batch or a refused entry. A follower does
not take the outcome from the leader's stamp; it checks the stamp against
its own decision, and a disagreement is an error. The decision depends only
on the entry and the log before it, so every member reaches the same one.
The whole batch lands or none of it does, so the publisher hears one answer.

**A batch is at most one append.** The cap is `MAX_APPEND_BYTES`
(32 MiB) less framing, as for one record now. A larger publish is refused
with `TooLarge` before it takes an index. A batch is also at most 2^21
records, the offset bucket's capacity, and one with more is refused with
`TooManyRecords` (see "The restore time line moves to offsets"). Splitting it into several entries
would bring back the cuts this design removes. The cap is decided for 0.8;
seek cost inside a large frame and the replication delay a large entry puts
on small ones are measured later and may lower it.

## On disk

The segment's unit becomes the batch frame. It replaces the v9 record frame
on a Raft log; nothing else writes v9 once the hybrid is gone.

| Field | Size | Notes |
| --- | --- | --- |
| `frame_len` | 4 | bytes after this field; the kind in the top bits, as now |
| `index` | 8 | the Raft index |
| `generation` | 8 | term plus one |
| `base_offset` | 8 | |
| `count` | 4 | records in the frame |
| `stream` | 4 | the stream the offsets belong to; reserved, see below |
| `kind_tag` | 0 to 24 | producer id and first sequence, a trim floor, or a conditional's expected offset for the refused kind |
| `header_crc` | 4 | over the fields above |
| `checksum` | 4 | over the header and every record |
| records | n | `count` records, each a short header (length, timestamp, the publisher and key/headers bits) and its body |

**The stream id is reserved now** so a group shared by several streams
(#3365) needs no second format change. In a group of one stream, which is
every group in 0.8, it is always 0, and an entry with count 0 also carries
0. A reader refuses a frame with any other value until shared groups exist,
since it would otherwise read another stream's offsets as its own. The
field is covered by `header_crc`.

What this keeps and what it changes:

- **Recovery works in frames.** A torn tail is a frame cut short and is
  dropped whole, which is what Raft expects of an entry. Interior corruption
  stays fatal. Records are never rewritten.
- **The step to the next frame is from the header alone**, so the index
  rebuild still costs per frame, not per byte. Records inside a frame are
  stepped by their own lengths without decoding payloads.
- **The sparse index holds both numbers**: `(index, base_offset,
  position)`. Both rise along the file, so one index answers a Raft read by
  index and a client read by offset. It is still derived and rebuilt from
  the segment when missing or short.
- **The segment header** keeps `base_offset` and adds the first index. Gap
  segments go: a re-form's jump in offsets is the epoch's first entry
  starting past the previous end, which the frame already says.
- **Bits 31 and 30 and the conditional piece code** are no longer written.
  `RecordMark::Piece`, `CondPiece` and `Continues` leave the Raft path.

**Built as.** The frame is part of format v9, not a new version: a frame
segment is a v9 segment with flag bit 1 set, which every record-only reader
refuses. Its header is 36 bytes and adds `first_index`. A record inside a
frame is a 20-byte header (length and flags, key-and-headers length, its
position in the frame, timestamp) and its body, so the smallest record is 20
bytes as the burst bound assumes. A frame that holds no record carries one
opaque body (membership's payload, a group write). The scan checks that the
index rises by one and the base offset never falls below the previous
frame's end; whether the base is the derived one is the adapter's check.
The layout is in `docs/storage-format.md`, "Batch frames".

### What recovery can do to a batch

A crash or power cut mid-append leaves a prefix of the last frame, or zeros
from a sector boundary to the end of the file. Either way the scan finds a
frame cut short (fewer bytes left than the smallest frame, or a verified
header whose length runs past the end of the file) or a zero-filled tail,
and it drops that frame whole with everything after it. A header cut short
by what its unverified kind bits ask for could be a whole frame with a
rotted kind, so it is repaired only with `repair_checksum_tail`. A frame is kept only when all of it is present and
both checksums hold, so recovery never keeps part of a batch, whatever the
ack level or fsync mode.

It never loses an acknowledged batch that reached the disk. Under `OnCommit`
an entry counts toward a commit only after the fsync that covers its last
byte, so a synced frame cannot be a torn tail; if one is damaged later, that
is rot, and the open fails unless the frame is the file's last and the
operator set `repair_checksum_tail`. Damage past the durable mark is repaired,
since nothing there was reported synced. Under relaxed fsync (a Quorum copy
on `Periodic`) a copy counts an entry before its fsync, so a power cut can
take an acknowledged frame from that copy. The scan drops it whole; the
other copies hold it, and `raft-reserved` keeps its offsets from being given
out again (`ReservedCovers`, `FelixRaftReform`).

It never renumbers. Recovery only cuts the file at a frame boundary and
never rewrites bytes before it, and every kept frame carries its own index
and base offset. The next entry after a cut takes the dropped entry's index,
which is Raft replacing an entry this copy never made durable; its base
offset is derived from the last kept frame, as for any append.

The storage rules hold as before. Frames are never rewritten. A torn tail
is repaired and interior corruption is fatal. The frame index is derived:
it is not loaded for another segment, its entries are dropped if out of
order or past the last whole frame, a read checks the frame at an entry
before starting there, and a scan rebuilds it. Preallocation reserves blocks without
changing the file size, so valid frames still end at EOF.

## Offsets and indexes

| Operation | Before | Now |
| --- | --- | --- |
| Raft read, append, truncate, purge | by index | by index, unchanged |
| client read, subscribe, seek to `o` | by offset = index | sparse index to the frame holding `o`, then from `o` inside it |
| read bound | first offset of an undecided conditional batch, else one past the last applied index | one past the last offset of the last applied entry |
| publish answer | the batch's first index | the batch's base offset, from the leader's append |
| trim floor, retention | offset = index | an offset; a sealed segment is deleted once its last offset is below the floor |
| snapshot | last log id | last log id and next offset |
| `raft-marks`, vouch rule | last log id | unchanged: both are about log ids |
| control plane floor | `offset_floor` is an index | `offset_floor` is the highest committed next offset; the exact log id stays an index and its report adds the entry's next offset |
| `raft-reserved` | the highest index a copy may count as flushed | that index and the highest next offset, both synced before a count |
| re-form and restore start | one index from every bound below | a first index and a first offset, each from its own bounds |
| backup point | a committed offset | a committed offset, always at a frame end |

A subscriber that starts inside a batch gets the rest of it. Fanout keeps one
`DeliveryEnvelope` per committed batch; a late subscriber that starts inside
one gets a slice of it, encoded separately.

**Re-form and restore start in both numbers.** The base is still chosen by
log id, as `FelixRaftReform` checks. Today one first index is the maximum of
several bounds (`raft_copy/vouch.rs`, `first_index`), and while an offset is
an index each bound also stands in for an offset. Once an entry holds many
records that stops being true: a relaxed copy can count an entry of 1000
records before its fsync, a power cut takes it, and a bound kept in indexes
would pad by one where 1000 offsets were handed out. So every bound gets an
offset form, and the epoch starts at a first index and a first offset, each
the maximum of its own column:

| Bound | First index from | First offset from |
| --- | --- | --- |
| the base | the base's next index | the base's next offset |
| control plane floor | the reported log id's index plus one | `offset_floor`, and the reported entry's next offset |
| `raft-reserved` | reserved index plus one | reserved next offset |
| carried trim floor | the trim entry's index plus one | the trim's floor |
| any copy's end (`held`) | the copy's next index | the copy's next offset |
| earlier epochs | each base's first index | each base's first offset |
| restore time line | the index line | the offset line (below) |

`raft-reserved` keeps its job in offsets: a raise covers the entry that
needs it plus `STEP` offsets past its end, so a single large entry never
outruns its own reservation, and the file gains the offset (a new version).
The rotation carries both. The epoch record, the `raft-epoch` file and the
bases the control plane keeps gain the first offset and the end of the lost
range (see "What goes away").

**The earlier epochs bound stays, for kept copies too (#3423).** A copy
that started an epoch reserved through its first index and first offset,
and a rotation carries that reservation. So while the re-form that closes
an epoch reads one such copy, the reservations already reach the epoch's
start and the bound adds nothing. It is needed when every copy that started
the epoch is declared dead and the re-form reads only copies from before
it. In the model: a broker is declared dead in epoch 0, the leader commits
a record, the group re-forms on the other two, the dead broker returns with
its epoch-0 copy, both copies of epoch 1 are declared dead, and a re-form
reads only the returned copy. Without the bound epoch 2 starts at that
copy's reservation, below the record epoch 1's base served
(`FelixRaftReformBatchKeptEarlierAllDeadNoEarlier.cfg` violates
`StartAboveEarlier` at depth 14). With the bound it passes
(`...KeptEarlierAllDead.cfg`), and with one copy that started epoch 1
still read it passes without the bound (`...KeptEarlierOneDeadNoEarlier.cfg`).

These configs cover three brokers with kept copies and batch entries of one
or two records: one write in epoch 0, at most one broker declared dead
there, before any election, a return, one rotation and further deaths in
epoch 1, which elects nobody, and a search that stops at depth 22 and at
the second re-form. They leave out a second write, a power cut and an
epoch-0 death after the election. The broader
`FelixRaftReformBatchKept{TwoReforms,OldKept}` configs and their NoEarlier
twins stay unregistered: none finished in six hours.

**The fleet gate for offset bounds.** An epoch's first offset is only
safe below its first index if every member of the group starts the epoch
there. A broker that predates it derives the start from the first index
(the gap padding), and one on an older binary may drop the base's offsets
and write a version 1 `raft-epoch`. Its members would then disagree on
every offset of the epoch, and `BasesDiffer` would not notice, because it
matches bases by log id. Metadata level 61 covers only the control plane's
members.

The gate is the fleet feature `raft_reform_offsets`. A broker reports it
once it starts an epoch at its base's recorded first offset and reports its
reservations' offsets in the survey. It is in the 0.8 baseline, so the
control plane refuses a broker that lacks it, and finalizing it needs level
61, so a finalized fleet has both. Until it is finalized:

- a re-form plan sets its first offset to its first index, which every
  broker derives by itself, so the old padding still decides;
- the control plane refuses to write a base whose first offset differs
  from its first index (`OffsetsNotFinalized`). It reads the gate from its
  own replicated state in the same apply as the write, so every member
  decides alike;
- an abandon records its offsets only when every member is at level 61,
  and its first offset is its first index (the time line) either way.

Finalizing skips brokers that are down, and one of them can still be
running an older build. If its network comes back it can answer a survey
and start the epoch from its first index. A broker rolled back after
finalizing is in the same spot: registration refuses it, but a refused
registration leaves its old node record, feature included, and it still
answers surveys. So each survey answer lists the features of the build
that sent it, and a plan uses the offset bounds only when every broker it
asks, the placed ones not declared dead, answered with the feature. An
answer without the list, from a build that predates it, counts as lacking
it. Otherwise the plan keeps the first index. The post-stop compare reads
the stop answers the same way: if a broker was rolled back between the
survey and the stop, the plan either starts at the first index or differs
from the one applied, and then nothing is written.

Once it is finalized and every asked broker answered with it, the plan takes the
highest of the offset column below, and the write checks that the first
offset reaches the floor's next offset and every earlier epoch's first
offset. The survey reports the base's next offset and each copy's next
offset: a copy's report carries the offset after its last entry
(`next_offset`) and after each probed entry (`ends`), read from the frames
or, for the purged id, from `raft-purged`. A broker that predates them
leaves them out, and the plan reads the index after the entry instead,
an upper bound while an entry holds at most one record. An upper bound
is enough for a first offset and not for a restore, which holds the base
to its backup point by the offset after its last entry: a restore plan
whose source copy does not report that offset is blocked. A
group of one re-formed by its broker, and a standalone broker, cannot tell
from `raft_reform_offsets`, a baseline feature, whether the control plane
finalized it. A clustered one plans in offsets once its fleet finalized
`raft_batch_entries`, which needs it. Otherwise the plan keeps the first
offset at the first index unless an offset bound from the copy is higher,
which only a copy that held batch entries has; the epoch then starts above
it.

`FelixRaftReform` checks this rule with the offset switch on (`OffsetsGate`,
the `FelixRaftReformMarkerKept` configurations): the gap takes no offset,
the epoch can start below where the padding would put it, and no offset is
given out twice. Without the reservations among the bounds, TLC finds one
that is. The model has no trims and no restore, so the carried trim floor
and the restore line are not among its bounds; `FelixRaftRestoreRepeated`
checks the line in offsets.

The gap padding that remains (`gap_end_offset`) only applies to a base
that records no first offset, so a base written before level 61 still
opens.

Three places outside `vouch.rs` folded the two numbers into one. The
abandon bound now adds the floor's next offset and earlier first offsets
when it records offsets. The alone-cluster plan carries the floor's next
offset beside its index floor. The planned floor stays an index check, and
the write holds the first offset to the floor's next offset itself. The
three were `offset_floor` and `request`'s planned floor in
`felix-broker-service` `shards/raft/alone_cluster.rs`, and the abandon bound
(`floor.index.max(floor.offset_floor)`) in `felix-controlplane-service`
`model/shard/raft_reform/abandon.rs`.

**The restore time line moves to offsets.** It rests on a shard giving out
at most 2^13 offsets per millisecond (`docs/per-shard-raft.md`, "Re-forming
a group", the restore time line). With one record per entry, the entry rate
bounds that. With batch entries it does not: one 32 MiB entry of 20-byte
records is about 1.6 million offsets, some 200 ms of the allowance at once.
The line and its gap checks (`restore_line_clears`, `LineBehind`) are
restated in offsets, and the rate is enforced instead of assumed:

- **A token bucket per shard, at propose.** It fills at 2^13 offsets per
  millisecond on a monotonic clock, up to a capacity of 2^21 offsets
  (256 ms of the allowance). That is the smallest power of two above one
  maximum entry, so a full bucket takes the largest batch without debt, and
  it keeps `B` below 2^22. A drain of publishes takes its record count. It
  goes once the bucket is positive and holds all of it past the debt
  allowance `DEBT` (2^12, the most records one drain of several batches
  holds), so it leaves the bucket at most `DEBT` short. A batch that is
  large but within the cap is never refused for its size: it waits for the
  bucket to cover it. The code is `felix-replication`
  `raft/offset_bucket.rs`.
- **No proposal holds more records than the bucket.** Empty records cost
  the wire 4 bytes each, so one 16 MiB frame can carry about 4.19 million
  of them, twice the capacity. A take that large would leave the bucket
  far deeper in debt than a new leader pays back. So a batch of more than
  2^21 records (`MAX_BATCH_RECORDS`) is refused with `TooManyRecords`
  before it is queued (`within_records` in `raft/propose.rs`), and the
  publish worker stops merging publishes into one proposal at the same
  count. The client gets `invalid_request` (`fatal`) and nothing is
  written. That makes the model's `MaxBatch - Debt <= Capacity` a fact of
  the code.
- **Only at propose, never in the log append.** Blanks, membership changes,
  trims, group writes and the commits that ride on heartbeats take no
  offsets and never wait on the bucket, so the cap cannot stall a leader's
  own entries or an election.
- **The burst.** Over any span of `t` ms a shard gives out at most
  `2^13 * t` offsets plus a burst `B`: the bucket's capacity (2^21), the
  debt allowance (2^12) and, for each relaxed re-form in the span, up to
  `STEP` (2^20, `raft_log/reserved.rs`) offsets it skips between the last
  counted entry and the reservation it starts from. The bound used below
  takes one largest entry's worth (32 MiB over the smallest record frame,
  20 bytes: 1,677,721) in place of the allowance, so with no re-form `B` is
  at most 3,774,873 offsets, under 2^22.
- **A new leader's bucket starts in debt by `DEBT`.** A take may leave the
  bucket that far short, and a new leader cannot know how much its
  predecessor owed. Starting at minus `DEBT` means it pays back the most
  that can be owed before it proposes, so a leader change, a power cut or a
  restore adds nothing to `B`. An empty bucket would forgive the debt and
  add it at every leader change
  (`FelixRaftRestoreRepeatedBatchStartsEmpty.cfg`). The allowance is small
  on purpose: a debt of one largest entry would hold every new leader's
  first publish back about 205 ms. `FelixRaftRestoreRepeated`'s `Debt`
  checks the smaller allowance (`...BatchSkewBucketDebt.cfg`), and
  `...DebtUnchecked.cfg`, which lets a large entry go on any positive
  bucket, breaks `BucketFloor`.
- **What absorbs the burst is the restore spacing, not the gap.** Each
  restored epoch starts at the line plus its gap, so between two restores
  with the same gap it cancels. The per-restore check does the work: a
  restore must start `2^32 + (2^40 - gap)` above every earlier epoch's
  first index (`docs/per-shard-raft.md`, the restore time line). Say the
  earlier epoch was planned on a clock `D` ahead and this plan comes `E`
  later in true time. The earlier epoch gives out at most `R/2 * E + B`
  past its first index, with `R = 2^14` the line's slope, and this one
  starts `R * (E - D)` above it, so no offset is reused while
  `E > 2D + 2B/R`. The check holds `E` to at least `D + 2^18` ms, which
  covers that for `D` up to `2^18 - 2B/R` ms: the skew tolerance drops by
  `2B/R`, under 512 ms with no re-form and 128 ms more for each relaxed
  re-form inside `E`. Control-plane clocks must agree within
  `2^18 - 512` ms, about 4 min 21.6 s, instead of `2^18` ms.
  `FelixRaftRestoreRepeatedBatchSkew.cfg` checks the bound and
  `...SkewShort.cfg` and `...SkewStep.cfg` break it. `...SkewBucket.cfg`
  checks it with a bucket of twice the largest entry, and
  `...SkewBucketShort.cfg` breaks it with a spacing that leaves the bucket
  out.
- **The gap still has to hold a burst.** Every offset given out at time
  `t` is below `R * t + gap` plus what skew added only while `B` is below
  the gap. `felixctl reform`'s `MIN_OFFSET_GAP` (2^32) is far above it; a
  gap accepted below 2^22 with `--accept-short-gap` is not, and the doc for
  that flag says so.

The index line stays for indexes, whose rate the entry count still bounds.

## What goes away

On the Raft path: `Piece`, `CondPiece` and the `Continues` refusal;
`log::conditional` (`resolve`, `read_range`, `read_bound`); `OpenBatch` and
`Holds::Piece` in `raft/commit.rs`; the "send the rest" path for an
idempotent batch (`NOT_THE_REST`, `position`) and the producer table's cut
batches; and gap segments. The quiet runs, the `Skips` table and `SkipClaim`
stay (below). The Kafka empty batch that moves a consumer
past a trailing run of offsets with no record stays (`felix-kafka`
`records.rs`, used from `api/fetch.rs`): internal entries no longer cause
such a run, but a re-form jump or a trim at the end of a page still does.

**Logs that hold pieces.** A log written before the fleet finalized
`raft_batch_entries` can hold piece entries: every 0.8 preview before step
7 wrote a conditional or idempotent batch of several records that way.
Step 8 deletes their apply path, so no member may ever apply one again.
Decided: such a log is refused when the open or a read reaches a piece.

- **On disk.** Code 9 stays known to the scan only so it can refuse it. A
  frame whose header verifies and names code 9 fails the open with an error
  that names the piece and what to do. It is never repaired as a torn tail,
  past the durable mark or with `repair_checksum_tail` included, since
  dropping it would cut a committed entry from one copy. A piece in the tail
  or active segment fails the open. One inside a sealed segment with a valid
  index is not decoded at open and fails the first read that reaches it, by
  entry index or by offset. Neither is ever skipped. A header that does not
  verify is damage and follows the usual rules.
- **On the wire.** A peer's append that carries a piece (tags 4 and 10) is
  refused when it is decoded, so a member never stores one as a plain
  record. The tags are retired and never reused.
- **In snapshots.** Producer state that holds a cut batch (one written in
  part as pieces) is refused when it is read, from a local file or an
  installed snapshot.

A member either refuses and stops, or never reaches a piece: a copy whose
purge passed a whole piece batch opens and serves, and whether a producer
snapshot survived or a sealed segment's index is intact also decides it. None
applies anything in a piece's place, so members can lose availability but
never hold different state. The operator path is the alpha
one: the cluster, or the shard's copies, start again on empty directories.
A log that only ever held plain publishes, single records and batch entries
opens as before.

Keeping a decoder and apply for old pieces was the other option. It would
keep `OpenBatch`, the cut-batch reads and the producer table's cuts alive
for logs no 0.8 release writes, which is most of what this step deletes.

**The quiet runs and `Skips` stay.** A frame before a log's offset-rule
marker takes an offset even when it holds no record, every log starts
before its marker, and a record can be proposed before the marker applies.
So a run of such offsets can sit just below a record, and `skipped_before`
still has to count it from the apply. Only the piece parts of the count go.
The table becomes dead only once every log starts switched, which is a
format change of its own.

**`skipped_before` stays, with a different job.** It no longer counts
entries, because no entry that holds no record takes an offset. It counts
offsets the broker settled without delivering, for one of three reasons:

- **removed**: retention or a trim deleted them before the reader got
  there, which is what a group record's count already covers.
- **lost in re-form**: offsets in `[base next offset, offset_floor)`. The
  control plane saw them committed, and the re-form's base does not hold
  them, so acknowledged records there were lost (a documented loss,
  `docs/per-shard-raft.md`, "Re-forming a group").
- **skipped by re-form**: the rest of the jump, from `offset_floor` (or the
  base's next offset, if higher) to the epoch's first offset. These are the
  padding bounds: reservations, a copy's end, earlier epochs, the time line.
  No one saw them committed. Some may have held a record a relaxed copy
  counted before a power cut took it, so a reader must not read them as
  empty either; the reason says only that the broker cannot tell.

A reader is never left to take a re-form jump for a drop it caused itself,
nor for a hole that was always empty. The broker knows the split from the
epoch's start: the first offset and the end of the lost range are stored
with it, and the first entry of the epoch reads them. Every other skipped
run is a removal. A batch whose skipped run holds more than one reason is
split, so each batch names one. How the reason reaches a client is under "Wire and client
impact".

## Batch atomicity under a leader change

A batch is one entry, so Raft commits it whole or truncates it whole. No
member's log, and no reader, ever holds part of one. The publisher of an
entry lost in a leader change still gets an unknown outcome, as now. An
idempotent re-send is checked against whole batches: the producer table
holds the batch or does not, so the re-send is refused or written once.
Kafka's per-record sequences map to a first sequence and a count.

## Consumer groups and cache shards

**Groups.** Group writes become count-0 entries, folded in index order as
now. Acknowledged offsets in them are stream offsets and do not change. The
group record's `skipped_before` keeps counting retention holes and stops
counting blanks.

**Cache shards.** Once `raft_cache_batch_entries` is finalized, the writes
a leader drains together become one entry with one record per write, and a
write's version is `base_offset + position`. A packed entry carries no
written token. After a leader change its writes answer NOT_LEADING or
ELECTING ("may still be written") even if the entry later commits, and a
retry is deduplicated by request id. A packed write is answered at its
apply, so its timeout covers the whole wait: a leader without a majority
that is never deposed answers it timed out. Until then each write is an entry. Every write takes
its offset whether it applies or is refused, because the offset is set at
the append and apply decides later (decided). A watch already treats its offsets as
sparse (`docs/protocol.md`, cache watches), so a refused write looks like any
other change it does not match. A blank or membership entry still takes one
offset: cache shards never take the offset-rule marker, so offset and index
agree in every log written before batching, and a snapshot carries its end
only once they differ. A blank's offset is a gap like a refused write's.

## The TLA models

Each code PR changes its models in the same PR. Step 1's changes to
`FelixRaft`, `FelixRaftReform` and `FelixRaftRestoreRepeated` are described in
`docs/formal/README.md` ("Batch entries: an offset apart from its index").

| Model | Change |
| --- | --- |
| `FelixRaft` | Entries carry a count; a member's offsets are the union of `[base, base + count)` over its committed entries. `OffsetsDense` drops `skipped` |
| `FelixRaftBatch` | Most of it models pieces, cuts and finishing a cut batch. Shrinks to whole-batch dedupe, and its cut knobs go |
| `FelixRaftCond` | Not retired: `FelixRaft` does not model conditionals, and the precondition checks back live code. Its piece configurations go, and an `ASSUME` keeps any batch of more than one record a whole entry (`CondWhole`) |
| `FelixRaftIdempotent` | Dedupe per batch, not per piece |
| `FelixRaftReform` | The floor is an offset; the epoch starts at a first index and a first offset, each the maximum of its own bounds; entries hold several records; relaxed fsync, so a power cut takes an entry counted before its fsync; `raft-reserved` in offsets |
| `FelixRaftPlacement` | `OffsetNeverReused` restated in offsets |
| `FelixRaftCache` | Version is the write's offset; a blank takes one offset; entries hold several writes |
| `FelixRaftGroups`, `FelixHeadTrim`, `FelixRaftStreamPurge` | Trim floor in offsets, purge in indexes, and a purge never removes a batch at or above the floor |
| `FelixRaftReads`, `FelixRaftWritten` | Read bound and written answer in offsets |
| `FelixRaftRestore` | A restore point is a frame end |
| `FelixRaftRestoreRepeated` | The time line and its gap checks in offsets, the leader's offset rate cap, relaxed-fsync loss and `raft-reserved` in offsets |

The invariants, restated:

- **OffsetNeverReused**: no offset is ever given out with two records, in
  one epoch or across epochs. An offset names entry `e` and position `p`
  with `base(e) <= o < base(e) + count(e)`; two members, or two epochs, that
  deliver `o` deliver the same record.
- **AckedSurvive**: every record of an acknowledged batch is on the disks of
  a quorum, and in the log of every later leader, unless it is a documented
  re-form loss. An acknowledged offset is below every later epoch's first
  offset.
- **BatchWhole** (new): no committed log and no read holds a proper prefix of
  a proposed batch. This replaces `WholeBatchesOnly` and `ReadsStable`.
- **OffsetsDense**: a reader's next offset is the last one plus one, plus
  `skipped_before`. Within an epoch the count is only ever a removal; at an
  epoch's first entry it may be a re-form loss, and the reason says which.
- **LossReported** (new, `FelixRaftReform`): every offset in
  `[base next offset, offset_floor)` is delivered to a reader as a
  lost-in-re-form count, every other offset the re-form skips as a
  skipped-by-re-form count, and none as nothing.
- **ReservedCovers** (new, `FelixRaftReform`, `FelixRaftRestoreRepeated`):
  every offset a copy counted toward a commit is below a synced reservation,
  so no re-form or restore gives it out again.

## Wire and client impact

Offsets are still `u64`. Within an epoch, consecutive records have
consecutive offsets across batches, and a consumer never sees a gap left by
an internal entry. A Kafka consumer sees dense offsets as Kafka itself gives.
Publish answers keep their fields. Cache versions are still unique and
growing, and clients already treat them as opaque. What changes is that
several writes can share one entry, so a version is the entry's base offset
plus the write's place, not the entry's index.

The one wire addition is the skip reason. It is part of the 0.8 baseline
feature set (#3362), not a negotiated feature: 0.8 starts fresh with no 0.7
peer to stay compatible with, so every 0.8 client and broker speaks it and
there is no bit to offer and no path for a client without it.

- **Event batches.** The 0.8 layout of a batch with `skipped_before`
  (`0x0800`) has a `u8 skip_reason` after it: 0 removed, 1 lost in re-form,
  2 skipped by re-form.
  A count that would hold both kinds of run is split across two batches,
  so one batch carries one reason.
- **Group records.** A `skipped_reason` field (`"removed"`,
  `"lost_in_reform"` or `"skipped_by_reform"`) beside `skipped_before`, sent whenever the count is
  not 0.
- **Cache watches** get the same field on their change frames.
- **The clients** (Rust, and the others in `clients/`) surface the reason
  on the delivered batch and in their gap handling, so an application can
  tell "the broker lost these" from "retention removed these".

`docs/protocol.md` ("Event batch offsets", the group record, cache watches)
changes with the wire step. The reason is also logged and counted on the
broker when a re-form loss is first delivered.

The broker-to-broker messages in `felix-replication` (`raft/wire.rs`) change:
an append carries batches. 0.8 starts fresh and does not upgrade from 0.7, so
no mixed-version group exists to negotiate with.

## Pull request sequence

Two rules fix the order. First, every quantity a reader or publisher
compares with an offset (read bound, publish answer, a conditional's
`expected`, cache versions and watch offsets, trim and retention floors)
moves from index to offset in the same step that lets an offset differ from
its index. Before that step every entry takes at least one offset, so the
two stay equal. Second, the re-form and restore bounds move to offsets before
any entry holds more than one record. Until then an offset is never above
its index, so index bounds still cover offsets.

| After step | Offset of an entry | Read bound, publish answer, `expected`, cache versions, floors | Re-form and restore bounds | Records per entry |
| --- | --- | --- | --- | --- |
| 1, 2 | equals its index | index (= offset) | index | 1 |
| 3 | equals its index: a count-0 entry still advances the offset by one | offset-typed calls, equal to the index | index | 1 |
| 4 | at or below its index: count-0 entries take none; a new epoch's first offset is its first index | offset | index, with gap padding | 1 |
| 5, 6 | at or below its index | offset | offset | 1 |
| 7 on | unrelated to its index | offset | offset | 1 or more |

1. **Models** (#3413, #3454). `FelixRaft`, `FelixRaftReform` and `FelixRaftRestoreRepeated`
   with batch entries, the offset map, relaxed-fsync loss, reservations in
   offsets, the propose-time rate cap, `BatchWhole`, `LossReported` and
   `ReservedCovers`, run in Actions.
2. **Storage frame** (#3521). The batch frame in the segment writer, scan,
   recovery, reader and sparse index, used only by Raft logs; unit tests for
   a torn frame and for reads that start inside one. `docs/storage-format.md`.
3. **Adapter** (#3546, #3556, #3557, #3576). `raft_log` stores an entry as a frame, derives and checks
   the base offset, puts the next offset in snapshots, and serves reads by
   offset. Every entry advances the offset by `max(count, 1)`, so offsets
   still equal indexes and behaviour does not change. Every consumer of a
   position (read bound, publish answer, a conditional's comparison, cache
   versions and watch offsets, trim and retention floors, delivery) moves
   to offset-typed calls here, while offset and index are still equal, so
   the next step changes values and not call sites. Decided: the Raft path
   writes `Opens` of more than one record, `Piece` and `CondPiece` until
   step 7, so the frame gains a temporary piece kind that holds one record
   and its place in the batch, and step 8 deletes it. A plain frame per
   piece would be unsafe: a reader could see part of a conditional batch,
   and an idempotent batch's dedupe would change after a prefix commit.
   The steps cannot be reordered, and v9 freezes only after step 9, so
   the kind never reaches a frozen format.
   Step 3 lands as four PRs. 3a is the frame log and the entry mapping.
   3b(i) puts `RaftLog` over a storage backend, with a frame backend, and
   brings step 5's gap rule forward: a re-form epoch's first entry starts a
   frame segment past its base, accepted only at an epoch start named from
   `raft-epoch`, with no header flag. 3b(ii) moves the copy machinery
   (`raft_copy`, `transfer.rs`) to frames. 3b(iii) opens every Raft group
   kind (stream and cache) on frames, moves the broker read path,
   retention, `felix-log-tool` and the position consumers, and deletes the
   record backend and gap segments for Raft logs. Only 3b(iii) changes what
   serves.
4. **Offsets leave indexes** (#3678 and #3685 for the plumbing, #3736
   through #3768 for the change, #3810 for reads, syncs and cuts past the
   marker). Planned as one PR, never split; it landed as a sequence that
   kept every comparison on one side of the switch: count-0 entries stop
   taking offsets, every member decides a conditional from its own derived
   base, and the models swap (`FelixRaftReads`, `FelixRaftWritten`,
   `FelixRaftCache`, `FelixRaftGroups`, `FelixHeadTrim`,
   `FelixRaftStreamPurge`). Splitting it would leave a main where some
   consumer compares an index with an offset. A new epoch's first offset is
   its first index, and the re-form's gap padding stays, until step 5: with
   index bounds and offsets at or below indexes, starting the offset at the
   first index is what keeps an epoch above every offset given out before
   (otherwise a base at index 100 with next offset 95, cut by a relaxed
   crash after acknowledging 95 to 99, re-formed at index 105 by
   `raft-reserved`, would derive offset 95 again). What readers see changes
   here: the `skipped_before` counts and their tests, the Kafka trailing-run
   test, and the `docs/protocol.md` and `docs/storage-format.md` text on
   skipped offsets.
   Decided: the fixes that change no value land first, while every entry
   still takes one offset. The commit table counts offsets entry by entry
   instead of deriving them from the index, every wait on the apply is
   keyed by offset, and a conditional is decided at the entry's base
   offset. The switch itself follows in its own PR.
5. **Re-form and restore in offsets** (#3812, #3815, #3816, #3819). Every bound in "Re-form and restore
   start in both numbers": `raft_copy/vouch.rs`, `raft-reserved` in
   offsets, the epoch's first offset and lost range, the restore time line
   in offsets, and the propose-time token bucket. The control plane floor:
   `model/shard/raft_floor.rs` (`offset_floor.max(report.index)`) keeps an
   offset from the report's next offset, and the broker's copy of it
   (`shards/watch.rs`, `RaftFloor`) gains the field. The folded bounds split
   in `shards/raft/alone_cluster.rs` (`offset_floor`, `request`) and
   `raft_reform/abandon.rs`. Gap segments are already gone from Raft logs
   (step 3). Needs a metadata level.
6. **Skip reasons on the wire** (#3813, #3820, #3824). `skip_reason` in the 0.8 event batch layout
   and `skipped_reason` on group records and cache watches, as baseline
   (#3362), the client changes and `docs/protocol.md`. Lands with step 5.
7. **Propose batches** (#3826). A publish is one entry; idempotent dedupe per
   batch.
   `FelixRaftBatch`, `FelixRaftIdempotent`. Needs steps 5 and 6 on main.
8. **Delete the piece machinery** (#3853) listed in "What goes away", the piece
   frame kind with it, and the piece configurations of `FelixRaftCond`,
   `FelixRaftBatch` and `FelixRaftIdempotent`. A log that holds a piece is
   refused (see "Logs that hold pieces").
9. **Cache shards batch writes per entry** (#3864). Built, behind
   `raft_cache_batch_entries`. Cache shards never took
   the offset-rule marker, so this step is where their versions stop being
   entry indexes.
10. **Docs and status**: built. `docs/protocol.md`, `docs/storage-format.md`,
   `docs/durable-storage.md`, `docs/per-shard-raft.md`, the fleet feature
   pages and the docs-site status tables say what shipped, and
   `docs/storage-format.md` records that format v9 is frozen.

Steps 2 to 8 are the large ones and each needs its own adversarial review.
Step 4 is the one where a missed index-to-offset conversion exposes
uncommitted offsets, so its review checks every comparison against a
committed position. The perf check (RF 3 cells, instructions per message)
runs on step 7, where the change in openraft entries per record shows.

## Format v9 freeze

Every step through 9 landed before v9 froze. It is frozen now (step 10). Steps 2, 3 and 5 change bytes
on disk: the frame (with the reserved stream id), the snapshot's next offset,
`raft-reserved`, the `raft-epoch` file and the control plane's floor and
bases. Step 8 removes the piece codes, so the frozen format carries no dead
frame or record codes: frame code 9 is known only to refuse a frame that uses
it, and the record format's piece bits are unknown flags. Producer snapshot
v5, `producers.forgotten` and the stream snapshot keep tables and `pieces`
fields that are always empty, kept so a file with cut state is refused
(`HoldsCut`) rather than silently rebuilt. Steps 4, 7 and 9 add no new fields but change what stored values mean:
whether a count-0 entry takes an offset, how many records a frame holds, and
cache versions in snapshots. A log written before them would read
differently after, which a frozen format cannot allow.

## Risks

- **This touches append, recovery, reads and replication at once**, late in
  0.8. The model goes first, and each step is reviewed on its own.
- **A base offset that two members derive differently reuses offsets.** The
  follower's check catches a disagreement at append. The two places that set
  a start, snapshot install and epoch start, are where a bug would hide, and
  both are modelled.
- **A read that seeks inside a large batch reads the whole frame** to verify
  its checksum, up to 32 MiB. If that shows in seek latency, a lower batch
  cap or per-record checksums inside the frame are the fixes.
- **One checksum covers a batch.** A bad byte in one record fails the whole
  frame; interior corruption is fatal either way.
- **Large entries can delay small ones** behind them in replication. Pacing
  is by bytes already; check it still bounds the delay.
- **Throughput and IPM move.** Fewer openraft entries should help;
  `scripts/perf/ipm-baseline.toml` took a new baseline with step 7 (#3826),
  justified by the RF 3 runs.

## Decisions

Decided on #3359:

1. A cache write refused at apply keeps its offset ("Cache shards").
2. An offset jump from a re-form loss is reported through `skipped_before`
   with a lost-in-re-form reason, never left for a reader to take as a
   silent drop ("What goes away", "Wire and client impact"). The reason is
   0.8 baseline wire, not negotiated (#3362).
3. The batch cap stays at 32 MiB, the append limit. Seek cost and
   replication delay are measured later.
4. The frame reserves a stream id before the v9 freeze, 0 in a group of
   one stream ("On disk").
