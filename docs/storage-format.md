# Felix Durable Segment Format (v9)

This document defines the on-disk representation of a durable Felix stream. It is
the source of truth for anyone reading, writing, repairing, or replicating
segment files, and it is intentionally independent of `felix-wire`: network
framing is allowed to change shape for latency reasons, while bytes already on
disk must stay readable by every later build.

Implementation: [`crates/server/felix-storage/src/segment/format.rs`](../crates/server/felix-storage/src/segment/format.rs).
The two must move together: a change to one without the other is a bug.

## Goals

- **Versioned.** A reader that does not understand a file says so instead of
  guessing.
- **Self-validating.** Every record carries a checksum over its own header and
  payload, so bit rot and torn writes are detected on read, not inferred.
- **Skippable.** The next record's position is derivable without decoding the
  current one's payload, which is what makes index rebuilds and recovery scans
  cheap.
- **Bounded.** No length read from disk is used to size an allocation before it
  has been range-checked.

## Conventions

- All integers are **big-endian**, matching `felix-wire`.
- Offsets are **logical**: a `u64` that is stable for the life of a record and
  independent of where it lands in a file.
- A *segment* is one file of records. A *shard* is a directory of segments plus
  their indexes.

### Magic numbers

Both file kinds start with a four-byte ASCII magic sharing the prefix `FLS`
(**F**e**L**ix **S**egment), with the last byte naming the kind:

| Magic | ASCII | Expands to | File |
| --- | --- | --- | --- |
| `0x464C5347` | `FLSG` | Felix Se**g**ment | segment data (`*.log`) |
| `0x464C5349` | `FLSI` | Felix Segment **I**ndex | sparse offset index (`*.index`) |

The small state files have magics of their own, listed with each file below.
The storage id's is `0x464C4944` (`FLID`), chosen apart from `FLSI`, and the
run state's `0x464C524E` (`FLRN`), apart from the replica state's `FLRS`.
The control-plane view's is `0x464C4356` (`FLCV`), and the known-generations
file's `0x464C4B47` (`FLKG`).

They are deliberately distinct from `felix-wire`'s frame magic `0x464C5831`
(`FLX1`): storage bytes and network bytes are separate formats with separate
versioning, and a file that turned up on a socket, or a frame that turned up in
a segment, should be rejected on its first four bytes rather than misparsed.

## Directory layout

```text
<root>/
  storage-id                                 ← this data directory's identity
  run-state                                  ← whether the last run stopped cleanly
  registration                               ← the node incarnation of the last registration
  controlplane.view                          ← what the control plane last said about this node's shards
  record-generations                         ← a log here may hold a v9 segment
  replaced-storage                           ← the node was once registered under another storage id
  lost-copy                                  ← whether this directory ever replaced a copy the node lost
  rotated-ids                                ← ids a crash rotated away while every ballot was kept
  relaxed-crash-id                           ← the id a relaxed crash or a restore gave the directory, and the ids they rotated away
  restore-pending                            ← a restore tool is rotating the id; no start runs while it is there
  last-rotation                              ← the id the last rotation gave the directory, the one before, and the registration then
  minted-id                                  ← an id a start wrote new, and the registration that bound it
  registered-at                              ← the node record's registration time, beside the incarnation
  copy-trust                                 ← which copies a leader vouched for since the id last rotated
  copy-trust-kept                            ← a release that keeps copy-trust ran here
  raft-marks-before-<id>                     ← the Raft marks a relaxed crash set aside under the id it rotated away
  run-token                                  ← this run's token, which the run witness outside the directory names
  node-id                                    ← the id offloaded keys start with, when offload is on without FELIX_NODE_ID
  acme_default_orders_0-0d3aed4b998d2798/     ← one directory per stream shard
    00000000000000000000.log                 ← segment data
    00000000000000000000.index               ← sparse offset index
    00000000000000000000.gen                 ← a sealed v9 segment's known generations
    00000000000000000001.log
    00000000000000000001.index
    epochs                                   ← where each generation began
    rewind-pending                           ← a reset or truncation a crash cut short, finished at the next open
    replica                                  ← accepted generation and commit offset, once replicated
    ballot                                   ← the leader that generation was accepted from
    replica-set                              ← the replicas this one counts, and the set it is leaving
    engine                                   ← only in a Raft shard's directory: which engine writes it
    raft-purged                              ← a Raft log's last purged id
    raft-base-adopted                        ← empty; a pulled re-form base Raft is not shown until its gap snapshot installs
    raft-reserved                            ← a Raft copy's reserved index, once it took one
    raft-reserved-carried                    ← empty; a rotation carried raft-reserved in
    raft-epoch                               ← a Raft copy's group epoch, once a re-form started one
    rotated-by                               ← only in a kept directory: why the rotation moved it aside
    raft-stopped                             ← the group epoch a re-form stopped the copy in
    raft-reform-alone                        ← a standalone group's own re-form plan
    raft-snapshot                            ← a Raft group's snapshot
    durable.mark                             ← how far the active segment was synced
    poisoned                                 ← only after a failed fsync: the mark as of the failure
    producers                                ← producer snapshot, when any producer wrote here
    head                                     ← trim records' head entries, once the log holds a v7 segment
    offload.manifest                         ← segments copied to the object store, once offload has run
    keys.idx                                 ← a cache shard's key index, once compaction has run
  acme_default_orders_0-0d3aed4b998d2798-0006411a0ccf2e40/
                                             ← the same shard of a stream with incarnation 0x6411a0ccf2e40
  .deleted/                                  ← directories of deleted streams, waiting to be removed
  .kept/
    acme_default_orders_0-0d3aed4b998d2798.00000000000000a1
                                             ← a Raft shard directory a copy rotation moved aside, by copy id
  .streams/
    acme_default_orders-5c1b0e2fd3a4b7c8      ← which incarnation of a stream this broker holds
    .floors                                   ← deleted floors from catalog tombstones
```

The directory name is a readable rendering of the `ShardKey` plus an FNV-1a hash
of the exact key. The readable part is lossy (anything outside `[A-Za-z0-9-]`
becomes `_`, and components are truncated), so the hash is what guarantees
uniqueness. Dots are excluded deliberately: with no dots in the name, a
component like `..` is not merely escaped but unrepresentable.

A stream created once the fleet finalized `stream_incarnations` has an
incarnation, a number the control plane gives each creation of a name and that
only increases for the name. Its shard directories end in `-` and the
incarnation as 16 hex digits, so a stream deleted and created again under the
same name never opens the old one's directories. A stream from before the
finalize is incarnation 0 and keeps the name above. The same naming applies
under `groups/` and `dead-letters/`, which belong to a stream shard. A cache
created once the fleet finalized `cache_incarnations` has one too, and its
shard directories under `caches/` and `counters/` are named the same way; a
cache from before keeps incarnation 0 and its directory names. The cache
store's root has its own `.streams/` (markers, `.floors`, `.incarnations`, in
the formats below, one marker per cache) and `.deleted/`, and so does
`counters/` for `.deleted/`.

`.streams/` holds one marker per durable stream, and per ephemeral stream once
it has an incarnation, named like a shard directory without the shard. It is
text, replaced whole by writing a sibling, flushing it, renaming it over the
old one and flushing the directory, so a crash leaves the old marker or the
new one:

```text
felix-stream-marker 1
incarnation <decimal>
retiring <0|1>
tenant <hex of the UTF-8 bytes>
namespace <hex>
stream <hex>
shards <decimal>       (optional)
deleted <decimal>      (optional)
```

`incarnation` is the one last registered here. `retiring 1` is a delete that
started and has not finished; startup finishes it before anything registers.
`shards` is the most shards the stream had here, which a delete of
incarnation 0 reads to find the dead letters the layout before 0.6 kept per
group. `deleted` records that the control plane said every incarnation of the
name up to and including this one is deleted: their data goes, and none of
them is registered again. The optional lines appear at most once each, in this
order. A marker that does not parse (damage) is logged and read as unknown:
nothing is deleted on its account, and a record without an incarnation is
refused while an incarnated stream of the name has directories here. It never
stops a start. See `docs/durable-storage.md`, "Deleting a stream".

`.streams/.incarnations` records, written the same way, that this broker has
seen a stream with an incarnation; from then on, and from the start after a
restart, it opens a stream's logs only once the catalog has registered it.

`.streams/.floors` holds the deleted floors of catalog tombstones that had
nothing to delete here: a `felix-stream-floors 1` header, then one line per
name, `<deleted> <tenant> <namespace> <stream>` with the names in hex. It is
replaced whole and flushed like a marker, so a snapshot's tombstones cost one
flush however many names they cover. A registration at or below a name's
floor is refused, as for the `deleted` line of its marker.

`.deleted/` holds directories taken out of service when a stream is deleted.
Moving a directory there is a rename, so a crash leaves it either where it was
or where nothing opens it; the broker deletes what is there in the background
and again at startup. Being dotted, it is never read as a shard. See
`docs/durable-storage.md` ("Deleting a stream").

`.kept/` holds the shard directories a Raft copy rotation moved aside, named
`<shard directory>.<copy id>`. Each stays until the copy now in the shard
directory has committed past its last record, or until its stream is deleted.
See `docs/per-shard-raft.md` ("Reclaiming kept copies").

File names are zero-padded to 20 digits so lexicographic and numeric order agree.
Recovery still parses the number and sorts on it rather than trusting directory
iteration order, which is filesystem-defined.

A file name is a **segment id**, not an offset. The two coincide for the common
log (segment 0 begins at offset 0), but they are independent, and a shard's
first segment may begin anywhere. That is what lets a replica be given a shard
whose early history is already gone everywhere: its log *begins* at the oldest
surviving offset, and the offset is read back from the segment's own header
rather than inferred from its name. A read below that offset is `Trimmed`,
exactly as it is on a leader whose retention removed the same records.

## Segment file

A 32-byte header, then records back to back, with a sparse index in a companion
file:

<p align="center">
  <img src="assets/storage/segment-file.svg" alt="A segment file: a 32-byte header followed by variable-length records, with a sparse index file whose entries point at record boundaries" width="900">
</p>

### Segment header (32 bytes)

<p align="center">
  <img src="assets/storage/segment-header.svg" alt="Segment header byte layout: magic, version, flags, base_offset, created_at_micros, header_crc, gap_from" width="882">
</p>

| Offset | Size | Field | Value |
| --- | --- | --- | --- |
| 0 | 4 | `magic` | `0x464C5347` (`"FLSG"`) |
| 4 | 2 | `version` | `3` when written, `4` for a segment that holds a generation-start record, `5` for one that holds a commit record, `6` for one that holds a record with its publisher, `7` for one that holds a trim record, `8` for one that holds a record with a key and headers, or `9` for one whose records carry a generation (see [Generations](#generations)); `2` is still read |
| 6 | 2 | `flags` | `0`, or `1` (`FOLLOWS_GAP`) for a segment past a gap (see [Gap segments](#gap-segments)); any other bit is rejected |
| 8 | 8 | `base_offset` | logical offset of this segment's first record |
| 16 | 8 | `created_at_micros` | wall clock at creation, informational |
| 24 | 4 | `header_crc` | CRC-32 (IEEE) over bytes `0..24` |
| 28 | 4 | `gap_from` | with `FOLLOWS_GAP`, the low 32 bits of the offset the gap starts at; else `0` |

The header is written once and fsynced before any record claims to live in the
segment, so damage here is never a torn write. It is always an error.

### Gap segments

A re-formed Raft voter keeps the records of its base and starts its new
epoch at a first index above them (see [`raft-epoch`](#raft-epoch-a-raft-copys-group-epoch)).
The offsets between are a gap that no record takes. When its first append
lands there, the log seals its active segment and starts a new one at the
first index, with `FOLLOWS_GAP` set and `gap_from` holding the offset the
sealed segment ends at. No record is written for the gap, so its size does
not matter.

Reads step over the gap as over any offset without a record: a read from
inside it, or from below it, returns the records past it next. Recovery
accepts a segment that starts above where the one before it ends only when
its header has `FOLLOWS_GAP` and `gap_from` matches that end. Any other gap
is still a lost segment and fatal, including one just below a gap segment.

The sealed segment is synced before the gap segment is created, and the gap
segment's header is synced before anything is appended to it. A crash before
its header is on disk leaves the log as it was, and the next append makes
the gap again. A crash after it leaves an empty segment past the gap, which
recovery keeps. A later re-form over the same base cuts that empty segment
when it starts the copy, so the copy's tail is the base's end again.

Only a log whose tail is the end of its latest re-form's base gets a gap.
The epoch's first append over a log that holds records and ends anywhere
else is refused, because no snapshot below the first index carries a
stream's base. Any other Raft log asked to start past its tail, as after a
purge past its end, drops its records and starts afresh, because the indexes
between could be entries a snapshot covered.

### Record

<p align="center">
  <img src="assets/storage/record.svg" alt="Record byte layout: payload_len, offset, timestamp_micros, header_crc over bytes 0 to 20, checksum over bytes 0 to 24 and the payload, then the payload" width="882">
</p>

| Offset | Size | Field | Notes |
| --- | --- | --- | --- |
| 0 | 4 | `payload_len` | the body's length, ≤ `MAX_PAYLOAD_BYTES` (64 MiB); bits 28 to 31: the record's kind, bit 27: the body ends with a publisher, bit 26: the body starts with a key and headers. All below |
| 4 | 8 | `offset` | logical offset; ascends by exactly 1 within a segment |
| 12 | 8 | `timestamp_micros` | publish time |
| 20 | 4 | `header_crc` | CRC-32 over bytes `0..20` |
| 24 | 4 | `checksum` | CRC-32 over bytes `0..24`, **followed by** the tag and the body |
| 28 | 20, 24 or 8 | `tag` | 20 bytes when only bit 31 is set: `producer_id u64`, `sequence u64`, `len u32`. 24 bytes on a batch piece (bits 31 and 30, v9 only, after the 36-byte v9 header): the same, then `position u32`. 8 bytes on a conditional piece (bits 31 and 28, v9 only): `len u32`, `position u32`. 8 bytes on a trim record: `floor u64` |
| 28, 36 or 48 | n | body | the payload, opaque bytes; with bit 26, preceded by the key and headers and their `u32` length; with bit 27, followed by the publisher and its `u8` length |

The diagram shows a record without a tag, which is every record not written by
an idempotent producer.

`header_crc` is what makes recovery decidable. It is verified *before* any other
field is used, so `payload_len` is only ever acted on once it is known to be
intact. Without it, a bit flip in the length field produced exactly the same
symptom as an unfinished write (a record claiming more bytes than the file
holds), and recovery had to guess. Guessing wrong meant silently truncating a
record that had been fsynced and acknowledged.

`payload_len` comes first and is covered by both checksums, so a reader can step
to the next record with `position + 28 + tag + payload_len` without touching payload
bytes. That property is what makes the index rebuild and the recovery scan cost
proportional to record *count* rather than to bytes decoded.

The checksum covers the header prefix as well as the payload, so a corrupted
offset or timestamp is caught by the same check as a corrupted payload.

### Generations

From v9 every record header carries the generation of the leader that wrote
the record: its Raft term. The 8-byte field sits between the timestamp and
`header_crc`, so the header grows from 28 to 36 bytes and every later field
moves up 8:

| Offset | Size | Field | Notes |
| --- | --- | --- | --- |
| 0 | 20 | `payload_len`, `offset`, `timestamp_micros` | as above |
| 20 | 8 | `generation` | `u64` |
| 28 | 4 | `header_crc` | CRC-32 over bytes `0..28` |
| 32 | 4 | `checksum` | CRC-32 over bytes `0..32`, the tag and the body |
| 36 | | tag and body | as above |

The generation is inside `header_crc`, so it is checked before any field is
used and it is cut off with its record on a torn tail. A segment's version
says which layout its records have; a v8 record and a v9 record never decode
as each other, because the header checksum sits at a different place.

Generations never fall along a log. The startup scan checks this inside each
segment, and the open checks it across segments: a segment's first known
generation must not be below the last known one before it. A record whose
generation is below the one before it is `GenerationFell` corruption: every
checksum held, so it was written that way.

**When a log moves onto v9.** A broker in a cluster writes v9 only once its
fleet has finalized `record_generations`, which an operator does; a new
cluster does not. Every broker that reports the feature offers
`WRITER_GENERATIONS` to its peers, and it needs `generation_start`. Once it
is finalized, each stream log starts its next segment at v9 and stays there;
the segment that was active is never rewritten. A lone broker has no fleet
and stays on the older formats. Cache and counter logs stay on them too.
A Raft log does not wait for the gate: it is v9 from its first segment (see
[Records as Raft entries](#records-as-raft-entries)).

**What goes in the field.** Every record in a v9 segment carries one: events,
generation-start, commit and trim records alike. It is the generation of the
leader that wrote the record, the same on every replica:

- A leader stamps its own records with the generation it leads at, which the
  broker notes when it opens the shard to lead it. That must also be the
  generation the log accepted. A newer accepted generation means a fence from
  another leader landed, so the append is refused (`WriterUnknown`), never
  stamped with the newer generation. That holds even after the log's history
  takes the new leader's labels, since following a leader labels the history
  too. The generation must also be the newest in the log's history, starting
  at or before the append; an append that lands before the broker recorded
  where its leadership starts is refused the same way. The check runs when
  the append is staged, and the history's start for a new generation is the
  tail at the time, which an append still in flight has not moved yet. So a
  record stamped with the previous generation can sit at or past where the
  history says the next one starts. The stamp is still the true writer.
- A record the sender holds in an older segment has no stamp to send. It
  goes as generation 0, "writer unknown", and is stored that way, never with
  the generation the sender's history gives it: histories label copied
  records with the generation they were copied under, so two replicas'
  histories can disagree about one record. Generation 0 is also a shard's
  first generation, so a generation-0 leader's records read as unknown.
  That loses nothing for the floor, since nothing comes before them, and the
  switch to Raft puts every unknown record below the snapshot base (see
  "Unknown writers and the switch to Raft" in `docs/replication-engine.md`).
- A follower stamps a replicated record with the generation the leader sent
  for it (`writer_generations` on the peer wire, see
  `docs/internal-protocol.md`), never its own. The same holds for a promoted
  leader taking a replica's tail, and for a follower being rebuilt or caught
  up, since all of them copy through the same batches.
- A follower on v9 refuses a batch that does not name its writers
  (`WriterUnknown`, answered as `UnsupportedKind`) and stores nothing.

Membership and counter records are still not written.

**The floor.** Known generations along a log never fall; generation 0 is
skipped by the floor and by the startup scan's check. The writer refuses a
record below the newest known generation (`GenerationBelowFloor`) instead
of raising it, because a raised stamp would name a generation that did not
write the record. On a follower that refusal means its record before the
batch disagrees with the leader's, so it answers `LogConflict` and the
leader stops shipping to it, as for any divergence; the rebuild policy may
then rebuild it. It is not truncated automatically, since the stamps do not
say where the disagreement starts. The log keeps the floor across a roll, a
reopen and a truncation. A reopen takes it from the active segment's full
scan, or from the sealed segments before it when the active one holds no
known generation. A sealed segment's first and last known generations come
from its [known-generations file](#known-generations-file), so the open
does not walk the segment for them; a segment with none keeps the floor
before it. A cut takes the floor from the header of the record just below
the cut.

**Rollback.** A build that reads only up to v8 refuses a v9 segment with
`SegmentVersion`, so a broker cannot roll back past the release that wrote
one. Before the first v9 segment, a broker writes a `record-generations`
marker under the durable root and syncs it. A broker holding the marker
refuses to register with a fleet that has not finalized `record_generations`,
as the `record-headers` marker does for `record_headers`.

### Producer marks

An idempotent producer's batch is stored with its producer and sequence, so
every copy of the log says whose it is:

- **Bit 31** of `payload_len`: the record opens a batch. The 20-byte tag names
  the producer, the batch's sequence, and how many records the batch has.
- **Bit 30**: the record continues the batch the record before it belongs to.
- **Bits 31 and 30**, from v9: a batch piece, below. Before v9 both set is
  `RecordFlags`.
- Neither is an ordinary record.

Marking every record rather than only the first is what lets a log tell a
batch it holds all of from one whose leader stopped partway: a batch is held
once its last record is, and one whose next record does not continue it was
abandoned. The step to the next record is `28 + (20 if bit 31) + payload_len`,
still from the header alone.

**Batch pieces.** On a Raft log every record is an entry of its own, and a
leader change can put other entries (the new leader's blank entry, another
writer's records) between the records of one batch. "Continues the record
before it" cannot describe that, so a Raft log never writes bit 30 alone.
A record after a batch's first is a *piece*: bits 31 and 30, and a 24-byte
tag.

| Tag offset | Size | Field | Notes |
| --- | --- | --- | --- |
| 0 | 8 | `producer_id` | |
| 8 | 8 | `sequence` | the batch's sequence |
| 16 | 4 | `len` | records in the whole batch |
| 20 | 4 | `position` | this record's place in the batch, from 0; never 0, since the first record is the one that opens the batch (bit 31 alone) |

A piece belongs to its batch wherever it lies. That gives a log three
things the unnamed mark cannot:

- A batch cut after `k` records is finished by pieces `k..len`, written
  later, after whatever cut it. The batch is then held once, from its first
  record's offset to its last piece's, and those offsets are not one run.
- A log that has lost a batch's first record (a purge, or a copy that starts
  inside the batch) still sees from the pieces left that the batch is
  there, so a re-send of it is refused and never written a second time.
  Once no record of the batch is left the snapshot still names it, so the
  re-send stays refused.
- Pieces that do not follow one another (position 2 with no position 1)
  mark a batch that cannot be finished.

Only a v9 segment holds a piece, and only a Raft log writes one: anywhere
else the append is refused (`Unsupported`), because the hybrid's replication
does not carry it. The step to the next record is `36 + 24 + payload_len`.

Only a v3 or later segment may hold marks. A v2 build reading a mark's bits would see a
length past the limit, and recovery could take that for a torn tail and cut it
off; a v3 header makes the v2 build refuse the segment instead. So a v3 build
that reopens a v2 active segment rolls it before writing the first marked
record, and leaves unmarked records in it as before.

### Generation-start records

**Bit 29** of `payload_len` marks a leader's generation-start record: the first
record a leader writes at a new generation, before it serves, and again when
it opens a new stint at a generation it already started. Its payload
is the generation, a big-endian `u64`, and it has no tag. It is the replication
protocol's, not a client's: it lets the leader's quorum mark cover the records
it inherited (`docs/replication-design.md`, "The generation-start record").

It takes an offset like any record, and every reader but replication skips it:
subscriptions and replay, Kafka fetch, consumer groups, and the cache and
counter projections. Replication ships and compares it exactly as stored.

At most one of bits 29, 30 and 31 is set; any two is `RecordFlags`. (Bits 29
and 28 together are the v7 trim record.) Only a v4
segment may hold the record, for the reason only a v3 one may hold marks: a v3
build reading bit 29 would see a length past the limit and could cut the record
off as a torn tail, where a v4 header makes it refuse the segment. A v4 build
that reopens an older active segment rolls it before writing the record.

A segment is written at v4 only to hold that record, and the record is written
only once the fleet has finalized `generation_start` (see the upgrades page in
the docs site). Until then this build creates v3 segments and a v3 build can
still open everything it wrote; after it, the first record rolls the log onto a
v4 segment, and later segments stay at v4. Indexes stay at v3.

### Commit records

**Bit 28** of `payload_len` marks an atomic commit: an event and the state
updates committed with it, in one record so that replication, truncation and
the committed mark take all of it or none
([`atomic-commit.md`](atomic-commit.md)). It has no tag. The payload is the
broker's (`felix_broker::CommitRecord`), big-endian:

```text
u8   version (1)
u32  event length, then the event
u32  operation count, then per operation:
       u8   0 put, 1 delete
       u32  key length, then the key (UTF-8)
       u32  value length, then the value (put only)
```

Readers outside replication see the record as its event: subscriptions and
replay, Kafka fetch and consumer groups get the event bytes at the record's
offset. The stream shard's state view is projected from the operations.
Replication ships and compares the record exactly as stored.

Payloads are capped below 2^28, so the length never reaches bit 28. At most
one of bits 28 to 31 is set, apart from the trim record's pair. Only a v5 segment may hold the record, for the
same reason only a v4 one may hold a generation-start record, and a segment
is written at v5 only to hold one. The record is written only once the fleet
has finalized `atomic_commit`, so until then no log leaves v4.

### Publishers

**Bit 27** of `payload_len` says the record carries the principal that
published it. It is not a kind: it combines with any of bits 28 to 31. The
publisher sits at the end of the body, after the payload, followed by one byte
giving its length:

```text
u8[n]  payload
u8[m]  publisher        # m <= 255
u8     m
```

`payload_len` counts all of it, so the step to the next record is still read
from the header alone, and the checksum covers the publisher with the payload.
A length byte that claims more than the body holds is `RecordPublisher`
corruption: the checksum held, so the record was written that way. The payload
digest a producer batch is checked against covers the payload only.

Bodies are capped at 2^26 bytes, so the length never reaches bit 27. Only a
v6 segment may hold such a record, for the reason only a v5 one may hold a
commit: a v5 build reading bit 27 would see a length past the limit. A segment
is written at v6 only to hold one, and the broker writes one only once it is
enabled (the `publisher_principal` fleet feature in a cluster,
`FELIX_RECORD_PUBLISHERS` on a single broker). Until then no log leaves v5.

### Trim records

Bits 29 and 28 set together mark a trim record: a request that reads below
an offset, its floor, be refused. It is the storage half of the conditional
head trim in issue 1662. The 8-byte tag holds the floor, a big-endian `u64`.
The body is the trimming caller's headers, in the broker's layout. The step to
the next record is `28 + 8 + payload_len`, still from the header alone.

The four kind bits were all taken, so this kind is the one code that uses two
of them. Before v7 that pair was `RecordFlags` in every segment, so a segment
older than v7 that holds it is still `RecordFlags`: recovery's scan refuses
it at the same point an older build did, and the reader refuses it in a sealed
segment the scan did not visit. Before v9, any other pair or triple of kind
bits is `RecordFlags`; v9 gives three of them meaning (see "Membership and
counter records" below).

Recovery treats a trim like any other record. One cut short is a torn tail
and is repaired. One whose floor or headers fail the checksum is fatal unless
it is the last record and `repair_checksum_tail` is set.

A normal read (`read_range`) leaves trim records out, so their offsets are
gaps in what it returns, and a read that starts at one gets the next record
after it. `read_range_with_trims` returns them, for replication and for
finding the trim that set a log's floor. Once the record is durable, and on
a log held at its commit offset committed, its floor applies: a normal read
below it is `Trimmed`, and the sealed segments below it are deleted (see
`docs/durable-storage.md`, "Conditional head trim"). The `head` file below
spares an open from reading the sealed segments for them.

Only a v7 segment may hold the record, and a segment is written at v7 only
to hold one. Nothing writes one unless a caller appends a record marked as a
trim, so until then no log leaves v6, and a log that never trims is written
byte for byte as before. As with commit and generation-start records, the
roll happens before the record is written, so a crash or a failed append in
between leaves an empty v7 active segment. An older build then refuses the
log even though it holds no trim.

### Membership and counter records

v9 adds three kinds, each a code of two or three kind bits:

| Bits | Kind | Body |
| --- | --- | --- |
| 30 and 29 | membership | a change to the shard's replica set, in the replication engine's layout |
| 30 and 28 | counter delta | a signed add to one counter, in the counter store's layout |
| 30, 29 and 28 | counter checkpoint | every counter's running sum, written when deltas are compacted |

None of them has a tag, so the step to the next record is still
`36 + payload_len`. Bit 30 alone means "continues a producer batch", so every
build before v9 refuses these codes as `RecordFlags`, and so does a v9 reader
in a segment older than v9. Bits 31 and 30 together are a batch piece from
v9 ("Producer marks", above). Bits 31, 30 and 29 are a group record from
v9 ("Group records", below). The other pairs that include bit 31 (31 and
29, 31 and 28) and the other triples that include it stay `RecordFlags` in
every version.

Only a v9 segment holds them. A Raft log writes membership records (see
"Records as Raft entries"); nothing writes counter records yet. A stream
log's append that holds one is refused (`Unsupported`) before it can roll the log onto v9. They
exist so the replication engine and the cache shard's single log (see
`docs/replication-engine.md`, decisions 1 and 4) have kinds to write once the
fleet reads v9. Recovery treats them like any other record: one cut short is a
torn tail, and a damaged one in the middle of a log stops the open.

Replication does not carry them yet either. A leader holds a follower before
the first such record rather than send it under another
mark.

### Group records

Bits 31, 30 and 29 mark a consumer group's write on a Raft stream shard: a
cursor advance, a dead letter, a redrive or its finish, a discard, a seek, a
delete, a claim, or an ack above the cursor. The record has no tag, so the step to the next record is still
`36 + payload_len`. The body is the broker's group entry (`GroupEntry` in
`felix-broker`):

```text
u8   version (1)
u8   op: 0 advance, 1 dead letter, 2 redrive, 3 finish redrive,
         4 discard, 5 seek, 6 delete, 7 claim, 8 ack
u32  group name length, then the name (UTF-8, never empty)
creation token                                    (ops 0 to 4, 7, 8)
  u64  term
  u64  index
  u8   by: 0 hydrate, 1 seek
u64  offset: the advance's or seek's target, or the record (ops 0 to 5, 8)
u8   flags: bit 0 if_new                          (op 5 only)
claim                                             (op 7 only)
  u64  visibility in milliseconds
  u8   1 if a named member holds it, else 0
  u32  principal length, principal, u32 name length, name   (if named)
  u32  records, then per record ascending: u64 offset, u32 attempts
```

Big-endian, like the rest of the format. A reader refuses an unknown
version, operation, creation kind or flag, and any byte past the end, rather
than skip it: every member must fold the same writes.

Only a v9 segment holds one, as with the membership and counter codes, and
only a Raft log writes one. A stream log refuses the append (`Unsupported`)
before it can roll onto v9. Every build before v9 reads the bits as
`RecordFlags`, and so does a v9 reader in an older segment. So does a v9
build from before group records: a Raft member downgraded to one refuses
to open a log that holds a group record, at the tail too, rather than drop
it. Nothing writes
one yet: groups are not served on Raft shards (`docs/per-shard-raft.md`,
"Consumer groups").

### Conditional batches

A conditional publish names the offset it must land at, and lands there or
not at all. On a Raft log a conditional batch of several records is one
entry per record, at consecutive offsets. Each record is a *conditional
piece*: bits 31 and 28, and an 8-byte tag.

| Tag offset | Size | Field | Notes |
| --- | --- | --- | --- |
| 0 | 4 | `len` | records in the whole batch, at least 1 |
| 4 | 4 | `position` | this record's place in the batch, from 0, below `len` |

Every member keeps the whole batch at its expected offsets or blanks all
of it, so a batch never lands half at one place and half at another. But
the commit is not atomic. A leader change can commit the first records of
a batch and then write the new leader's blank entry where the next one
belonged. That prefix is a *cut* batch: it stays in the log, and no reader
may see it.

A reader decides from the marks alone, in its own member's committed log:

- **Whole.** The pieces follow one another, each at the next offset with
  the next position and the same length, up to the last (`position` =
  `len - 1`), all committed. The batch is read whole.
- **Cut.** A committed offset where the next piece belongs holds anything
  else: another kind of record, a piece of another batch, or a trim. The
  batch can never become whole. Its pieces are skipped like blank entries,
  keeping their offsets, and the read goes on past them.
- **Undecided.** The batch's next piece would be past the committed end.
  The batch can still turn out either way, so the read bound stops before
  its first piece until it is decided.

Raft appends a batch as one run and a log only ever loses a suffix, so
looking forward is enough. A read resumed from where the last one stopped
never starts inside a batch, so it gets each batch whole; a read that a
caller starts inside a whole batch gets the rest of it. What a reader sees below the bound never changes as the
commit grows, and the bound never falls. `docs/formal/FelixRaftCond.tla`
checks both (`WholeBatchesOnly`, `ReadsStable`). The model's bound waits
until the batch's last offset is committed; the code also passes a batch
as soon as a committed entry shows it was cut: a committed entry never
changes, so a batch it shows as cut can never become whole.

`felix_storage::log::conditional` holds the rule: `resolve` for a page of
records, `read_range` for a read that carries on to the end of the batch
a page stops inside (so a page can run past `max_bytes` by one batch),
and `read_bound` for the bound.

Only a v9 segment holds a conditional piece, and only a Raft log writes
one: a stream log refuses the append (`Unsupported`). Every build before v9
reads the bits as `RecordFlags`, and so does a v9 build from before
conditional pieces, so a member must not write one until the whole group
reads them. A Raft shard writes one for each record of a conditional batch
of more than one record (`felix-replication`, `raft/propose.rs`).

### Record kinds

Every kind takes an offset, and offsets stay contiguous whatever the kind.
Only **data** records reach a client: plain records, producer batch records,
conditional pieces of a whole batch (above) and commit records (returned as
their event). Generation-start, trim,
membership, counter and group records are skipped by every client read:
subscriptions and replay, `StreamRead`, Kafka fetch and offset lookups,
consumer groups, cache watches, and the cache and counter projections. One
predicate, `RecordMark::is_data`, makes that call at each of those sites, so
a new kind must be decided once and cannot be missed at one site. A
conditional piece is the one exception: `is_data` says yes, and whether its
batch is whole needs the records after it, which is
`log::conditional`'s call. `StreamLog::read_log_from` (`felix-broker`,
`durable.rs`) makes it for pages read from the log, and a Raft shard's
delivery makes the same call as it applies entries (`raft/commit.rs`).

A skipped record still holds its offset, so a reader sees a gap there. A
subscriber that negotiated event offsets and skip counts (`docs/protocol.md`,
"Event batch offsets") is told how many offsets before a batch held no event,
so a jump it covers is not a drop and any other jump is. A consumer group's
record reports the same count. A Kafka consumer is moved past a trailing run
by an empty batch. Replication reads every kind (`read_replicated_from`),
but cannot yet ship membership, counter and group records (see above).

### Records as Raft entries

The `raft_log` module of `felix-storage` (cargo feature `raft`) reads a log
as an openraft log. It adds no bytes to the format. It reads what version 9
already stores:

| Raft | Record |
| --- | --- |
| Index | The record's offset. |
| Term | The generation in the record header, minus one. |
| Blank entry (a new leader's no-op) | A generation-start record. Its payload is the header's generation. |
| Membership entry | A membership record. The payload is the engine's. |
| Normal entry | Any other record, decoded by the log's user. |
| Vote | The `ballot` file: the term is its generation minus one, the node voted for is its leader, and the committed flag is the vote's. |

The term is stored plus one because openraft writes its first entry at term
0, and generation 0 in a record header means "writer unknown". With the
shift, no term is ever stored as 0. Reading a record stamped 0, a record in
a segment older than version 9, or a record below the log's first index as
an entry is an error. It is never read as a term-0 entry.

A blank or membership entry takes an offset, because the offset is the Raft
index. Both are kinds every client read skips (above), so the offsets a
consumer sees stay dense apart from the gaps it is told about, and a jump
still means a drop.

The adapter writes the same way. An append stores one record per entry at
the entry's index and stamps each with its own term plus one, so one append
can hold several terms. Truncation is the log's suffix truncation, and a
vote is saved to the `ballot` file.

A log opened as a Raft log (`LogConfig::raft_log`) differs from a stream log
in eight ways:

- **It fsyncs on commit.** The adapter refuses a log under any other fsync
  mode: a member acknowledges an entry only once it is on disk.
- **Version 9 from its first segment.** Every entry needs a term, so no
  segment is written in an older format, whatever the fleet gate says. If
  the directory already holds older segments, the first append starts a
  version 9 segment; the old ones are left as they are and their records
  are not entries.
- **It takes membership and group records.** A stream log still refuses them.
- **No retention bounds.** Retention deletes head segments on a timer, which
  would look like a purge nothing asked for. Bounds are refused at open and
  when set later.
- **An empty log can start at any index.** The first append to an empty log
  restarts it at that entry's index. After that an append must start at the
  tail.
- **The commit offset is lowered to the log's end at open.** openraft can
  save a committed id before its entry is flushed, so a crash can leave the
  offset in `replica` past the recovered log. The open writes the lower
  value back before anything is appended, in the same write as the
  generation of the entry it now names.
- **The commit offset is saved with a generation.** `replica` holds the
  generation of the committed entry beside the offset (version 2 of the
  file, below). An open compares it with the record just below the offset.
  If that record is another generation's, the offset is lowered to the
  log's first offset and written back: the log holds a different entry
  there, and nothing in it is known committed. The offset moves only
  through the adapter's `save_committed`: `advance_commit_offset` is
  refused on a Raft log and `note_commit_offset` does nothing. An offline
  `restore_to` saves the generation of the entry it lowers the offset to.
- **One open at a time.** Every open of a log, stream or Raft, takes an
  exclusive, non-blocking `flock` on the log's directory before recovery
  looks at it, and holds it until the log is closed or shut down, whatever
  clones of it are still alive, or until its last clone is dropped and the
  file work it started (a roll, a flush, a read) has finished. A second
  open fails with "resource busy" and names the directory, whether it
  comes from the same process, another process,
  `felix-log-tool`, or through a symlink. The holder is not named: `flock`
  does not record one. The data directory's own files (the run
  record, the storage id, the marks) are covered by a lock of the same kind
  on the data directory, which a broker takes before it reads or writes
  anything there and holds for as long as it runs, so a second broker on
  the same directory is refused at startup, before it writes anything.
  `felix-broker restore-point` and `rotate-storage-id` take it too. A Raft copy's
  directory is
  locked before its copy file and marks are judged, and stays locked through
  a rotation: the new directory is locked as soon as the old one is renamed
  into `.kept`, and the old one only lets go once it is finished with. A
  stop, a re-form's start and a restore hold it from their first check to
  their last write, through the opens they make on the way. An
  open that locks a directory a rotation renamed away in the meantime sees
  that the path now names another directory and is refused. The kernel
  releases the lock when the holder exits, so a crash leaves nothing to
  clean up. The lock is on the directory itself: no file is added, and no
  segment file is opened or resized for it. On the simulator's in-memory
  filesystem the claim is kept in the process, and a simulated crash gives
  it up. The directory is opened close-on-exec, so a child process never
  inherits the lock. On Linux NFS, `flock` is emulated with byte-range
  locks, which a directory cannot take, so the open fails there, and a
  broker fails to lock its data directory at startup and does not start. Other
  network filesystems may grant the lock per host, so nothing keeps two
  hosts on one share apart: keep the data directory on a local disk. On a
  platform without `flock` the claim is kept in the process, as on the
  simulator, and a second process is not refused.

A Raft log's directory also holds `raft-purged` and, when its state machine
keeps a snapshot there, `raft-snapshot`. Both are described below. The log
starts right after the purged id, whatever records remain below it, and a
command stored as a trim record is refused.

| Kind | Bits | From | Data |
| --- | --- | --- | --- |
| plain | none | v2 | yes |
| opens a producer batch | 31 | v3 | yes |
| continues a producer batch | 30 | v3 | yes |
| generation start | 29 | v4 | no |
| commit | 28 | v5 | yes |
| trim | 29 and 28 | v7 | no |
| membership | 30 and 29 | v9 | no |
| counter delta | 30 and 28 | v9 | no |
| counter checkpoint | 30, 29 and 28 | v9 | no |
| group | 31, 30 and 29 | v9 | no |
| batch piece | 31 and 30 | v9 | yes |
| conditional piece | 31 and 28 | v9 | once its batch is whole |

### Keys and headers

**Bit 26** of `payload_len` says the record carries a key and headers, the
optional parts a Kafka record has and an MQTT message needs. Like the
publisher bit, it is not a kind and combines with any of them. The key and
headers sit at the front of the body as one block, after its length:

```text
u32    k
u8[k]  key and headers
u8[n]  payload
       publisher and its u8 length, with bit 27
```

Storage keeps the block as it is given and does not look inside it. Its
layout is the wire's record headers block, byte for byte, so the broker
stores what a publisher sent and replays it without re-encoding. See
[The record headers block](protocol.md#the-record-headers-block).

A record stored without the block has no bit 26, so it is byte for byte what
v7 wrote. A block length that claims more than the body
holds is `RecordHeaders` corruption: the checksum held, so the record was
written that way. The payload digest a producer batch is checked against
covers the payload only.

Bit 26 is also the top bit of the largest body, 2^26 bytes, which every
older build could write. So bit 26 over a zero length is that body, in any
version, and never a record with headers. A body with headers stops one
byte short of the limit, so the two never meet. Before v8, bit 26 over a
non-zero length is `RecordTooLarge`, exactly as an older build judged it.

Only a v8 segment may hold such a record, for the reason only a v6 one may
hold a publisher. A segment is written at v8 only to hold one, so a log that
never stores a key or headers stays on v7 or older, and an older build reads
it. A record refused for its size is refused before the roll. As with the
other kinds, the roll happens before the record is written, so a crash, or a
conditional append whose condition fails, in between leaves an empty v8
active segment, which an older build refuses.

Replication carries a record's key and headers block with the record, as the
leader stored it, so a follower's log is the leader's byte for byte in this
respect and a promoted follower delivers the same headers. A cluster member
accepts headers once its fleet has finalized `record_headers`, since an older
build refuses to open a v8 segment.

A data directory that stored such a record must not join a fleet without the
feature. So before it stores the first one, whether from a client, a forward
or a leader, a broker writes a `record-headers` marker file under the durable
root and syncs it. A broker holding the marker refuses to register with a
fleet that has not finalized `record_headers`, as the `head-trimmed` marker
does for `head_trim`.

A follower from an older build cannot read the block, so the leader holds
shipping at the first record that has one rather than send it bare, logs the
stall. That follower catches up once it is
upgraded.

## Index file

Index files accelerate reads and are **never trusted**. Every entry is used only
as a starting position for a scan that re-validates real records, and any index
that fails to load (missing, short, wrong generation, garbage) is rebuilt from
its segment. Consequently they carry no checksums.

### Index header (24 bytes)

<p align="center">
  <img src="assets/storage/index-header.svg" alt="Index header byte layout: magic, version, flags, base_offset, reserved" width="672">
</p>

| Offset | Size | Field | Value |
| --- | --- | --- | --- |
| 0 | 4 | `magic` | `0x464C5349` (`"FLSI"`) |
| 4 | 2 | `version` | `3` when written; `2` and `4` are still read, the layout is the same |
| 6 | 2 | `flags` | `0` |
| 8 | 8 | `base_offset` | must equal the segment's `base_offset` |
| 16 | 8 | `reserved` | `0` |

### Index entry (16 bytes)

<p align="center">
  <img src="assets/storage/index-entry.svg" alt="Index entry byte layout: an eight-byte logical offset and an eight-byte file position" width="672">
</p>

| Offset | Size | Field |
| --- | --- | --- |
| 0 | 8 | `offset` |
| 8 | 8 | `position`: byte position of that record in the segment |

Entries are emitted for the segment's first record and thereafter every
`index_spacing_bytes` of segment data. They are strictly ascending by offset,
which is what `seek_position`'s binary search relies on.

Entries reach the file 256 at a time, and the rest when the segment is
sealed, so after a crash the active segment's index can be short. Recovery
scans the active segment in full and rewrites its index, so that costs nothing.
A torn final entry, the signature of a crash mid-append, is tolerated on load:
the file is read up to the last whole entry.

## Batch frames

A Raft log will store one frame per Raft entry instead of one record per
entry. A frame is a whole batch: its Raft index, its leader's generation,
the offset of its first record and how many records it holds. A record's
offset is the frame's base offset plus its position in the frame, so the
offset and the Raft index are separate numbers. The design is in
[`raft-batch-entries-design.md`](raft-batch-entries-design.md).

The frame format, its scan, reader, writer and index are built
([`segment/frame.rs`](../crates/server/felix-storage/src/segment/frame.rs)).
No log writes frames yet: `raft_log` still stores records as described in
[Records as Raft entries](#records-as-raft-entries).

### Frame segment header (36 bytes)

A frame segment is a version 9 segment with flag bit 1 (`FRAMES_FLAG`) set.
A build that reads only records refuses the flag as `SegmentFlags`, and the
frame reader refuses a segment without it.

| Offset | Size | Field | Value |
| --- | --- | --- | --- |
| 0 | 4 | `magic` | `0x464C5347` (`"FLSG"`) |
| 4 | 2 | `version` | `9` |
| 6 | 2 | `flags` | `2` (`FRAMES_FLAG`); any other value is rejected |
| 8 | 8 | `base_offset` | no frame in the segment holds an offset below it |
| 16 | 8 | `created_at_micros` | wall clock at creation, informational |
| 24 | 8 | `first_index` | Raft index of the segment's first frame |
| 32 | 4 | `header_crc` | CRC-32 (IEEE) over bytes `0..32` |

The header is synced, with its directory entry, before any frame is
written. Damage to it is always an error.

### Frame

| Offset | Size | Field | Value |
| --- | --- | --- | --- |
| 0 | 4 | `word` | kind code in bits 31..28, bit 27 for a producer tag, bytes after this word in bits 26..0 |
| 4 | 8 | `index` | Raft index |
| 12 | 8 | `generation` | the leader's term plus one |
| 20 | 8 | `base_offset` | offset of the first record; for a frame with none, the next offset |
| 28 | 4 | `count` | records in the frame |
| 32 | 4 | `stream` | always `0`; reserved for groups that hold several streams |
| 36 | t | kind tag | see below |
| 36+t | 4 | `header_crc` | CRC-32 over bytes `0..36+t` |
| 40+t | 4 | `checksum` | CRC-32 over bytes `0..40+t` and the body |
| 44+t | n | body | `count` records, or one opaque body for a kind that holds none |

| Code | Kind | Count | Tag |
| --- | --- | --- | --- |
| 1 | data | 1 or more | with bit 27, 16 bytes: producer id and first sequence |
| 2 | commit | exactly 1 | none |
| 3 | cache | 1 or more | none |
| 4 | blank | 0 | none |
| 5 | membership | 0 | none; the body is the engine's |
| 6 | trim | 0 | 8 bytes: the floor, an offset |
| 7 | group | 0 | none |
| 8 | refused | 0 | 8 bytes: the conditional batch's expected offset |
| 9 | piece | exactly 1 | 28 bytes: producer id, sequence, position (u32), length (u32), flags (u32, bit 0 conditional) |

A piece frame holds one record of a batch the Raft path still stores as an
entry per record: an idempotent producer's batch of more than one record,
or a conditional batch. It keeps the record's place in its batch, so a
reader still treats a conditional batch as data only once its last piece is
in. It goes once a publish is one entry, before format v9 freezes. The tag
has one encoding: a flag bit other than bit 0, a position outside the
batch, a producer or sequence on a conditional piece, or a producer's batch
of one record (which is a data frame) is refused when written and when
read.

Each record in a frame is a 20-byte header and its body:

| Offset | Size | Field | Value |
| --- | --- | --- | --- |
| 0 | 4 | `word` | bit 31 publisher, bit 30 key and headers, body length in bits 29..0 |
| 4 | 4 | `headers_len` | bytes of key and headers at the front of the body; `0` without bit 30 |
| 8 | 4 | `position` | the record's place in the frame, from 0 |
| 12 | 8 | `timestamp_micros` | |
| 20 | n | body | key and headers, payload, then with bit 31 the publisher and its length byte |

Twenty bytes is the smallest record, which is what bounds how many offsets
one frame can hand out (the restore time line in the design).

A frame is checked whole. The header checksum is verified before the
length is used, the frame checksum covers every record, and the records
must fill the body exactly, each at its own position, with the count the
kind allows. A frame for a stream other than 0 is refused, since its
offsets would read as this stream's. From frame to frame the index rises by
exactly one, the base offset never falls below the end of the frame before
it (it may jump forward, as at a re-form), and the generation never falls.

### Frame index

`<id>.index` beside a frame segment has the record index's 24-byte header
with `flags` set to `FRAMES_FLAG` and the segment's `first_index` in the
spare word, and 24-byte entries: `index`, `base_offset`, `position`. Both
numbers rise along the file, so one index answers a read by Raft index and
a read by offset. Frames that hold no record share their base offset with
the next frame, so base offsets only have to not fall. Entries follow the
record index's spacing rule and are never trusted: an index for another
segment is not loaded, an entry out of order or at or past the segment's
last whole frame is dropped, and a scan rebuilds the index from the frames.
Before a read starts at an entry it checks that a frame with the entry's
index and base offset begins there; if not, the read walks from the
segment's first frame instead.

A read by offset seeks to the last entry at or below the offset, steps over
frames by their headers alone, and reads the frame holding the offset in
full to verify its checksum. A read that starts inside a frame gets the
rest of it.

### Recovering a frame segment

The scan applies the rules in [What recovery may repair](#what-recovery-may-repair)
to frames instead of records, so the unit kept or dropped is a whole batch:

- A file that ends inside a frame whose header verified (between records,
  or inside the last record) is `Truncated`. So is a file that ends with
  fewer bytes than the smallest frame (44) left, since no whole frame fits
  there. The frame and everything after it are dropped, and the log ends at
  the previous whole frame.
- A file that ends inside the header the kind bits ask for, with at least
  44 bytes left, is `FrameHeaderCut`. The kind bits are not verified, so a
  whole acknowledged frame with a rotted kind looks the same. It is repaired
  only with `repair_checksum_tail`.
- An unknown kind code or a bad header checksum (`FrameKind`,
  `FrameHeaderChecksum`) is repaired only with `repair_checksum_tail` and
  only when the file ends within the 44 bytes of a header.
- A frame that is all there and does not verify (`FrameChecksum`), that
  breaks the index or offset order (`IndexOutOfOrder`, `OffsetOutOfOrder`),
  or whose offsets would run past `u64::MAX` (`OffsetOverflow`) is repaired
  only with `repair_checksum_tail` and only as the last frame. The writer
  refuses a frame whose offsets would wrap.
- A verified frame of the wrong shape (`FrameShape`) or a falling generation
  is never repaired.
- A zero-filled tail and damage past the durable mark are repaired, as for
  records.

The writer repairs the file when it reopens a scanned segment: it cuts the
file to the last whole frame and syncs before anything is appended. No byte
before that point is changed, and no frame's index or offsets are
rewritten.

### A Raft log of frames

`raft_log::frame_log` keeps a Raft log as a directory of frame segments,
named `<first index, 20 digits>.frames` with the index beside it as
`.fidx`. The Raft log does not use it yet; it still writes records.

- **Every base offset is derived.** An entry's base offset is the previous
  entry's base plus its record count, or plus one when it holds no record,
  so offsets still equal indexes. An append stamped with any other base is
  refused before anything is written, and a segment whose header does not
  start at the previous segment's next index and derived offset fails the
  open. The same holds for every frame inside a segment when the open scans
  it. Only an empty log's start, a restart after a snapshot and a re-form
  epoch's first entry set a base that is not derived.
- **A re-form epoch starts a segment past its base.** The caller names each
  epoch start from the copy's `raft-epoch` file: where the base ends (next
  index and next offset) and where the epoch's first entry goes. The epoch's
  first entry may then start past the log's end only when the log ends
  exactly at that base and the purged id is the entry just before the
  epoch, which is how a re-form's start leaves a copy. It begins a new
  segment, and the base stays below the purged id. The open accepts a
  segment past the one before it only for the same pair, so an append and a
  reopen agree on what is a jump. The segment header carries no flag for
  it, since the epoch file records the jump, and a Raft log of frames has
  no gap segments.
- **A segment is synced before the next is created.** So only the newest
  segment can have a torn tail. A sealed segment with one fails the open.
- **Sealed segments open by their tail.** Their index is loaded and only
  the frames after its last entry are checked, as for record segments; a
  missing or stale index, or a tail that does not check out, costs a full
  scan.
- **Truncation goes from the end.** Segments wholly past the cut are
  removed newest first, each removal synced, then the segment holding the
  cut is cut at a frame boundary and synced. A crash leaves a prefix,
  never a hole, and nothing removed comes back.
- **Purge goes from the front.** The caller stores its purged id first.
  Sealed segments whose every entry is at or below it are removed oldest
  first, each removal synced; frames at or below it left in a kept segment
  are never read. The open finishes an interrupted purge the same way.
- **A restart follows a purge past the end.** The new segment, at the
  snapshot's next index and next offset, is created and synced before the
  old ones go, and it must not start below the log's next offset. A gap
  between segments is accepted only when the purged id covers it. An open
  whose log ends at or below the purged id restarts it at the start the
  caller gives (the snapshot's), so a crash before the restart began does
  not leave a log that refuses the next entry.
- **A read by offset returns a conditional batch only whole.** A read that
  starts inside one goes back to its first piece, and one whose first
  pieces were purged reads as trimmed. A page that ends inside one reads
  only the rest of that batch. A batch cut short by a leader change is
  never returned, and one whose last piece is not in the log yet is held
  back.
- **A newest segment whose creation never finished is removed.** A
  segment's header is synced before any frame goes after it, so a newest
  file shorter than a header, or exactly a header that does not decode,
  holds no frame. Any other segment like it fails the open.
- **A copy moves segments whole.** A learner's finished staging log and a
  closed log copied to a new directory (`raft_log::frame_copy`) each carry
  their `.frames` files unchanged, so every entry keeps its frame bytes,
  base offset and generation. A re-form start and a restore refuse a frame
  log for now: they read the commit from the record log's replica state. Indexes are rebuilt at open. A copy to a new directory is
  built in a sibling directory, every file and that directory synced, then
  renamed into place and the parent synced, so a power cut leaves the
  destination complete or absent. It also carries every other file an open
  reads: the purged id, the re-form epochs, the adopted-base mark, the
  reservation, the vote, the commit id (`raft-committed`), the snapshot,
  the carried floor and the forgotten batches.

## Known-generations file

`<id>.gen` names where a sealed v9 segment's first and last known
generations sit (the first and last records not stamped 0). The open uses
the first for the cross-segment check and the last for the floor. Without
the file the open would have to walk every sealed segment whose ends hold
unknown records, on every start: a log copied from pre-v9 segments is all
unknown.

It is written when a segment is sealed, once its records are durable and
off the lock appends take, and whenever recovery or a read rebuilds the
segment's index. It is not synced. Like the index it is
**never trusted**: the open uses it only when its checksum holds, its
`base_offset` and `segment_len` match the segment, and the record at each
position decodes with its header checksum intact and carries the
generation named. The resume scan's last known generation, when it sees
one, must also match. Otherwise the open walks the segment once, rebuilds
its index and rewrites this file, so the verdict never depends on whether
it was there. A truncation that reopens a sealed segment for appends,
and recovery cutting the torn tail of a segment whose seal never finished,
delete the file and sync the directory first.

| Offset | Size | Field | Value |
| --- | --- | --- | --- |
| 0 | 4 | `magic` | `0x464C4B47` (`"FLKG"`) |
| 4 | 2 | `version` | `1` |
| 6 | 2 | `reserved` | `0` |
| 8 | 8 | `base_offset` | the segment's |
| 16 | 8 | `segment_len` | the segment's length in bytes |
| 24 | 8 | `first_position` | `0` when no record is known |
| 32 | 8 | `first_generation` | |
| 40 | 8 | `last_position` | `0` when no record is known |
| 48 | 8 | `last_generation` | |
| 56 | 4 | `checksum` | CRC-32 (IEEE) over bytes `0..56` |

## Compatibility and corruption behaviour

| Condition | Behaviour |
| --- | --- |
| Unknown `magic` | Reject: `CorruptionKind::SegmentMagic` / `IndexMagic` |
| Unknown `version` | Reject: `SegmentVersion` / `IndexVersion`. Never "best effort" |
| `flags` other than `FOLLOWS_GAP` | Reject: `SegmentFlags`. Unknown bits may change the layout behind them, so they are not masked off |
| Bad header CRC | Reject: `SegmentHeaderChecksum` |
| Short read | `Truncated { needed, available }`: the one shape recovery may repair |
| Bad record header CRC | `RecordHeaderChecksum`: the length cannot be trusted |
| Bad record CRC | `RecordChecksum` |
| More than one kind bit set, other than bits 29 and 28 together from v7, or the batch piece, membership, counter and group codes from v9 | `RecordFlags` |
| `payload_len` over the limit | `RecordTooLarge`, raised *before* any allocation. In a v8 segment bit 26 over a non-zero length is a flag, so every length fits |
| A publisher or a key-and-headers block that does not fit its body | `RecordPublisher`, `RecordHeaders` |
| Offset gap within a segment | `OffsetOutOfOrder` |
| A v9 record whose generation is below the record before it, in its segment or the one before | `GenerationFell` |
| A frame segment header without exactly `FRAMES_FLAG` | `SegmentFlags` |
| An unknown frame kind code | `FrameKind`: the header length is unknown, so its checksum cannot be checked |
| Bad frame header CRC, bad frame CRC | `FrameHeaderChecksum`, `FrameChecksum` |
| A frame over `MAX_FRAME_BYTES` | `FrameTooLarge`, raised before any allocation |
| A verified frame whose records do not fill it, whose count does not fit its kind, or whose stream is not 0 | `FrameShape` |
| A frame whose index is not one past the frame before | `IndexOutOfOrder` |
| A file ending inside the header an unverified kind asks for, with a whole frame's worth of bytes left | `FrameHeaderCut` |
| A frame whose offsets would run past `u64::MAX` | `OffsetOverflow` |

Every error carries a `CorruptionSite` naming the shard, segment id and byte
position, because "corruption detected" is not enough to act on at 3am.

### What recovery may repair

Recovery truncates **only** damage confined to the end of the newest segment,
because only there can a record have been mid-write when the process died:

- A `Truncated` failure is always repairable. The header verified, so
  `payload_len` is the length the writer intended, and a file ending short of it
  is *provably* an unfinished write, because nothing can have acknowledged a record that
  was never finished. This is the ordinary crash case and needs no operator
  involvement.
- A `RecordHeaderChecksum` failure is **not** repairable by default. The header
  cannot be trusted, so this may equally be an unfinished write or a complete,
  acknowledged record whose header rotted. `repair_checksum_tail` opts in.
- A `RecordChecksum` or `OffsetOutOfOrder` failure is likewise opt-in: the header
  verified, so the record is complete on disk and the damage is rot rather than a
  torn write.
- A `GenerationFell` failure is never repaired, except past the durable mark
  (below). Both checksums held, so no crash produced it.
- In a v9 segment the header is 36 bytes, generation included. A file that
  ends inside it is `Truncated`, and the zero-fill rule below measures the
  damaged header at 36 bytes too.
- A `RecordTooLarge` failure is opt-in for the same reason: the writer rejects
  oversized records, so a verified header carrying an impossible length is damage
  the checksums did not catch.
- Segment-header damage is never repairable, with one exception below: a
  blank first segment.
- **A zero-filled tail is always repairable**, whatever the failure kind and
  without `repair_checksum_tail`. After a power loss (not a process crash) the
  file size can reach disk while the data blocks it covers do not, and those
  read back as zeros inside `i_size`. The rule: every byte from the damaged
  record to end of file is zero, or the zeros start at a 512-byte boundary
  inside the damaged record and run to end of file. Nothing past those zeros
  can have been acknowledged, because an fsync that covered a later record
  covered the zeroed bytes too. Zeros followed by any non-zero byte are not
  this case and stay fatal, unless they lie past the durable mark (below).
- **Anything past the durable mark is repairable**, whatever it looks like.
  The `durable.mark` file records how far the active segment had been synced;
  bytes past it were never reported durable, so stale (non-zero) blocks or any
  other damage there is an unfinished write, not rot. Damage before the mark
  keeps the strict rules. A shard without a mark (written by an older build)
  keeps the strict rules everywhere.
- **An unfinished background roll.** The background roll installs the new
  segment before it flushes the retired one, and writes the new header without
  a flush of its own. Every flush syncs the retired segment before the active
  one, so a power loss in that window can leave only unflushed bytes damaged.
  A newest segment whose header is all zeros is discarded as an uninstalled
  roll. A torn or zero-filled tail (the two cases above) on the segment just
  before the newest is cut back. So is that segment coming back intact but
  ending before the newest one begins: its size and its pages reach the
  device separately, so the loss can land on a record boundary. The newest
  segment is kept if it starts
  exactly at the cut and discarded otherwise, since records past a gap cannot
  be kept in order. Any other damage there is still fatal, and so is a tear in
  bytes the durable mark says were synced: the mark only reaches the newest
  segment once the one before it was synced whole, so this repair never cuts
  below the mark or deletes a segment the mark vouches for. For the same
  reason, anything that seals the newest segment while that seal is still
  running (an inline roll past the overshoot ceiling, or `seal`) syncs the
  older segment first; a gap in front of a sealed segment is not repairable.
- **An empty segment inside the chain.** A background roll that loses the race
  to an inline one deletes the blank segment it built. The blank's directory
  entry was synced at creation, and the unlink is synced too, but a power loss
  before that sync brings it back as a file shorter than a header between two
  installed segments. Such a file cannot hold a record, so recovery deletes
  it, but only when the segments either side of it still meet exactly. A
  segment that held records and lost its bytes leaves an offset gap, which
  stays fatal.
- **A blank first segment.** When segment 0 is the log's only segment, it is
  no longer than a header, its header is missing or all zeros, and the durable
  mark vouches for nothing past the header, its creation failed (on a full
  disk, say) before it could hold a record. Recovery deletes it and the log
  starts again empty, or at its placed base. Creation syncs the header before
  anything can append, and preallocation does not change the file size, so a
  first segment longer than a header had a durable header. A zeroed header
  there is damage to acknowledged records and stays fatal, even when every
  byte after it is zero too.

The dividing line is whether the length is trustworthy. When it is, recovery can
prove the write was unfinished; when it is not, recovery refuses to choose
between "unfinished" and "rotted" and fails loudly instead.

The full rules live in `is_repairable_tail` and `is_zero_filled_tail` in
[`segment/scan.rs`](../crates/server/felix-storage/src/segment/scan.rs).

## Golden vectors

`format.rs` pins exact bytes for a segment header and a record. Changing either
is a format change: bump `FORMAT_VERSION`, update this document, and state the
migration path. It also pins the header CRC of every version from 2 to 9 and
every older record kind, and `writer.rs` pins the checksums of a segment and
its index at each of v3 to v6 holding every kind that version allows, so a
new kind cannot change what an older one writes.

```text
SegmentHeader::new(base_offset = 1, created_at_micros = 2):
  46 4C 53 47  00 03  00 00
  00 00 00 00 00 00 00 01
  00 00 00 00 00 00 00 02
  AD EB 65 E9
  00 00 00 00

SegmentHeader::at_version(1, 2, version = 4), for a segment holding a
generation-start record, differs only in the version and the CRC:
  version 00 04, header crc E7 D5 EE A2

encode_record(offset = 7, timestamp = 9, payload = "hi"):
  00 00 00 02
  00 00 00 00 00 00 00 07
  00 00 00 00 00 00 00 09
  C6 54 DE 27
  24 02 15 2C
  68 69

encode_record(offset = 7, timestamp = 9, payload = "hi", publisher = "al"):
  08 00 00 05
  00 00 00 00 00 00 00 07
  00 00 00 00 00 00 00 09
  7B 1D 74 DE
  51 5E 81 63
  68 69  61 6C  02

encode_record(offset = 7, timestamp = 9, payload = "hi", key and headers = "k"):
  04 00 00 07
  00 00 00 00 00 00 00 07
  00 00 00 00 00 00 00 09
  7C 17 D9 F2
  7B A6 A5 A2
  00 00 00 01  6B  68 69

encode_record_at(generation = 5, offset = 7, timestamp = 9, payload = "hi"),
in a v9 segment (header crc D0 FE 7E 9D):
  00 00 00 02
  00 00 00 00 00 00 00 07
  00 00 00 00 00 00 00 09
  00 00 00 00 00 00 00 05
  EC 4D 6F 2B
  01 BF 2C E8
  68 69

encode_record_at(generation = 5, offset = 7, timestamp = 9, payload = "hi",
  conditional piece position = 2, len = 5), in a v9 segment:
  90 00 00 02
  00 00 00 00 00 00 00 07
  00 00 00 00 00 00 00 09
  00 00 00 00 00 00 00 05
  2D EC 30 7B
  3C 63 FE E1
  00 00 00 05  00 00 00 02
  68 69

encode_record(offset = 7, timestamp = 9, trim payload = "hi", trim floor = 5):
  30 00 00 02
  00 00 00 00 00 00 00 07
  00 00 00 00 00 00 00 09
  3C 6E 25 09
  23 C7 73 0E
  00 00 00 00 00 00 00 05
  68 69
```

## Version history

| Version | Change |
| --- | --- |
| 1 | Initial format. Unreleased. |
| 2 | Added `header_crc` to the record header (24 → 28 bytes), making a corrupted length field detectable without reading the payload. |
| 3 | Producer marks: two flag bits in `payload_len` and an optional 20-byte tag. A v2 segment is read unchanged; an unmarked record is byte for byte a v2 record. |
| 4 | Generation-start records: a third flag bit in `payload_len`. Written only to hold that record, once `generation_start` is finalized; v2 and v3 segments are read unchanged. |
| 5 | Commit records: a fourth flag bit. Written only to hold one, once `atomic_commit` is finalized. |
| 6 | Publishers: bit 27 and a trailer on the body. Written only to hold a record with one, once publishers are enabled; every older segment is read unchanged, and a record without a publisher is byte for byte a v5 record. |
| 7 | Trim records: bits 29 and 28 together, and an 8-byte floor tag. Written only to hold one; every older segment is read unchanged, and every other record is byte for byte what v6 wrote. |
| 8 | Keys and headers: bit 26 and a length-prefixed block at the front of the body. Written only to hold a record with one; every older segment is read unchanged, and a record without a key or headers is byte for byte what v7 wrote. |
| 9 | Generations: an 8-byte generation in every record header (28 → 36 bytes). Membership, counter delta, counter checkpoint and group records. Batch pieces (bits 31 and 30, a 24-byte tag), written only by a Raft log, as are group records. Written by stream logs once the fleet finalizes `record_generations`; membership and counter records are not written yet. Every older segment is read unchanged. Conditional pieces (bits 31 and 28, an 8-byte tag), Raft logs only, not written yet. | Frame segments (flag bit 1): one batch frame per Raft entry, written by nothing yet.

A v1 segment is rejected on open with `CorruptionKind::SegmentVersion`, naming
the version found. v1 was only ever written by unreleased builds, so the
migration path is to discard the data directory rather than carry a second
decoder, and rejecting is the safe failure, because a v1 record read as v2
would misparse every field after the length.

## Versioning policy

`FORMAT_VERSION` is a single number covering both the segment and index layouts.

- **Additive changes** that keep existing readers correct (new `flags` bits with
  strictly appended data) still require a version bump, because current readers
  reject unknown flags rather than skipping them. That is deliberate: silently
  ignoring a bit that changes the meaning of following bytes is how formats
  become unreadable.
- **Any change to a field's position, width, or meaning** requires a bump and an
  explicit migration path. Segments already on disk are not rewritable in place.

## Limits

| Limit | Value | Why |
| --- | --- | --- |
| `MAX_PAYLOAD_BYTES` | 64 MiB | Bounds the allocation a corrupt length field can request |
| `MAX_FRAME_BYTES` | 64 MiB | Bounds the allocation a corrupt frame length can request; a Raft append is capped lower, at 32 MiB |
| `MAX_PUBLISHER_BYTES` | 255 | The publisher's length is one byte; it is a principal id, never a token |
| Body of a record with a key and headers | `MAX_PAYLOAD_BYTES` − 1 | Bit 26 over a zero length is the legacy 2^26-byte body, so a body with headers never reaches it |
| Max records per segment | `u64` offsets, so effectively unbounded | Rollover is driven by size, not count |
| Oversized records | A record larger than `segment_size_bytes` is written to an otherwise-empty segment of its own | Splitting a record across segments would break the "offsets are contiguous within a segment" invariant that recovery depends on |

## `epochs`: the generation history

A shard directory may hold an `epochs` file beside its segments. It records
where each leadership generation began, as `(generation, start offset)` pairs,
one entry per leadership change, not per record. An entry names the generation
that wrote the records from its offset on, on a follower too: a follower copies
the entries from the leader's batches rather than labelling what it is sent
with the generation of the leader that sent it.

```text
 0   4  magic        u32  "FLEP"
 4   2  version      u16
 6   2  count        u16  entries following
 8   4  body_crc     u32  crc32 over the entries
12   …  entries           count × { generation u64, start_offset u64 }
```

Written through a temporary and a rename, so a crash leaves either the old file
or the new one. A half-written history is worse than none, because it would be
read back as a confident answer about where a generation began, and that
answer becomes a truncation point.

**Unlike the segments, this file is not authoritative and its loss is not
fatal.** Absent, short, or failing its checksum, it reads as empty: every shard
written before the file existed has none, and refusing to open those would
trade an outage for a convenience. What is lost is the in-place repair of a
divergent suffix, never a record.

The check that sends a leader back over records a follower holds past its
commit offset does not depend on the file. With no history it counts every
record past the commit offset as uncompared, so the leader resends from there.
Records that agree cost that one resend. A divergent one is a conflict nothing
can label as a dead leader's suffix, so it is not truncated in place. The
follower refuses the batch and the leader rebuilds it, which keeps the records
up to the commit offset and drops the rest. The leader skips the rebuild while
it is backing off from a refused one, when its own base is above the commit
offset, or when no rebuild slot is free; until then replication to that
follower stays stopped.

The entries are bounded, because every open reads the whole file and a
generation older than the oldest retained record cannot be one two brokers
diverge within.

**A reset or truncation changes it under the `rewind-pending` marker.** The
records and this file are written in separate steps, so a crash between them
could leave records with no history (so a divergence among them is rebuilt
away rather than truncated in place) or a history over records that are gone. The marker below makes the
pair change as one.

See `docs/replication-design.md`, "Divergence and truncation", for what it is
for.

## `rewind-pending`: a reset or truncation in progress

A reset (`reset_to`) or a truncation stores this file before it drops a
record and removes it after its last step. (A truncation or restore first
forgets the offloaded copies past the cut, and a restore lowers the commit
offset; both are safe to have happened without the rest.)

```text
 0   4  magic     u32  "FLRW"
 4   2  version   u16  1
 6   1  kind      u8   1 = reset, 2 = truncation
 7   1  reserved  u8   zero
 8   8  offset    u64  the reset's new base, or where the truncation cuts
16   4  crc       u32  CRC-32 (IEEE) of bytes 0..16
```

A rewind drops records, then rewrites what described them: the `epochs` file,
the producer state and the durable mark. An open that finds the file does the
rewind again, from the start, before the open hands the log out or rebuilds
anything from it after recovery. Every step is
safe to repeat, so whichever step the crash interrupted, the log reopens as it
was before the rewind or as it is after it, never in between.

The marker is removed, durably, before the rewind returns. A marker left in
place over records appended later would drop them at the next open, so any
failed step of the rewind, storing and removing the marker included, poisons
the log, and nothing is appended until it reopens.

The open refuses to start when the file does not decode, or when finishing the
rewind would cut below the commit offset. The first attempt checked the same
bound, so either one means the state files disagree, and starting would risk
an acknowledged record. A broker that predates the file ignores it. So do not
downgrade over a log that holds it: the older broker would serve the
half-done rewind, and after an upgrade back the stale marker would be redone
over records appended in between. Open the log once with this version first.

## `replica`: the accepted generation and the commit offset

A shard directory that has been replicated to, or led, holds a `replica` file:
the highest leadership generation this broker accepted a leader of the shard
at, the commit offset it knows, one past the last record a majority
acknowledged, and whether retention is held at that offset.

```text
 0   4  magic        u32  "FLRS"
 4   2  version      u16
 6   2  flags        u16  bit 0: retention held at the commit offset
 8   8  generation   u64  highest generation accepted
16   8  commit       u64  one past the last record known committed
24   4  crc          u32  crc32 over bytes 0..24
```

Written through a temporary, an fsync, a rename and a directory sync, except
for a Raft log's version 3 below. A raised
generation is on disk before the batch that raised it is stored or
acknowledged, so a leader this broker has seen replaced is refused after a
restart too, whatever the routing view says by then.

The commit offset is written behind the advance that raised it, so no batch or
replication pass waits on this file. Under `FsyncMode::OnCommit` the write
starts at once, and one write in flight carries every advance made while it
runs, so a busy shard writes it far less often than once per batch. A Raft
log is the exception: its commit index moves on almost every entry, so it is
written at most once a second whatever the mode, and after a crash it can read
back up to about a second older than what the log had committed. Under
`Periodic` and `None` it is written at most once a second, as its records are
written behind too. In every mode it is written with a raised generation and at
shutdown, and a write that fails is retried once a second until it lands,
without waiting for another batch: an idle shard sends none.

Read back behind after a crash, it permits *more* truncation than it should:
records committed since are unguarded until the leader's next batch carries the
offset again. It is never read back ahead. Why that is acceptable is in
`docs/replication-design.md`, "Divergence and truncation".

A Raft log writes version 2 once a committed id has been saved. It adds the
generation of the committed record before the checksum:

```text
24   8  committed    u64  generation of the record at commit - 1, never zero
32   4  crc          u32  crc32 over bytes 0..32
```

Every other log, and a Raft log with no committed id yet, writes version 1,
so those files are unchanged for older builds.
See "Records as Raft entries" above for how an open uses the generation.

From its first saved committed id on, a Raft log writes version 3 instead:
two slots, at bytes 0 and 4096, each in a block of its own. The file is
created whole through a temporary as above. After that, a write overwrites
the slot that does not hold the highest sequence, in place, with one
higher, and syncs only the file's data. The size and blocks never change,
so the write needs no rename, no directory sync and no journal commit.
An open reads the slot that decodes with the higher sequence. A torn write
damages only the slot it was writing, which holds an older state, so the
open reads the state before it, which was synced. A file where neither
slot decodes fails the open. A build that predates version 3 cannot read
it.

```text
 0   4  magic        u32  "FLRS"
 4   2  version      u16  3
 6   2  flags        u16  bit 0: retention held at the commit offset
 8   8  generation   u64  highest generation accepted
16   8  commit       u64  one past the last record known committed
24   8  committed    u64  generation of the record at commit - 1, zero if none
32   8  sequence     u64  rises by one per write
40   4  crc          u32  crc32 over bytes 0..40
```

The flags were a reserved zero before the hold was recorded, and no build
checked them, so a file without the flag reads as not held and an older build
reads a file with it unchanged. The hold is written when replication turns it
on or off (`DiskLog::hold_retention_at_commit`), or when the log opens under a
`LogConfig::retention_hold` that differs from it, and restored at open, before
retention starts; see `docs/durable-storage.md`, "Retention".

**Unlike `epochs`, this file is authoritative.** Nothing in the log can rebuild
it, and reading a damaged one as zero would accept any leader, so a file that
is present and does not decode fails the open. Absent reads as zero: nothing
accepted, nothing known committed. Cache and counter compaction leave it
alone: they trim segments in place and never replace the directory.

A truncation or rebuild that would discard a record held below the commit
offset is refused with `StorageError::BelowCommit`; see
`docs/replication-design.md`, "Divergence and truncation".

The one thing that lowers the commit offset is a restore to a backup point
(`DiskLog::restore_to`), run offline against a copy: it writes the lowered
offset here first, then cuts the log to it. See `docs/durable-storage.md`,
"Restoring to a backup point".

## `engine`: which engine writes the directory

A stream shard runs on one of two engines, the hybrid or a Raft group, and
the two must never open each other's directory. A Raft log holds entries
above its commit index that no majority agreed on, and the hybrid would read
them as its own records. The segments do not say which engine wrote them, so
a Raft shard's directory holds an `engine` file with the one line `raft`.

- `engine_marker::claim_for_raft` writes it before the shard's log is opened
  for the first time: a temporary file, fsynced, renamed, then the directory
  fsynced. No entry is written to an unmarked directory. It refuses a
  directory that holds segments and no marker, because the hybrid wrote those.
- Every open without `LogConfig::raft_log` refuses a directory that holds the
  marker.
- Any other content is refused by both: a newer build wrote it.

The switch's seal (`docs/per-shard-raft.md`, "The seal on the hybrid side")
writes two things. Its generation-start record has a longer payload: the
generation, the four bytes `SEAL`, a version byte (`1`), the seal's start,
the 32-byte digest of the records from the start to the record, and for the
dead-letter log and then the group-cursor log a start, an end and a digest,
149 bytes in all, big-endian. A reader that takes the generation from the
first eight bytes reads it as before. And each copy that takes the seal
writes a `switch-seal` file in the shard's directory: the magic `FLSP`, a
version (`1`), the generation, the sealing copy's 16-byte storage id, a
claimed flag (`0` or `1`) and a CRC-32 over the rest, 35 bytes. It is
written as the ballot is (a temporary file, fsync, rename, fsync of the
directory). One that does not decode fails the open: it cannot be rebuilt.

> `crates/server/felix-storage/src/disk_log/switch/seal/tests.rs`.

A directory the hybrid wrote becomes a Raft log only through the switch to
Raft (`docs/per-shard-raft.md`, "Moving a shard from the hybrid to Raft").
Its marker has a second line, `base <G> <N>`: the seal's generation and the
offset of its generation-start record. `disk_log::switch::start_voter`
writes it last, after the member's snapshot, purged id, vote and commit, so a
directory with this marker holds all of them and one without it is started
again from the beginning. A second start from another base is refused. A
build that predates the line refuses the directory as a newer build's.

> `crates/server/felix-storage/src/disk_log/switch/tests.rs`,
> `a_crash_before_the_marker_starts_the_voter_again_with_the_same_result` and
> `a_member_never_starts_from_a_second_base`.

The hybrid writes no marker, so a directory from before the file existed
opens as it always did. A metadata store's log is a Raft log with no marker:
nothing else ever opens its directory.

> `crates/server/felix-storage/src/disk_log/engine_marker/tests.rs`,
> `a_raft_directory_is_refused_by_the_hybrid`,
> `a_hybrid_directory_is_refused_by_raft` and
> `an_unknown_engine_is_refused_by_both`.

## `raft-purged`: a Raft log's last purged id

A Raft log (`LogConfig::raft_log`) that has purged entries holds a
`raft-purged` file: the index of the last purged entry and the generation
that stands for its term (the term plus one).

```text
 0   4  magic        u32  "FLPG"
 4   2  version      u16  1
 6   2  reserved     u16  zero
 8   8  index        u64  index of the last purged entry
16   8  generation   u64  that entry's term plus one, never zero
24   4  crc          u32  crc32 over bytes 0..24
```

Written through a temporary, an fsync, a rename and a directory sync, before
the purge deletes any segment. A purge that ends inside the log returns once
the file is on disk and unlinks the sealed segments wholly at or below
`index` behind it, oldest first, each unlink made durable before the next.
A crash part way leaves those segments. Their records are not entries,
the open ignores them, and the next purge removes them. An unlink that
fails stops the log: the segment is off the log's list by then, and a later
reset would leave it beside the new base. The log's first index is one past `index`,
or the oldest segment's base when that is higher. Records at or below
`index` that remain in a segment are not entries. When `index` is at or
past the log's last record the log is empty, and the purge resets the
segments to start at `index + 1`. After a snapshot install, the records it
drops may be ones the leader never had. A crash between writing the file and
that reset leaves them, so the next open finishes the reset before the log
serves when an install at `index + 1` is still pending in
`producers.forgotten` and the log ends at or below it. A snapshot then never
reads those records as the log's own. The reset removes the producer
snapshot, the head file and any key index snapshot before it drops a record,
since a crash after the drop is not redone and one of them saved at the old
tail could pass for the new log's.

Nothing can rebuild this file, so one that is present and does not decode
fails the open of the Raft log. Absent means nothing was purged.

### Purging past the snapshot

A group whose state machine is rebuilt from its snapshot must never restart
on a log that begins after that snapshot: the entries in between would be
gone. The metadata store's log keeps that from happening
(`RaftLog::purge_hides_past`):

- A purge up to the stored snapshot writes `raft-purged` and removes the
  entries, as above.
- A purge past the stored snapshot removes entries up to the snapshot and
  *hides* the rest. The hidden id is kept in memory only. The log state,
  reads, truncation and the committed id all see it as the purged id, and
  the entries stay on disk. A crash forgets the hidden id and brings the
  entries back.
- The next purge or append removes a hidden id's entries for real once a
  stored snapshot covers it.
- An append must continue the entries on disk, or start right after the id
  in `raft-purged` or right after the stored snapshot when no entry is above
  them. Any other append is a storage error, and it is decided before
  anything is removed, so a refused append leaves the log as it was. A purge
  past the log's end with no snapshot, then an append, is the case this
  refuses: on disk it would leave a hole nothing covers.

A log that holds no entry, no purged id (on disk or hidden) and no snapshot
starts where its first append begins. There is nothing before it to leave a
hole after.

A shard group's log refuses a purge past its snapshot instead
(`RaftLog::purge_within`).

## `raft-reserved`: a Raft copy's reserved index

A Raft copy that has reserved indexes holds a `raft-reserved` file: the
highest Raft index it may report as flushed before it raises the file again.

```text
 0   4  magic        u32  "FLRS"
 4   2  version      u16  1
 6   2  reserved     u16  zero
 8   8  index        u64  the highest reserved Raft index
16   4  crc          u32  crc32 over bytes 0..16
```

A re-form must start above every index that was counted toward a commit.
On a broker whose `fsync_mode` is `periodic` or `none`, a copy will be
able to count an entry once it is written and before it is synced, so a
power cut of a majority can lose committed entries. On any broker, a
re-form can cut a copy back to its saved commit index, below an entry it
fsynced and counted. The reservation is synced before any count above it,
so it bounds them. The design is in `docs/per-shard-raft.md`, "Proposal:
commit on a written majority on relaxed brokers".

Every Raft log writes it, in every fsync mode. An append it does not cover
raises it, synced, to a million entries past the append before the write,
so before Raft counts the append. Every open raises it over the entries
already on disk before Raft sees them, and loads it; a file that does not
decode, or a raise that fails, fails the open. A rotation also writes it,
when the copies it replaced had one.

A rotation that carries a reservation first writes an empty
`raft-reserved-carried` beside it, synced the same way. A copy's own
reservation and a carried one hold the same bytes, and only a carried one
means a group reached the shard before: a copy whose broker died between
its first raise and its first entry's fsync holds a reservation and no
entry, and no group reached it. A copy with the mark and no entry yet does
not answer that it is blank (`docs/per-shard-raft.md`, "Re-forming a
group"). The mark is never removed; once the copy
holds an entry from a group it no longer matters.

A build of `main` from after `raft-reserved` (#2609) and before this mark
carried reservations without it, so a copy it rotated and that holds no
entry yet reads as never reached. No released build has either file. Wipe
the data root of such a build, or re-form its Raft shards, before
upgrading.

Written through a temporary, an fsync, a rename and a directory sync. A
rotation reads the highest reservation of the old directory and every kept
directory of the shard (a re-form reads the same set, including the
current directory's own file), and writes it into the new directory before the
copy file, so a directory with a copy file always carries what it replaced,
and a crash before that leaves a directory the next open rotates again. A
kept directory whose reservation is above the current copy's is never
reclaimed.

Nothing can rebuild this file, so one that is present and does not decode
is an error for the rotation, for the reclaim pass and for the re-form's
reads. Absent means the copy never reserved anything. What a damaged file
stops depends on where it is:

- **In a kept directory.** The next rotation of that shard fails, and
  reclaim holds that kept directory as unreadable. Every line the broker logs for a
  held kept directory carries a `held` field ending in
  `raft-reserved kept <value>, current <value>`: the kept
  directory's reservation and the current copy's, as that pass read them,
  where a value is a Raft index, `absent` or `unreadable`. A damaged file
  reads as `unreadable`, never as a number. To decide, find the last line
  for that kept directory from before it was damaged, and read the current
  copy's value now:
  - If the current value is at or above the kept one, the current copy
    already covers what the kept file held. Stop the broker and delete only
    the damaged `raft-reserved` file in that kept directory, not the
    directory. An absent file reads as no reservation, and reclaim still
    checks the kept records and removes the directory only once the current
    copy covers them.
  - Otherwise, or if no line shows the kept value whole, or the current
    copy has no `raft-reserved`, the kept value may be lost. Do not guess
    it. Delete the damaged file the same way, then start the copy over, as
    below. The rotation fails on the damaged file, so it has to go first.

  A current file that decodes does not prove the kept value was carried:
  an older build could have rotated without the carry, and the current
  copy then reserved a lower value of its own. Compare the two numbers.
- **In the current shard directory.** The copy does not open, and reclaim
  holds every kept directory of the shard as unreadable, with a warning
  that names the current directory's file. Start the copy over: stop the
  broker and remove only the shard's directory. Leave its kept
  directories (`.kept/<shard directory>.<copy id>`) in place. The next open
  finds no copy and rotates, which carries the highest reservation of the
  kept directories into the new one. The copy comes back under a new copy
  id, as a learner, and catches up from the group. Do it on one broker at a
  time, only while the rest of the group holds a majority, and wait until
  that copy has caught up and is a voter again before starting the next.

A build older than this file counts it as a record and does not carry it, so
going back to such a build after any copy has reserved can lose a
reservation. Its rotation also leaves a kept directory whose reservation is
above the new copy's, and reclaim holds that directory as reserved. A
copy raises its own reservation only as its log grows, so until it passes
the kept one or another rotation carries it, the directory stays on
disk, and the only sign is its line in the held report, which shows both
reservations. A copy takes a reservation from its first open
or append by a build that carries this file, with no fleet gate: no
released build runs Raft shards (the engine is behind the `raft` build
feature), so no older build meets the file. Going back to a build
without it after any copy reserved is unsafe (#2611).

A build that carries this file but reserves only under `periodic` or
`none` leaves an `on_commit` copy unreserved. The first open by a build
that reserves in every mode raises it over the copy's whole log before
Raft counts anything, so an upgraded copy is covered. No released build
has the file at all (above), so only an unreleased build can leave such a
copy.

## `raft-floor`: a Raft stream copy's carried floor

A Raft stream copy that installed a purge snapshot holds a `raft-floor`
file: the highest floor it has served, with the trim that set it.

```text
 0   4  magic        u32  "FLFR"
 4   2  version      u16  1
 6   2  reserved     u16  zero
 8   8  offset       u64  where the trim record that set the floor sits
16   8  floor        u64  reads below it are refused
24   4  headers_len  u32
28   n  headers      the trim's headers, returned with a refused read
28+n 4  crc          u32  crc32 over bytes 0..28+n
```

An install drops the log below the snapshot, and with it the trim record
behind the copy's own floor, so the floor moves here first. The file only
goes up: a write below the stored floor keeps the stored one, and each write
is synced before the snapshot is stored. Nothing can rebuild it, so a file
that does not decode fails the open. A copy serves the higher of this floor
and the one its trim records set; on a tie the carried floor's headers win.
A different version is refused, never misread.

### The purge snapshot (`FLSP`)

A stream snapshot written for a purge is laid out under its own magic, so
a build that predates purges refuses it instead of reading it as cut
batches. It travels in the snapshot message and is stored in
`raft-snapshot`.

```text
 0   4  magic        u32  "FLSP"
 4   4  crc          u32  crc32 over the body
 8   4  cuts_len     u32
12   c  cuts         the cut batches, as `producers.forgotten` lays them out
 .   8  offset       u64  the carried trim's offset
 .   8  floor        u64  the carried floor (the one a member installs against)
 .   4  headers_len  u32
 .   n  headers      the carried trim's headers
 .   -  groups       the group table, to the end
```

## `raft-epoch`: a Raft copy's group epoch

A group re-formed by the operator starts a new group epoch, and every copy
in it keeps a `raft-epoch` file: the stream incarnation and, for each
re-form its log went through, where that epoch began. A copy without the
file is at epoch 0. A re-form start writes it, and a rotation carries the
newest one among the directory and its kept copies into the new copy
before its copy file, so a copy keeps its epoch across a power cut or a
restore. Two copies can still lack it: a learner placed fresh into a group
past epoch 0, and a directory restored from a backup older than the
group's epoch. Their epoch is unknown: the broker sends neither a floor
report nor a copy id for one while the control plane's record is past
epoch 0, so it does not become a voter. Before a fresh learner's member
opens, the broker writes the file from the control plane's recorded bases,
but only into a directory holding nothing but its copy id and an empty
log, with no stop marker or kept copy. See `docs/per-shard-raft.md`, "A
copy's group epoch".

```text
 0   4  magic        u32  "FLEP"
 4   2  version      u16  1
 6   2  epochs       u16  E, the copy's group epoch
 8   8  incarnation  u64  the stream incarnation
16  40  base 1..E    one per epoch, in order:
          0   1  flags        u8   1 when the base holds an entry, else 0
          1   7  reserved          zero
          8   8  base index   u64  the base's last log id: index,
         16   8  base epoch   u64    group epoch
         24   8  base term    u64    and term
         32   8  first index  u64  the epoch's first index
16+40E 4  crc          u32  crc32 over every byte before it
```

A record carries its term but not its epoch, so the epoch of the entry at
an index is derived from these bases: in a copy at epoch E, it is the
highest epoch e at or below E whose first index is at or below the index.
An index from epoch e's base end up to its first index is a gap that no
record takes; see [Gap segments](#gap-segments) for how a voter's log
holds it. Below every base, it is epoch 0. Log ids are compared by
(epoch, term), then index, so every term of an epoch is above every term
of an earlier one.

Written through a temporary, an fsync, a rename and a directory sync. A
rotation moves it into the kept directory with the rest of the copy. One
that does not decode fails the re-form's reads, and so does one whose
reserved bytes are not zero, whose first index is below its base's end,
or whose base n + 1 ends on an entry of an epoch above n. A kept copy whose file
names another incarnation vouches for nothing in a re-form; its
reservation still counts.

## `rotated-by`: why a kept copy was rotated

A rotation that moves a shard directory into `.kept/` writes one word into
it: `power-cut <copy>\n`, where `<copy>` is the copy id the rotation
minted in 16 hex digits, or `restore\n`. A log below its log mark is
`power-cut`. So is a copy minted under the storage id a relaxed crash
rotated away, when the root set that id's marks aside
(`raft-marks-before-<id>`), the marks name the copy's id, and its vote is
at or above its vote mark. A `power-cut` speaks only for the copy it names: a later rotation
of an empty or wiped directory keeps nothing, so a re-form must not let
an older power cut vouch for the copy after it. The vote mark is checked first, so such a copy still holds
the newest vote it took, and a re-form may read it to learn how high the
group's terms went. Every other reason (no copy file, another storage id,
no marks or another copy's, a vote below its mark, a poisoned log, a copy a
re-form stopped) is
`restore`, since the directory can hold an older vote than one the copy
gave, or less than it reported.

It is written and synced after the rename, so a crash leaves a kept
directory without it, never a live directory with one. A missing file
reads as `restore`, which covers every kept directory from before the
file existed. Any other content is an error for the re-form's reads.

## `raft-marks-before-<id>`: the marks a relaxed crash kept

A machine crash of a relaxed run rotates the root's storage id, and every
rotation removes `raft-marks`. When the start finds the mark log at or
above every copy of its root sequence kept outside the root for the old id
(the run witness's and the control plane's), with at least one such copy,
it renames the log to `raft-marks-before-<id>` instead, where `<id>` is the
old storage id in 32 hex digits. The bytes are the mark log's, unchanged.
The rename is synced before the new id is written.

A copy minted under `<id>` is judged against these marks when it opens:
its copy id and vote, as an open under the same id judges them. Only the
newest such file is kept, and every other rotation removes it. A file that
does not read is ignored, and those copies rotate as `restore`. See
`docs/per-shard-raft.md`, "A relaxed crash keeps the marks it can vouch
for".

## `raft-stopped`: a copy a re-form stopped

A re-form's `apply` writes `stopped <epoch> <last>\n` into a shard
directory before it reads the copy's report, and syncs it. `<epoch>` is the
copy's group epoch and `<last>` the index of its last entry, both in
decimal, or `-` for a copy with no entry. A copy with no `raft-epoch` is
stopped at epoch 0. While the copy's `raft-epoch` is still at that
epoch, no member opens on the directory. It opens only as a new copy id,
after a leader is heard committing past `<last>`, and the rotation moves the
directory with the marker into `.kept/`. A marker for an older epoch is
spent: a re-form started the copy in a later one. Any other content is an
error, since it may stop the copy. See `docs/per-shard-raft.md`,
"Re-forming a group".

## `raft-snapshot`: a Raft group's snapshot

One snapshot: the last entry it covers, the caller's metadata and the data.

```text
 0   4  magic        u32  "FLSS"
 4   2  version      u16  1
 6   2  reserved     u16  zero
 8   8  index        u64  index of the last entry covered
16   8  generation   u64  that entry's term plus one; zero when the
                          snapshot covers nothing (index is then zero)
24   4  meta length  u32
28   8  data length  u64
36   4  crc          u32  crc32 over bytes 0..36, the metadata and the data
40      metadata, then data
```

Written through a temporary, an fsync, a rename and a directory sync. The
id, the metadata and the data change in that one rename, so a reader never
sees one snapshot's data under another's id. A snapshot that covers less
than the stored one is not written. A file that does not decode, or whose
lengths do not add up to the file's, fails the open: the log below the
snapshot may be purged, so it cannot be read as "no snapshot". The same
goes for a file of another format version or with its reserved bytes set,
even with a correct checksum. A
`raft-snapshot.tmp` left by a crash is never read, and the next open deletes
it. A snapshot received from another member is written to
`raft-snapshot.recv`, in this same format, and renamed over `raft-snapshot`
once it is whole and its checksum matches. It has its own name because a
local build can finish while a receive is in flight. The open deletes a
`raft-snapshot.recv` a crash left, and it is never read.

A stream shard's snapshot data is empty, or the cut batches alone in the
`producers.forgotten` layout, or, once the shard has group writes, both
together. The cut batches here are the file's first list, followed by the
tombstones (count u32, then producer_id, sequence, last, u64 each) when there
are any, all under the one crc. Without tombstones the bytes are the older
layout, so a member that predates them reads every snapshot a log with no
tombstones sends. A member that predates them refuses the install of one with
tombstones: the data does not parse.

```text
0   4  magic          u32  "FLST"
4   4  crc            u32  crc32 over the rest
8   4  cuts length    u32  zero for none
12     cut batches (producers.forgotten layout), then the group table to the end
```

The group table is the shard's consumer groups as of the snapshot's last
entry (`felix-broker`, `GroupTable::encode`). A reader refuses names or
offsets out of order, so one table has one encoding. It reads version 3
only. Versions 1 and 2 carried no acks above the cursor, so reading one as
"no acks" could redeliver acked records. 0.8 starts fresh, so a snapshot
with an older table, such as one v0.8.0-preview.1 wrote, is refused and the
shard must be recreated.

```text
u8   version (3)
u64  last group entry applied
u64  latest delete
u32  groups, then per group in name order:
  u32  name length, then the name (UTF-8)
  u64  term, u64 index, u8 by (0 hydrate, 1 seek)    creation token
  u64  cursor
  u32  dead letters, then each u64, ascending
  u32  redriven, then each u64, ascending
  u32  acked above the cursor, then each u64, ascending
  u32  claims, then each ascending by offset:
    u64  offset, u32 attempts, u64 visibility in milliseconds
    u8   1 if a named member holds it, else 0
    u32  principal length, principal, u32 name length, name   (if named)
```

## `member`: a metadata store's member file

The control plane's metadata store keeps one small file beside its Raft log
and its snapshot. It says which cluster the store belongs to, whether the
member's vote is withheld, and carries two marks the upgrade from redb
uses. The control plane runs on this store from 0.8; the design is in
[metadata-raft-design.md](metadata-raft-design.md#moving-to-the-segment-store).

The snapshot's metadata is JSON: the last log id as a term
and an index, and the last membership with the id of its entry. The data is
the state machine's bytes as they are. A membership entry's payload in the
log is the same JSON membership.

A member's data directory (`FELIX_RAFT_DATA_DIR`) then looks like this:

```text
raft.redb          ← an older release's store, or the stub a conversion leaves
store/
  member           ← this file
  formation        ← who set out to form the group (below); absent at first
  raft-snapshot    ← the snapshot, in the format above
  log/             ← the Raft log, a segment log with a raft-purged file
```

```text
 0   4  magic              u32  "FLMB"
 4   2  version            u16  1
 6   2  flags              u16  bit 0  vote withheld
                                bit 1  converted
                                bit 2  started
 8   2  cluster id length  u16  never zero
10   4  crc                u32  crc32 over bytes 0..10 and the cluster id
14      cluster id, UTF-8
```

What the fields mean:

- **Cluster id.** The store belongs to one cluster for good. The store is
  opened with its cluster id, and an open with another id is refused and
  writes nothing. A file with no id fails the open.
- **Vote withheld.** The member rejoined with an empty store and may have
  forgotten a vote, so it must not vote or campaign until it has caught up.
- **Converted.** The conversion tool built this store from a redb store.
- **Started.** The member has started on this store at least once, so it
  may have voted or acknowledged in the new group. The mark is on disk
  before the Raft node exists.

Every change replaces the file: a temporary, an fsync, a rename and a
directory sync, all before the change returns. A crash leaves the old file
or the new one. If a write fails, the file may be either, so every later
change fails too and the member has to stop.

Nothing can rebuild this file. One that fails its checksum, has another
length than its header says, is another format version, or sets a flag bit
this build does not know fails the open. It is never read as "no file",
which would give a withheld vote back and forget that the member started.

A store is created whole. The open builds it under a temporary name,
`store.tmp`, with the member file and an empty `log/` inside, renames it to
`store`, and syncs the data directory, all before the open returns. So the
member file names the cluster before anything can open the log, and a crash
leaves no store or a whole one. A `store.tmp` left by a crash is not the
store, and the next open builds it again.

A `store/` without a member file, or without `log/`, lost something after it
was created, maybe the member's vote, which lives in the log. The open and
the start decision both refuse it. A `member.tmp` left by a crash is never
read, and the next open deletes it.

### `formation`: who set out to form the group

Before a member casts its first vote in a new group, it writes a mark to its
own store and every other member records its id. A member that a peer has
recorded and that holds no mark has lost its volume. Before it votes it also
sets the reached flag, so a member that holds the flag and has a blank log
lost its log, which is a directory of its own. The rules are in
[metadata-raft-design.md](metadata-raft-design.md#forming-the-group). On
this store the mark, the flag and the records live in one file beside the
member file:

```text
 0   4  magic     u32  "FLFM"
 4   2  version   u16  1
 6   2  flags     u16  bit 0  forming: this member's own mark
                         bit 1  reached: the member has voted from this store
 8   2  id count  u16
10   4  crc       u32  crc32 over bytes 0..10 and the ids
14      ids, u64 each, ascending, no repeats: the members this one recorded
```

A new store has no such file, which reads as no mark and no records. The
first mark or record creates it. It is written like the member file, under
the same lock: a temporary (`formation.tmp`), an fsync, a rename and a
directory sync before the change returns. Neither flag is ever cleared and
an id is never removed.

A file that fails its checksum, has another length than its count says, is
another version, sets an unknown flag or lists its ids out of order fails
the open. Read as "no file", it would forget a record that another member's
vote depends on. A failed write of this file or of the member file stops
every later change of both.

Releases that kept the store in redb held the same values as the
`forming`, `formed` and `reached` keys of its meta table.

### `lock`: one holder at a time

Each open writes the member file from its own copy, so a second one would
undo the first's changes, and two writers on one log would corrupt it. The
open takes an exclusive, non-blocking `flock` on `store/lock` before it
reads the member file, and unlocks it when the store is dropped. A second
open fails with "resource busy", whether it comes from the same process,
another process, or through a symlink. The kernel releases the lock when the
holder exits, so a crash leaves nothing to clean up.

The file is empty and is not part of the store's state. One that is missing
is created. On a platform without `flock`, and on the simulator's in-memory
filesystem, the claim is kept in the process instead.

The lock lives as long as the log and the snapshot store do: both hold it
too, so a clone that outlives the store (after an error, a failed shutdown,
or a snapshot build openraft did not wait for) keeps the store locked while
it can still write. A clean shutdown closes both before it lets the lock go,
so an append or a snapshot install through a clone left over fails instead
of writing into a store another process may have opened.

A first start also takes an exclusive `flock` on the data directory while it
builds the store, so two first starts do not share `store.tmp`. The one that
comes second finds the store built and opens it, or is refused as busy.

`flock` is only as strong as the filesystem. On Linux NFS it is emulated with
byte-range locks, which belong to the process: two opens in one process do
not exclude each other, and closing any descriptor of the file drops the
lock. Keep the data directory on a local disk.

The store's log is a Raft log, so its directory, `store/log`, is locked
too, by the log itself ("Records as Raft entries", above).

### Opening the store

`MetadataStore::open` is the one way to open a member's store. In order:

1. It decides the start (below). A refusal writes nothing, not even an
   empty `store/`.
2. It opens the member file, creating the store if there is none, and takes
   the lock.
3. It opens `log/` as a Raft log that is fsynced on commit. Neither is a
   setting. A saved committed id whose index holds another term's entry
   refuses the open: the id was saved for some other log, and a restart
   must not apply entries up to it. The id is left on disk, so the next
   open refuses too. The exception is an id past the recovered log: it is
   lowered to the log's end first (see "The commit offset is lowered"
   above), so it names no entry and refuses nothing. (A shard group's log takes nothing as committed
   instead and opens.)
4. It opens the snapshot and refuses a log whose `raft-purged` id is past
   it: that log has lost entries.
5. If the log holds no vote, no record and no purged id (a *blank* log) and
   a snapshot is stored, the log was lost and the vote with it. The open
   sets the vote-withheld flag before it returns. A blank log with no
   snapshot is reported to the caller as "no Raft state". A member that
   crashed right after its started mark looks like that too, so the started
   mark alone never means the log holds a vote.
6. If the snapshot covers the log's last entry, it empties the log so that
   it starts right after the snapshot. A snapshot install ends with that
   purge, and a crash before it leaves it for the open.

### Whether a member may start

The service decides from the names in the data directory and this file. It
never opens `raft.redb`, and it decides before it writes anything, so a
refusal leaves the directory as it was.

| `raft.redb` | `store/` | The service |
| --- | --- | --- |
| either | present, without a member file that decodes or without `log/` | Refuses to start. |
| absent | absent | Starts as a new member. |
| absent | whole | Starts on the store. |
| present | whole, with the converted mark | Starts on the store. The file is the conversion's stub. |
| present | absent, or whole without the mark | Refuses to start and names the conversion tool. |

A new member has nothing on disk that says it ever ran, which is also what a
member that lost its whole data directory looks like. Such a member may have
voted in a term it no longer knows, so one that joins a running cluster
starts with its vote withheld. A member that starts on its store reads its
started mark from the member file.

A name that cannot be examined, for example for lack of permission, is a
refusal too. It is not read as absent.

## `ballot`: whom the generation was accepted from

Beside `replica`, once a broker that keeps ballots has accepted a generation
from a named leader: that generation and the leader's node id.

```text
 0   4  magic        u32  "FLBL"
 4   2  version      u16  1 or 2
 6   2  leader_len   u16  at most 1024
 8   8  generation   u64  the generation the leader was accepted at
16   1  flags        u8   version 2 only; bit 0 = committed, other bits 0
16+f n  leader       utf-8 node id, leader_len bytes (f = 1 in version 2, else 0)
...  4  crc          u32  crc32 over every byte before it
```

Version 2 adds `flags`. Its one bit says the vote is committed: a majority
granted it, which is what openraft's `Vote::committed` records. A ballot
without that bit is written as version 1, so only a committed vote produces a
version 2 file. A broker's own logs can save a committed vote only past the
same fleet gate as segment format v9 (see [Generations](#generations)), and
nothing in a broker commits a vote yet. A Raft log saves one whenever
openraft hands it one (see [Records as Raft entries](#records-as-raft-entries)).
A
build that predates version 2 reads only version 1, so it refuses a version 2
file at open (the file "does not decode") and never ignores or rewrites it.
The refusal comes after the open's first repairs (torn-tail recovery, the
durable mark, a retention-hold change to `replica`), which are in formats both
builds read, so the newer build still opens the shard afterwards.
A version newer than the build reads fails the open with a message naming a
newer build. The crc is checked first, so a damaged version field reads as
damage, not as a newer format. An unknown flag bit, or the committed bit with
an empty leader, does not decode.

The mark belongs to the vote in the same file, so it is on disk exactly when
that vote is. The open reads it only when it takes the ballot's leader: a
ballot behind `replica`, or behind a newer `replica-set`, belongs to an older
generation, and the shard opens with no leader and no mark.

Written the same way as `replica`, and before it when a generation is raised,
so the ballot is on disk before anything from that leader is stored or
acknowledged. At the accepted generation only that leader is answered; see
`docs/replication-design.md`, "Ballots". On open, a ballot at the generation
in `replica` names its leader, one ahead of it is a raise whose `replica`
write has not happened yet and its generation is taken, and one behind it, or
none, names no leader. A Raft log's vote (`DiskLog::save_vote`) relies on
that: it writes only the ballot at a new generation, and the next commit write
carries the generation into `replica`, so a vote costs one file's fsyncs
(issue #2317). A file that is present and does not decode fails the open, as
`replica` does. A separate file so that a build that predates ballots ignores
it and still opens the shard.

An empty leader (`leader_len` 0) is a generation given up: a broker back from
a crash that may have cost it records it acknowledged writes it over its own
ballot, so no leader is accepted at that generation, this broker included,
and only a newer one replaces it (`DiskLog::give_up_generation`; see
`docs/replication-design.md`, "A leader's own crash").

## `replica-set`: the replicas this one counts

Beside `ballot`, once a broker that keeps replica sets has recorded the set of
an assignment: the assignment's generation, its members, and while a change of
set is pending the set being left.

```text
 0   4  magic        u32  "FLRS"
 4   2  version      u16  1
 6   2  flags        u16  bit 0: a set being left follows;
                          bit 1: a wiped mark follows;
                          bit 2: earlier sets follow; other bits must be 0
 8   .  set          the current set
 .   .  leaving      the set being left, only when flags bit 0 is set
 .   .  wiped        this copy's wiped mark, only when flags bit 1 is set:
                       2  node_len   u16  at most 1024
                       n  node       utf-8 node id the copy answers as
                       1  learner    u8   1 while still a learner, else 0
 .   .  earlier      only when flags bit 2 is set: a count (u16, 1 to 16),
                     then that many sets, newest first
 .   4  crc          u32  crc32 over everything before it
```

Each set is:

```text
 0   8  generation   u64  the assignment's generation
 8   2  count        u16  at most 64
10   .  members      count entries, each:
                       2  node_len   u16  at most 1024
                       n  node       utf-8 node id
                       1  flags     u8   bit 0: a storage id follows;
                                     bit 1: learner; bit 2: wiped;
                                     other bits must be 0
                      16  storage    the storage id the fence counts the member
                                     under, only when flags bit 0 is set
```

A learner is listed but not counted: it is re-admitted to the set and not yet
caught up, so it does not vote and no majority includes it.

Only a copy sets the wiped bit, on its own entry, when it finds it lost what it
held. It tells a wiped learner from a staged one, and outlasts the learner bit
until the copy's group logs have caught up too. The file keeps the mark a
second time, in the `wiped` section, apart from the member lists. A newer set
can list the copy only as leaving, or not at all, and name it again later; the
section survives all of those, and each newer set that lists the copy gets the
mark copied onto its entry. Only re-admission ends it. A build that predates
the mark refuses the file, as it would any unknown flag; brokers set it only
once `joint_fence` is finalized and the build allows it.

The earlier sets are older sets a fence may still need a majority of: sets
of generations this log holds no record of, and the sets their fences were
leaving. Accepting a newer set carries the kept ones forward until the log
durably holds a record of the set being replaced, so they are dropped only on
evidence that a later generation opened. They are newest first, each is older
than the current set, and none names the same members as another kept set;
a file breaking any of that is refused. A raise that adds a set is refused
once the file would hold more than 17 distinct sets, counting the current set
and the set being left, so a raise naming only kept sets always fits. A file without them is byte for byte what an older
build writes; a build that predates them refuses a file that has them, which
fails the open. Brokers write them only once `joint_fence` is finalized, so
a fleet that can still roll back has none. The one exception is a replica
that restarted and has not yet learned whether it is: it keeps them, since
dropping sets a finalized fleet needs is unsafe, and drops them at its next
set once it learns the feature is off.

A set is refused, on write and on read, when it lists a node id twice or a
storage id twice, or when the set being left is not older than the current one.
Each write has a temporary of its own (`replica-set.tmp.<pid>.<n>`), so
concurrent writes never share a file; two to one shard leave whichever renames
last, and the caller orders them. The open removes leftover temporaries.
Writing is blocking and meant for `spawn_blocking`.

Written the same way as `ballot`: a temporary file next to it,
fsynced, renamed into place, then the directory fsynced. A crash leaves the old
set or the new one, and a leftover temporary is never read. The write returns only after all of that, so a replica that
answers at a set afterwards has made a promise that survives a restart. The
pending set is cleared by writing a set without it.

A missing file means no set was ever recorded: a shard from a build that
predates it, or a new one. A file that is present and does not decode, whether
by checksum, a bad flag or count, a duplicate member, a truncation, or bytes after the last
member, fails the open, as `ballot` does: it cannot be rebuilt from the log,
and reading it as no set would let the replica count the wrong majority. A
separate file so that a build that predates it ignores it and still opens the
shard.

Nothing reads or writes it yet. The replica's set checks will, as described in
`docs/replication-design.md`, "Electing without the control plane".

## `offload.manifest`: segments with a copy in the object store

A stream shard whose broker runs with offload on (see `docs/durable-storage.md`,
"Tiered storage: offload") holds an `offload.manifest`: one entry per sealed
segment with a verified copy in the object store, ordered by base offset.

```text
 0   4  magic        u32  "FLOF"
 4   2  version      u16
 6   2  reserved     u16
 8   4  count        u32  entries that follow
12      entries, each:
         0   8  segment id      u64
         8   8  base offset     u64
        16   8  last offset     u64  inclusive
        24   8  size            u64  bytes in the object, the segment's valid bytes
        32   8  oldest          u64  timestamp_micros of the first record
        40   8  newest          u64  timestamp_micros of the last record
        48   4  checksum        u32  crc32 over the object's bytes
        52   2  key length      u16
        54   n  key             UTF-8 object key
 end-4   4  crc          u32  crc32 over every byte before it
```

A key is `<node id>/<shard directory name>/<base offset>-<segment id>.segment`,
with both numbers zero-padded to 20 digits. The node id keeps replicas of one
shard apart when brokers share an offload directory. Entries written by
0.6.0-preview.3 have keys without it and are read as they are: an entry names
its object by the full key, never by recomputing it.

Entries never overlap. Gaps between them are allowed: a segment retention
deleted while offload was off was never copied. Written through a temporary,
an fsync, a rename and a directory sync, and always before the local segment it
records is unlinked.

**This file is authoritative.** Once a segment's local file is gone, the entry
is the only record that its records still exist, so a manifest that is present
and does not decode fails the open. Absent reads as empty. A truncation drops
the entries holding offsets at or after the cut, and a reset drops them all,
both before any segment is touched.

## `producers`: the producer snapshot

Each idempotent producer's place in the log is derived from the marks: for
every producer, the newest sequence held and where its recent batches landed,
plus a batch still waiting for records and, per producer, a batch that was
cut short. Each remembered batch also carries a
digest of its payloads, which is how a leader tells a re-send from a different
batch under the same sequence (see `docs/protocol.md`, "Idempotent producers"). Replaying the whole log on every open
would make opening a large shard slow, so the state is saved at each rollover,
as of the new segment's base offset, once the retired segment is sealed.

```text
 0   4  magic        u32  "FLPS"
 4   2  version      u16  4 (1 to 3 are still read; see below)
 6   2  reserved     u16
 8   8  as_of        u64  the state covers every record below this offset
16   4  producers    u32
20   4  body_crc     u32  crc32 over what follows
24   1  open              1 when a batch is waiting for records, then one `partial`
     4  cuts         u32  then cuts × partial
     4  forgotten    u32  then forgotten × { producer_id u64, sequence u64 }
     4  evicted      u32  then evicted × { producer_id u64, sequence u64, next u64 }
     4  carried      u32  then carried × { producer_id u64, sequence u64 }
     …  producers × { id u64, last_sequence u64, batches u16,
                      batches × { first u64, last u64, pieces u32, digest } }

partial = producer_id u64, sequence u64, len u32,
          has_first u8 (0 or 1), first u64 (0 when absent),
          held u32, next u64, pieces u8 (0 or 1), digest
digest  = present u8 (0 or 1), value u64 (0 when absent)
```

A `partial` is a batch the log holds some records of and not all. `held` is
the position its next record has, `next` is one past the offset of the last
record held, and `pieces` says whether a batch piece has continued it. The
one in `open` is at the tail and may still be continued in place. A cut one
was followed by a record that did not continue it; each producer has at most
one, its newest batch, and it stays until the producer opens a batch again or
the last record held of it leaves the log. Only pieces finish a cut batch.

`has_first` is 0 for a batch that cannot be finished: the log no longer
holds its first record, or its pieces do not follow one another. Such a batch
has no digest. It is kept so that a re-send is refused instead of being taken
as a new batch, which would write the records still in the log a second
time. A batch held whole whose first record has left the log, with pieces of
it still there, is kept the same way, with `held` equal to `len`.

A `forgotten` entry is a cut batch the log no longer holds a record of (a
purge passed its last one) or that went past the 4096 cut batches kept
whole. Only the producer and the batch's sequence are kept: a re-send of that
sequence or an older one is refused with `sequence_expired`, even while the
producer is otherwise unknown, so a cut first batch is not taken as a new
producer's sequence 0. A later record of the producer does not lift it, since
a truncation could still remove that record. It goes when a purge passes a
later batch of the producer, which is committed by then.

A `carried` entry is the part of `forgotten` that committed records below
the log's base account for: what a purge forgot, and what an installed
snapshot carried. It is what this log's snapshot hands on (see "Idempotent
publishes" in `docs/per-shard-raft.md`). An `evicted` entry is a cut batch
that went past the 4096 kept whole, with `next` one past its last record. A
purge past `next` moves it to `carried`; until then it is only this log's.

A held batch's `last` is the offset of its last record, which is not
`first + len - 1` when the batch was finished after a cut. `pieces` is the
batch's length when its later records are pieces and 0 otherwise.

The digest is CRC-64/XZ, chained over the batch's records in order: starting
from 0, each record takes it to `crc64(digest u64 ‖ r u64)`, where
`r = crc64(payload_len u64 ‖ payload)`. For an open batch it covers the
`held` records so far. It is not stored in the records: every replica computes
it from the payloads it holds, on append and when replaying the log, so it is
the same everywhere a batch is. Changing the function is a snapshot format
change.

Version 1 has no digest fields. It is still read, and its batches have no
digest, which a leader treats as matching whatever is re-sent under them: the
answer a re-send got before digests were kept. They age out as the producers
write. Versions 1 and 2 have no cut batches. Their open batch is
`producer_id u64, sequence u64, len u32, first u64, held u32, digest`, and
their held batches are `first u64, len u32, digest`: every batch they
describe is one run. Versions 1 to 3 have no `forgotten` count, and versions
1 to 4 no `evicted` or `carried` counts. All are still read, and the next
snapshot is written as version 5, except that a Raft log ignores one older
than version 5 and rebuilds from the log: it cannot say which cut batches
were evicted, so a later purge would not carry them. A build that predates
version 5 ignores a version 5 snapshot and rebuilds the state from the log. Any other version is ignored, like a damaged
snapshot.

An open reads it and replays only the marks after `as_of`. Those are normally
all in the active segment, which recovery scans in full anyway, so a current
snapshot costs no read at all. A snapshot that is missing, damaged, below the
oldest retained record or past the tail is ignored and the state is rebuilt from
the oldest record. A truncation removes it, durably, before anything is written
past the cut, since it would describe records that were replaced.

It is derived, like the index, so it is written through a temporary and a
rename but not flushed: one lost to a crash costs a longer open.

What is remembered is a function of the log. A producer is known while one of
its batches is in the log; retention that removes the last of them forgets it,
on every replica alike. Each producer keeps its last 64 batches, and past 4096
producers the one whose newest batch is oldest is forgotten. Past 4096 cut
batches the oldest is kept only as a `forgotten` entry, and its producer is
forgotten.

A `forgotten` entry is the one thing that is not a function of the records
left, and the snapshot is neither flushed nor kept across a truncation. So
the entries are also saved in their own file, `producers.forgotten`, beside
the snapshot:

```text
magic  u32  0x464C5046
crc    u32  crc32 of the rest
count  u32  then count × { producer_id u64, sequence u64 }
count  u32  then count × { producer_id u64, sequence u64 }   carried
base   u64  the installed snapshot's base, u64::MAX for none
count  u32  then count × { producer_id u64, sequence u64, last u64 }   tombstones
```

The tombstones are present only when there is at least one. A tombstone is a
producer a purge (or a reset with no snapshot installed) forgot completely:
every batch of it was below the new base. `sequence` is its newest batch and
`last` the offset of that batch's last record. A re-send of that sequence or
an older one is refused with `sequence_expired`; without it, a re-send at
sequence 0 would look like a new producer's first batch and be written
again. A producer whose batch still has pieces past the base gets no
tombstone: it is refused as a cut batch, as a copy that starts at the base
sees it. At most 4096 tombstones are kept, and past that the one with the
lowest `last` goes. A producer whose tombstone went that way and that then
re-sends its sequence 0 is written again: the one case the tombstones do not
cover. Only the native idempotent path is refused: a Kafka producer keeps its
id across an epoch bump and restarts at sequence 0, so its re-send is written
as before (see issue 2702). Tombstones are derived from committed records below the base, so they
are carried like `carried` entries. A hybrid log keeps them too: it reads only
the tombstones from this file and ignores the rest.

A build that predates tombstones reads a file with them as damaged and
refuses to open the Raft log; a hybrid log of such a build does not read the
file at all, and so forgets its tombstones.

The second list is the `carried` entries, and `base` is the base of the
snapshot whose carried batches were taken in last. It is cleared only once
the reset to it has dropped the log, so a reset redone after a crash still
follows the install. A file that ends after the first list, as one written
before these were kept does, carries every entry in it: it cannot say which
were this log's own, and refusing too much is safe, since every copy that
holds or purged the records refuses them too.

It is written through a temporary and a rename, and flushed with its
directory, before a purge unlinks a segment and before a reset drops the
log. A purge or reset that cannot write it fails and removes nothing. Every
open and every rebuild after a truncation merges it into the table, keeping
the higher sequence per producer. A reset forgets every unfinished batch
with a record below the new base, and carries it, unless a snapshot at that
base was installed: then the snapshot's carried batches speak for those
records, and the log's own are dropped. An unreadable file fails the open:
the log cannot say what it held.

A member installed from a snapshot takes in the batches the snapshot
carries. A member caught up by copying segments knows only what the records
it was sent say.

Because pieces name their batch, the same holds for a log read from any
base: a log pruned to an offset and a copy that starts at that offset
remember the same batches, as long as neither bound above was reached.
Cut batches are kept only on a Raft log. On any other log nothing can
finish one, so it is abandoned as before.


## `head`: the trim records' head entries

One entry per trim record the log holds, which is everything needed to derive
the head floor: the floor is the largest among the entries below the apply
bound. Written at each roll once the log holds a v7 segment, as of the new
segment's base offset, after the retired segment is sealed.

```text
 0   4  magic        u32  "FLHD"
 4   2  version      u16  1
 6   8  as_of        u64  the entries cover every trim record below this offset
14   4  entries      u32
18   …  entries × { offset u64, floor u64, headers_len u32, headers }
 …   4  crc          u32  crc32 over everything before it
```

Entries are in ascending offset order. `headers` is the trim record's
payload.

It is derived and never trusted. An open uses it only when the checksum
holds, `as_of` is at or below the tail, and every entry at or above the
oldest retained offset matches the trim record the log holds there; entries
below that offset were deleted with their segments and are dropped. The trim
records after `as_of` are read from the log, from v7 segments only and header
by header, and those in the active segment come from recovery's scan. A
missing, short, stale or damaged file is rebuilt by reading every v7 segment
that way, and the open saves a fresh one. A truncation or reset removes it,
durably, before anything is written past the cut.

Like the producer snapshot it is written through a temporary and a rename but
not flushed: one lost to a crash costs a longer open.

## `keys.idx`: a cache's key index

A cache shard maps each key to the record that currently defines it. That index
lives in memory and is otherwise rebuilt by replaying the whole log when the
shard opens. At the end of each compaction pass, after the trim, it is written
here, and an open loads it and replays only the records past it. Only cache
shards have one.

```text
 0   4  magic            u32  "FXIX"
 4   2  format           u16  1
 6   1  store            u8   0 for a cache (1 is reserved for collections)
 7   8  covered_through  u64  every record below this offset is reflected, none at or past it
15   8  entry_count      u64
23   8  log_bytes        u64  payload bytes of every record below covered_through, live or not
31   4  last_checksum    u32  checksum of the record at covered_through - 1; 0 when nothing is covered
35   …  entry_count × { key_len u32, key, offset u64, version u64,
                        expires_at_millis u64, bytes u32 }
     4  crc              u32  CRC-32C over everything before it
```

Each `key` is a composite key, and entries are sorted by it, compared as bytes:

```text
kind u8 | key_len u32 | key | slot u8 | field
```

Kind 0 is a cache value, which has no slot or field. Kinds 1, 2 and 3 are
reserved for hashes, sets and lists, where slot 0 is the key's metadata and
slot 1 a field. The 28 bytes after the key are the in-memory entry: where the
record is, the version a conditional write compares against, the absolute
expiry (0 for none), and the record's payload length. `log_bytes` carries
compaction's garbage ratio across the restart.

It is derived, so an open checks it against the log before using it, and a
snapshot that fails any check is logged and ignored, and the whole log is
replayed:

- the length and the checksum match, and every key is a cache key;
- `covered_through` lies between the log's oldest offset and its tail. Below
  the oldest offset, a later pass trimmed records the snapshot never saw; past
  the tail, records it did see are gone;
- every entry points at an offset from the log's oldest up to
  `covered_through`;
- the record at `covered_through - 1` has `last_checksum`. Offsets alone cannot
  tell this log from one replication cut back and refilled to the same length.

A truncation removes it, durably, with the producer snapshot, and so does
dropping the cache's index after replication cut its log. It is written to
`keys.idx.tmp`, flushed, renamed over `keys.idx`, and the directory flushed;
the log is flushed first, so the records it covers are on the device before it
is. A temporary left by a crash is never read and is overwritten by the next
pass. Unlike the producer snapshot it is flushed: losing it costs a replay of
the whole log, which is what it exists to avoid.

It shortens an open, not memory: the index is still held whole in memory.


## `durable.mark`: how far the log was synced

A 32-byte file, rewritten in place whenever a flush, roll or seal moves it forward:

```text
 0   4  magic         u32  "FLSM"
 4   2  version       u16
 6   1  mode          u8   0 here; the failed run's fsync mode in `poisoned`
 7   1  reserved      u8
 8   8  segment       u64  segment id the mark refers to
16   8  synced_bytes  u64  bytes of that segment known to be on the device
24   4  crc           u32  crc32 over bytes 0..24
28   4  reserved      u32
```

Recovery reads it before repairing anything. For segment `id`: equal to the
mark's segment, damage at or past `synced_bytes` is a torn tail; newer than
it, anything after the header is; older, the strict rules apply (a sealed
segment was synced whole). The mark is written only after the sync it
describes returns, so it never runs ahead of the device. It only moves
forward: a write that would put it behind the last one, such as a background
roll's seal finishing after a flush that already covered the new segment, is
dropped. Otherwise an idle shard, which never flushes again, would keep a mark
pointing at the new segment's header. Only a truncation or reset moves it
back, and neither runs while a seal is in flight. It is not itself fsynced per flush (that would double the flush cost), so
after a power loss it can lag by the filesystem's writeback delay; it is
synced at open (with its directory entry, so a fresh shard's first segment has
a mark), at clean shutdown and close, and after a truncation or reset. A
missing or corrupt mark reads as absent.

A log that a failed fsync poisons also writes a `poisoned` file of the same
32 bytes and layout, holding the last point a sync reached and, in the mode
byte, the fsync mode of the run that failed: 1 for `None`, 2 for `Periodic`,
3 for `OnCommit`. Any other value reads as a relaxed mode, which keeps the
records. The crc covers the byte. The file is not synced.

The next open of the log reads it before recovery. Under mode 3 it cuts the
log back to that mark and rewrites `durable.mark` to it. Under any other mode
it reads every byte past the mark back and writes it again, then syncs. Either
way it writes the state files again and removes `poisoned` last. A file that
does not decode cuts and rewrites nothing, logs a warning, and still triggers
the rewrite of the state files.

A directory that also holds a `raft-copy` file is not opened this way. The
open is refused and `poisoned` stays, and the copy root moves the directory
aside and starts a new copy (`docs/per-shard-raft.md`, "A poisoned log"
under "Group and member identity").

## `storage-id`: the data directory's identity

One file at the durable root, beside the shard directories, holding 16 random
bytes the broker generates the first time it opens the directory:

```text
 0   4  magic    u32  "FLID"
 4   2  version  u16
 6  16  id       the storage id
22   4  crc      u32  crc32 over bytes 0..22
```

Written to `storage-id.tmp`, synced, renamed over `storage-id` and the
directory synced, so a crash leaves the old id or the new one. Shard discovery
lists only directories, so neither file is read as a shard. A missing file
gets a new id, logged at info. A file that does not decode (wrong length,
magic, version or CRC) is replaced with a new id and a warning, rather than
failing the start. That includes a file a newer version wrote, read after a
downgrade: a new id only makes peers treat the directory as one that
may have lost data, which is the safe reading of damage. See
`docs/durable-storage.md`, "Storage identity".

## `run-state`: whether the last run stopped cleanly

One file at the durable root, beside `storage-id`, in one of two layouts told
apart by length and version:

```text
Version 1, 28 bytes:
 0   4  magic    u32  "FLRN"
 4   2  version  u16  1
 6   1  state    u8   1 = running, 2 = stopped cleanly
 7   1  flags    u8   bit 0: the run acknowledges records before syncing them
                      (FsyncMode::Periodic or None); other bits must be zero
 8  16  id       the storage id the run started under
24   4  crc      u32  crc32 over bytes 0..24

Version 2, 44 bytes, only for a run under way with bit 0 set:
 0   4  magic    u32  "FLRN"
 4   2  version  u16  2
 6   1  state    u8   1 = running
 7   1  flags    u8   1
 8  16  id       the storage id the run started under
24  16  boot     the machine's boot id when the run started
40   4  crc      u32  crc32 over bytes 0..40
```

A broker writes `running` before any store opens and `stopped cleanly` as the
last step of a drain that flushed everything. Both go through `run-state.tmp`,
synced, renamed and the directory synced, like `storage-id`. A relaxed run
with a boot id to name is written at version 2; every other record, a clean
stop included, at version 1, so a release that reads only version 1 still
finds a clean stop. No file means no release that writes it has run here. A
file that does not decode, or names another id than `storage-id` holds, reads
as a crash under a relaxed mode in an unknown boot. A start that finds
`running` with bit 0 set writes a new `storage-id` first, unless the record
is version 2, its boot is the one running now, and, on Linux only, a
`syncfs` of every filesystem under the data directory succeeds; so does one that, with no
file and an id loaded, finds a shard startup would repair.

The first log poisoned in a process, or a stop whose flush failed, rewrites a
version 2 record as version 1 with the same id, through `run-state.tmp` but
not synced: only a process crash has to find it. See
`docs/durable-storage.md`, "Storage identity".

## `registration`: the node's last registration

One file at the durable root, beside `run-state`, holding the node
incarnation the control plane answered at the broker's last registration:

```text
 0   4  magic        u32  "FLRG"
 4   2  version      u16
 6   8  incarnation  u64
14   4  crc          u32  crc32 over bytes 0..14
```

Rewritten after every registration through `registration.tmp`, synced, renamed
and the directory synced, like `run-state`. A cluster member's start rotates
`storage-id` when the control plane's current incarnation for the node is
ahead of this one. No file means no evidence either way. A file that does not
decode reads as older than any registration. An older release neither reads
nor writes it, so a downgrade leaves it as it was. See
`docs/durable-storage.md`, "Storage identity".

## `controlplane.view`: what the control plane last said

One file at the durable root, beside `registration`. It holds the control
plane's answers about the shards this node is in, so a later start can run
from them while the control plane is down. The envelope:

```text
 0   4  magic    u32  "FLCV"
 4   2  version  u16  1
 6   4  len      u32  body length
10 len  body     JSON, below
 ..  4  crc      u32  crc32 over every byte before it
```

The body is a JSON object. A reader ignores a field it does not know, so a
later version can add one with a default, as on the wire.

| Field | Contents |
| --- | --- |
| `node_id` | The node this view belongs to |
| `storage_id` | The storage id, in hex, that the node registered with when the view was written |
| `incarnation` | The node incarnation that registration answered |
| `fleet` | The fleet features the control plane had finalized, by name |
| `routes` | Every shard assignment that names this node as leader, replica, member of a pending set or successor, in the shape the assignment feed sends |
| `nodes` | `node_id`, `advertise_addr` and `region` of each node those routes name, where the node catalog had an address |
| `catalog` | `streams` and `caches`: the catalog entries of the streams and caches those routes belong to, in the shape the catalog feed sends |

The broker writes the file only once it has registered in this process and
taken the registration's features, a routes snapshot and a catalog snapshot.
After that it rewrites the file when the view changes, at most once a second,
and once more at a clean stop. Each write goes to `controlplane.tmp`, which
is synced and renamed over `controlplane.view`, and then the directory is
synced, like `registration`.

The file reads as absent when it is missing, shorter or longer than its
length says, fails its CRC, has another magic or version, has a body that
does not parse, or names another node. A file that reads as absent is
ignored with a warning. It never stops a start. `controlplane.tmp` is never
read. An older release neither reads nor writes the file. See
`docs/durable-storage.md`, "The control-plane view".

## `replaced-storage`: the node was registered under another id

One text file at the durable root, written when the control plane last
registered the node under a storage id other than this directory's, and never
removed:

```text
replaced
storage_id=<hex>
after=<incarnation>
```

`storage_id` is the id the directory runs under from then on, and `after` the
node incarnation the control plane held when the broker found the
replacement. A later replacement rewrites both. Before writing it the broker
removes `controlplane.view` durably, so a view beside the marker was written
after it. The incarnation alone could not tell: the control plane counts a
deleted node's incarnations from 0 again, and a restored control plane
rewinds them. The file's presence is what the replica code reads. A start
without the control plane also checks the fields: it may use a
`controlplane.view` only if the view names that storage id and an
incarnation above `after`. A file holding only `replaced`, as older releases
write it, or one that does not parse, refuses every view.

## `lost-copy`: the directory replaced a copy the node lost

One text file at the durable root, written at a start before the node
registers, holding `kept` or `lost` and a newline. It says `lost` once the
directory was found to replace a copy the node lost: a directory the control
plane last registered under another id than the one it had before this start
rotated it (a wipe, or a copy from elsewhere), or one older than the node's
last registration (a restore). Unlike `replaced-storage` it is not written
when a crash rotated the directory's own id. Nor when the registered id is one
`rotated-ids` names: a start that rotated the id and stopped before the new
id registered (a port it could not bind, say) leaves the old id registered
for the next start, and that id is still this directory's own copy. It never
goes back to `kept` and is never removed. Anything other than `kept` reads as `lost`. A directory
without it that has `replaced-storage` counts as `lost`, since older releases
also wrote that marker after their own crashes.

After an unclean crash, a broker attests a kept ballot to a continuing
leader (`FenceKeptOk`, `docs/internal-protocol.md`) only when this file says
`kept` and the control plane's record names the id from before the crash,
or one `rotated-ids` names.
An older release neither reads nor writes the file.

## `last-rotation`: the directory's last rotation

One text file at the durable root, written each time the storage id rotates,
before the new id, through `last-rotation.tmp`, synced, renamed and the
directory synced.

```text
last_rotation
<the new storage id, 32 hex digits>
<the id it replaced, 32 hex digits>
registered_at=<the node record's registered_at_millis>
incarnation=<the node incarnation>
```

The last two lines are the binding: the registration the directory held when
it rotated, read from `registered-at`. They are both there or both absent. A
directory with no dated registration (a first start, or one registered last
by a release or a control plane that does not date registrations) writes the
record without them, and a record without them is never credited.

A rotation during a run (the Raft restore gate, a deferred restore check)
records the clean stop under the new id, so the next start does not rotate
again and nothing else says the id is new. A start credits the record, and
counts a lost copy here from the first set that readmits it, only when all
of these hold against the control plane's record of the node:

- it names the id the directory rotated from or to;
- its `registered_at_millis` equals the bound one, so the node was not
  deleted and added again;
- its incarnation is the bound one or the next.

Each registration this directory records moves the binding on: when the
record is bound to the incarnation just before the new one, under the same
`registered_at_millis` and the id the directory has now, it is rewritten
with the new incarnation before the registration is recorded. A registration
from another directory leaves a gap, and the record is not credited again.
A release that does not write the binding registers without moving it, so
the incarnation is one past the bound one. That one registration still
credits, because that release ran from this directory under the same id;
the second one leaves the gap, and credit stops.

A start removes a record it does not credit, one naming another id than the
directory's (a crash between the record and the id), and one that does not
decode. It keeps the record when it rotated the id itself, and when it
started from the view and has no control plane record yet; the deferred
restore check then decides by the same rule. A missing file claims nothing,
which only costs a readmission. An older release neither reads nor writes
the file.

## `minted-id`: an id a start wrote new

One text file at the durable root, written by a start that wrote the storage
id new (a wiped directory, or a corrupt id file replaced), right after the id,
through `minted-id.tmp`, synced, renamed and the directory synced.

```text
minted_id
<the new storage id, 32 hex digits>
registered_at=<the node record's registered_at_millis>
incarnation=<the node incarnation>
```

The start writes it without the binding lines. The first registration the
control plane dates during that run adds them, and each registration after
it moves them on the same way it moves `last-rotation`'s. A start credits a
bound record, so a lost copy here counts from the first set that readmits it,
when the control plane's record names the minted id, has the bound
`registered_at_millis`, and its incarnation is the bound one or the next.

Only the run that wrote the id may bind the record. Any other start removes
an unbound record, so a run that stopped before its first dated registration
loses the credit: a later registration may come after the node ran from
another directory. A start also removes a record naming another id than the
directory's, one the control plane's record does not credit, and one that
does not decode. A rotation removes the record before it writes
`last-rotation`. A start from the view keeps a bound record for the deferred
restore check to decide by the same rule. A missing file claims nothing,
which only costs a readmission. An older release neither reads nor writes
the file.

## `registered-at`: the registration a rotation is bound to

One text file at the durable root, written at each registration the control
plane dated, before the `registration` record, through `registered-at.tmp`,
synced, renamed and the directory synced.

```text
registered_at
registered_at=<the node record's registered_at_millis>
incarnation=<the node incarnation>
```

The control plane keeps `registered_at_millis` for the life of a node record
and starts the incarnation over when the node is deleted and added again, so
only the pair names one registration. The file is read only when a rotation
writes `last-rotation`, and only while `registration` holds the same
incarnation: a registration that moved `registration` alone leaves the next
rotation unbound. An older release neither reads nor writes the file.

## `rotated-ids`: ids a crash rotated away on this directory

One text file at the durable root, written at a start before the node
registers, through `rotated-ids.tmp`, synced, renamed and the directory
synced.

```text
rotated_ids
<storage id, 32 hex digits>
```

The first line is fixed. Each later line names an id this directory had until
an unclean crash rotated it, at a start that found every ballot kept: the
lost-copy marker says `kept`, and the control plane's record names that id
or one already listed (a second crash before the new id registered).
Newest first, at most 16. A restore or a replacement for a lost copy adds
nothing. A set that names this node under one of these ids names this
directory's own copy, so it is no evidence of a wipe, while the directory
still keeps every ballot (`docs/replication-design.md`, "One fence rule for
every change of leader"). A missing file, or one that does not decode, names
no id, so such a set reads as naming a lost copy, which only costs a
readmission. So does a crash after the id rotated but before the old id was
recorded. An older release neither reads nor writes the file.

## `relaxed-crash-id`: what a relaxed crash or a restore rotated

Written by the start that rotated the storage id after a relaxed crash
(`run_state::begin`), and by `felix-broker rotate-storage-id` and
`felix-broker restore-point` (`run_state::rotate_for_restore`), each before
the new id is written. Not written when `storage-id` is deleted by hand. Text:
the line `relaxed_crash`, then the new id in hex, then the ids relaxed
crashes and restores rotated away, newest first, one per line in hex. An id
a restore rotated away is followed by ` restore` on its line. Synced with the
directory. It keeps the newest 8 of those ids, and an older one for as long as
a Raft copy under the root (in a shard directory, kept or set aside) was
minted under it, so the file is bounded by the copies on disk and a crash
loop of any length cannot drop an id a copy still waits on
([#3119](https://github.com/GetFelix/felix/issues/3119)). If a copy file
cannot be read, that start drops no id.

It counts only while its first id is the current storage id
(`run_state::reform_evidence`), so any other rotation voids it. A
standalone broker re-forms a Raft group only on this evidence, and starts the
group on the restore time line when a restore is among the rotations since
its kept copy was minted (see `docs/per-shard-raft.md`, "A standalone broker
re-forms itself"). A missing or unreadable file means no evidence.

## `restore-pending`: a restore tool is running

Written and synced by `run_state::rotate_for_restore` before it records the
restore or rotates the id, and removed, with the directory synced, once both
are on disk. Text: the line `restore_pending`, then the id the tool found, in
hex. `run_state::begin` refuses to start while the file exists, whatever it
holds, and names `felix-broker rotate-storage-id` as the way to finish. Run
again, the tool keeps the first run's evidence.

## `raft-reform-alone`: a standalone group's re-form plan

In a Raft shard directory of a standalone broker, written before the copy
is stopped for a self re-form and synced. JSON: the copy id the plan made
the voter (`copy`), the storage id that copy was minted under (`minted`),
every re-form's base with the new epoch's last (`bases`), the start
(`start`), and the copy's last index when planned (`last`). A start that
finds it under the current storage id finishes it; one minted under another
id is dropped and the group is planned again.

## `copy-trust`: which copies hold what they acknowledged

One text file at the durable root, kept apart from every copy's ballot so
that taking a ballot never changes it. Every start writes it if it is
missing, before anything reads it. Every write goes through `copy-trust.tmp`,
synced, renamed and the directory synced.

```text
copy_trust
storage_id <the directory's storage id, 32 hex digits>
untrusted all
untrusted except <key>
doubted <key>
unkept <key>
unkept_since <key> <generation>
readmitted <key> <generation> <storage id, 32 hex digits>
```

The first line is fixed. `storage_id` names the id the file was written
under. A file that names another id than `storage-id` holds, or none, reads
as every mark on every copy: an older release may have rotated the id after
a crash without touching this file, so after a downgrade and an upgrade its
vouches say nothing. A rotation writes the file under the id it is about to
take, before it takes it. Each later line names one of three marks and either
`all`, or a key. After `<mark> all`, `<mark> except <key>` names a copy
without the mark. Without `all`, `<mark> <key>` names a copy with it. A key
is the shard's replication key (tenant, namespace, stream, shard and kind) as
JSON, in lowercase hex. Lines are sorted.

- **untrusted**: the copy may lack records its seat acknowledged. A start
  that rotates the storage id (`run-state`) writes `untrusted all` before it
  writes the new id, so a crash in between still distrusts every copy. A copy
  loses the mark when a leader ships it a batch that leaves it level through
  the leader's generation start and the batch's commit offset, above zero,
  or, on a shard that never held a record, when an empty batch from a leader
  whose generation starts at 0 finds the copy empty
  (`docs/replication-design.md`, "One fence rule for every change of
  leader"). The next rotation marks every copy again.
- **doubted**: a copy this broker led before such a crash. Written before the
  copy takes a newer leader's ballot, and a batch that cannot write it is
  refused. Cleared when a newer leader ships the copy level with its
  generation start.
- **unkept**: a copy that took a ballot while its promises counted for
  nothing, as a learner answering a unified fence does. Written before that
  ballot, with `unkept_since` naming the newest generation such a ballot was
  taken at (absent reads as 0). Cleared only by a readmission: the copy's log
  counts a set newer than that generation naming it, under its own storage
  id, as a voter, and holds that set's generation start, shipped by that
  set's leader or a later one. A batch alone does not clear it. Such a ballot is no
  kept promise, even after a crash that keeps it.

A `readmitted` line is for a directory that lost its ballots (a wipe, a
restore, or a replacement for a lost copy). Its lost-copy marker never
clears, so on its own no copy there would keep a promise again. The line
names a copy the same kind of readmission brought back, the generation of
the set that did, and the storage id the copy had then. From then on the
copy's promises count for that set and later ones. It counts only while the
directory still has that storage id, so any rotation since, a restore among
them, ends it. The first readmission under an id stands. Writing the line
also marks the copy untrusted, so only a vouch from after the readmission
trusts it. The line counts only while the broker knows the fleet has not
finalized `replica_election` (`docs/replication-design.md`, "Readmission and
elections").

A rotation keeps `doubted`, `unkept` and the `readmitted` lines, which then
no longer match the id. A file that does not decode reads as every mark on
every copy, and the next write keeps that, so each copy clears only by the
rules above. A directory that ran before without the file, such
as one an older release ran on, starts with `untrusted all` only, and only
when `copy-trust-kept` is absent too. It doubts
nothing, since nothing says which copy it led and doubting all of them would
refuse an older caller's fence on every idle shard, and it marks nothing
unkept, since an older release never gave a learner a ballot. When the file
does not say since when a copy is unkept, the broker writes its current
ballot's generation as `unkept_since` before the copy takes a newer ballot. An older release
neither reads nor writes the file. A release from before `readmitted` lines
reads a file holding one as one that does not decode.

## `copy-trust-kept`: a release that keeps `copy-trust` ran here

One text file at the durable root holding `copy_trust` and a newline,
written, synced, the first time a start writes `copy-trust`, before it does,
and never removed. It is what tells a directory an older release ran on
from one whose `copy-trust` was lost: with it, a missing `copy-trust` reads
as every mark on every copy. It is a file of its own because `run-state` and
`storage-id` decode strictly, and an older release would take a changed one
for a crash or a new directory. An older release neither reads nor writes it.

## `run-token`: the run the witness names

One text file at the durable root: 32 lowercase hex digits, a random token
each start writes, through `run-token.tmp`, synced, renamed and the directory
synced, before any store opens. No newline.

The token pairs the directory with the **run witness**, a file outside the
directory in `/dev/shm` named `felix-run-<effective uid>-<crc32 of the
directory's absolute path, 8 hex digits>`:

```text
felix-run
boot=<the boot id, 32 hex digits>
token=<the token>
root=<the directory's absolute path>
```

The start removes the old witness before it writes the token and the new
witness after, so a crash at any step leaves no witness or one naming the new
token. A start from the control-plane view uses the directory only when the
witness matches byte for byte. See `docs/durable-storage.md`, "The run
witness". An older release neither reads nor writes either file.

## Consumer-group cursor values

A consumer group's cursor is a cache-log entry on its own root: the key is
the group's name, the value one of two layouts, told apart by length. This
is the value inside a record, not the segment format, so `FORMAT_VERSION`
does not cover it; the first byte versions the newer layout.

```text
Legacy, 8 bytes:
 0   8  offset        u64 BE  where the group resumes

Dependent, 33 bytes:
 0   1  version       u8      2
 1   8  offset        u64 BE  where the group resumes
 9   8  dlq_end       u64 BE  the shard's dead-letter log end at the commit
17   8  dlq_gen       u64 BE  the generation that wrote the entry just below
                              dlq_end (from the dead-letter log's `epochs`),
                              0 when dlq_end is 0
25   8  origin        u64 BE  the last position the group was put at needing
                              no dead letter
```

A cursor stands while the shard's dead-letter log reaches `dlq_end` and the
generation at that end is still `dlq_gen`; `dlq_end` 0 needs nothing. A
legacy value carries no dependency and is read as needing nothing, with its
offset as its origin: it was written by a build that made no such promise,
so there is nothing to check it against. Any other length, or a 33-byte
value whose first byte is not 2, is refused rather than read as an offset.

A build before the dependent layout refuses a 33-byte value, so a cluster
writes it only once the fleet finalizes `group_cursor_dependencies`; a lone
broker writes it from the start. Until then cursors are legacy values, and
a crash that keeps a cursor's tail and loses the dead letter it passed a
record on is not caught. See `docs/replication-design.md` ("Group state at
promotion").

## Dead-letter entries

A hybrid shard's dead letters are cache-log entries in its `dead-letters/`
log, keyed by group name, the byte 0x1f, and a suffix:

```text
<group> 0x1f <offset, decimal>   empty value: a dead letter
                                 "redriven": put back, not yet finished
<group> 0x1f clear               16 bytes: a seek's clear, begun
   0   8  from     u64 BE  the seek's target
   8   8  floor    u64 BE  the entry's own offset in the dead-letter log
```

A seek back over dead letters delivers them again. It writes the `clear`
entry, then its cursor at `from` with `dlq_end` `floor + 1` and the
generation that wrote the entry, then deletes the group's dead letters at or
above `from` and the `clear` entry. Before a shard is served, a `clear` entry
left by a seek that crashed, failed or was cancelled is finished only if the
group's cursor is exactly that one: offset `from` and that `dlq_end` and
generation. Any other cursor drops it, including a commit by a build that
ignores the entry and has moved past it, since that cursor may stand above
the dead letters. A dropped clear deletes nothing: the dead letters stay
listed and redrivable.

The clear, and a rebuilt group settling dead letters at or above its
cursor, apply only once the fleet has finalized `group_cursor_dependencies`.
Before that a seek keeps every dead letter and writes no `clear` entry, and a
dead letter recorded just before a leader change is delivered again
(at-least-once).

A build before the `clear` entry skips it when it lists dead letters, since
its suffix is not a number, and deletes it with the group. Reading a log
part way through a seek, it sees the dead letters not yet deleted as dead.
