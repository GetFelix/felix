# Felix Durable Segment Format (v9)

This document defines the on-disk representation of a durable Felix stream. It is
the source of truth for anyone reading, writing, repairing, or replicating
segment files, and it is intentionally independent of `felix-wire`: network
framing is allowed to change shape for latency reasons, while a segment on
disk names its format version and a build refuses one it does not read (see
[Versions](#versions)).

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
  replaced-storage                           ← the node was once registered under another storage id
  lost-copy                                  ← whether this directory ever replaced a copy the node lost
  rotated-ids                                ← ids an unclean crash rotated away on this directory
  relaxed-crash-id                           ← the id a relaxed crash or a restore gave the directory, and the ids they rotated away
  restore-pending                            ← a restore tool is rotating the id; no start runs while it is there
  last-rotation                              ← the id the last rotation gave the directory, the one before, and the registration then
  minted-id                                  ← an id a start wrote new, and the registration that bound it
  registered-at                              ← the node record's registration time, beside the incarnation
  raft-marks-before-<id>                     ← the Raft marks a relaxed crash set aside under the id it rotated away
  run-token                                  ← this run's token, which the run witness outside the directory names
  node-id                                    ← the id offloaded keys start with, when offload is on without FELIX_NODE_ID
  acme_default_orders_0-0d3aed4b998d2798/     ← one directory per stream shard
    00000000000000000000.log                 ← segment data
    00000000000000000000.index               ← sparse offset index
    00000000000000000000.gen                 ← a sealed segment's known generations
    00000000000000000001.log
    00000000000000000001.index
    epochs                                   ← where each generation began
    rewind-pending                           ← a reset or truncation a crash cut short, finished at the next open
    replica                                  ← accepted generation and commit offset, once replicated
    ballot                                   ← a Raft log's vote: the term and the node voted for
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
    frames.mark                              ← a frame log's durable mark: how far its newest segment was synced
    poisoned                                 ← only after a failed fsync: the mark as of the failure
    producers                                ← producer snapshot, when any producer wrote here
    head                                     ← trim records' head entries, written at every rollover
    offload.manifest                         ← segments copied to the object store, once offload has run
    offload.removing                         ← copies being deleted from the object store, only until they are gone
    keys.idx                                 ← a cache shard's key index, once compaction has run
    keyring                                  ← the shard's wrapped data keys, once encryption at rest is on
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
finalize is incarnation 0 and keeps the name above. A cache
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
deleted <decimal>      (optional)
```

`incarnation` is the one last registered here. `retiring 1` is a delete that
started and has not finished; startup finishes it before anything registers.
`deleted` records that the control plane said every incarnation of the
name up to and including this one is deleted: their data goes, and none of
them is registered again. Markers written by older versions may carry a `shards N` line before
`deleted`; it is read and ignored, and never written. The optional lines
appear at most once each, in this order. A marker that does not parse (damage) is logged and read as unknown:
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
  <img src="assets/storage/segment-header.svg" alt="Segment header byte layout: magic, version, flags, base_offset, created_at_micros, header_crc, reserved" width="882">
</p>

| Offset | Size | Field | Value |
| --- | --- | --- | --- |
| 0 | 4 | `magic` | `0x464C5347` (`"FLSG"`) |
| 4 | 2 | `version` | `9`, or `10` for a [sealed segment](#sealed-segment-header-52-bytes). Any other version is refused at open (`SegmentVersion`): an older layout would be misread or cut off as a torn tail |
| 6 | 2 | `flags` | `0`; any other value is rejected |
| 8 | 8 | `base_offset` | logical offset of this segment's first record |
| 16 | 8 | `created_at_micros` | wall clock at creation, informational |
| 24 | 4 | `header_crc` | CRC-32 (IEEE) over bytes `0..24` |
| 28 | 4 | reserved | `0`; not read |

The header is written once and fsynced before any record claims to live in the
segment, so damage here is never a torn write. It is always an error.

### Sealed segment header (52 bytes)

A sealed record segment holds the same records with their bodies encrypted
(see [Sealed records](#sealed-records)). It is version 10 with flag bit 3
(`SEALED_FLAG`) set, so a build that reads only version 9 refuses it as
`SegmentVersion` before it reads anything else. Plaintext segments stay
version 9, byte for byte. The design is in
[`encryption-at-rest-design.md`](encryption-at-rest-design.md).

| Offset | Size | Field | Value |
| --- | --- | --- | --- |
| 0 | 4 | `magic` | `0x464C5347` (`"FLSG"`) |
| 4 | 2 | `version` | `10` |
| 6 | 2 | `flags` | `8` (`SEALED_FLAG`); any other value is rejected |
| 8 | 8 | `base_offset` | as in version 9 |
| 16 | 8 | `created_at_micros` | as in version 9 |
| 24 | 4 | `data_key_id` | the [`keyring`](#keyring-a-shards-wrapped-data-keys) entry the segment's key derives from |
| 28 | 2 | `suite` | `1`: AES-256-GCM under a key derived with HKDF-SHA-384; any other value is `SealSuite` |
| 30 | 2 | `reserved` | `0`; any other value is `SealSuite` |
| 32 | 16 | `salt` | random, one per segment |
| 48 | 4 | `header_crc` | CRC-32 (IEEE) over bytes `0..48` |

Version 9 with `SEALED_FLAG`, or version 10 without it, is `SegmentFlags`.
A reader reads the version first and then the whole header the version
names. The first record starts at byte 52.

A record log with a keyring writes them, as
[Sealed records](#sealed-records) says. Without its keyring, a scan or read
refuses one at its header as `SegmentKey`, never as damage, so recovery
cuts nothing.

### Record

<p align="center">
  <img src="assets/storage/record.svg" alt="Record byte layout: payload_len, offset, timestamp_micros, generation, header_crc, checksum, then the tag and body" width="882">
</p>

| Offset | Size | Field | Notes |
| --- | --- | --- | --- |
| 0 | 4 | `payload_len` | the body's length, ≤ `MAX_PAYLOAD_BYTES` (64 MiB); bits 28 to 31: the record's kind, bit 27: the body ends with a publisher, bit 26: the body starts with a key and headers. All below |
| 4 | 8 | `offset` | logical offset; ascends by exactly 1 within a segment |
| 12 | 8 | `timestamp_micros` | publish time |
| 20 | 8 | `generation` | the generation that wrote the record, or `0` for an unknown writer (see [Generations](#generations)) |
| 28 | 4 | `header_crc` | CRC-32 over bytes `0..28` |
| 32 | 4 | `checksum` | CRC-32 over bytes `0..32`, **followed by** the tag and the body |
| 36 | 20 or 8 | `tag` | 20 bytes when only bit 31 is set: `producer_id u64`, `sequence u64`, `len u32`. 8 bytes on a trim record: `floor u64` |
| 36, 44 or 56 | n | body | the payload, opaque bytes; with bit 26, preceded by the key and headers and their `u32` length; with bit 27, followed by the publisher and its `u8` length |

Most records have no tag: only the first record of an idempotent producer's
batch and trim records carry one.

`header_crc` is what makes recovery decidable. It is verified *before* any other
field is used, so `payload_len` is only ever acted on once it is known to be
intact. Without it, a bit flip in the length field would look exactly like an
unfinished write (a record claiming more bytes than the file holds), and
recovery would have to guess. Guessing wrong means silently truncating a
record that was fsynced and acknowledged.

`payload_len` comes first and is covered by both checksums, so a reader can step
to the next record with `position + 36 + tag + payload_len` without touching payload
bytes. That property is what makes the index rebuild and the recovery scan cost
proportional to record *count* rather than to bytes decoded.

The checksum covers the header prefix as well as the payload, so a corrupted
offset, timestamp or generation is caught by the same check as a corrupted
payload.

### Sealed records

In a sealed segment every record keeps its plaintext header and tag, and
its body (key and headers, payload and publisher, as above) is replaced by
the body's AES-256-GCM ciphertext followed by the 16-byte tag. `payload_len`
counts the tag, so a sealed record is 16 bytes longer than the same record
in a plaintext segment, and the 64 MiB limit applies to the sealed length.
Producer marks and trim floors stay readable in the clear tag. Recovery
still opens every body, since a marked record's payload digest is part of
what it rebuilds, so a scan needs the key.

- The key is `HKDF-SHA-384(DEK, salt = segment salt, info = "felix segment
  key v1" ‖ keyring id ‖ data_key_id ‖ base_offset)`, all integers big
  endian, where `DEK` is the keyring entry the segment header names.
- The nonce is the record's byte position in the segment, as for
  [sealed frames](#sealed-frames), with the same rule that a cut segment is
  never appended to again.
- The associated data is the record header up to its `header_crc` (bytes
  `0..28`), then the producer or trim tag. A record whose header or tag was
  changed, or that moved to another position or segment, does not open.
- `header_crc` and `checksum` are taken as in version 9, over the bytes on
  disk, so damage reads as it does in a plaintext segment. A record whose
  checksum holds and whose body does not open is `BodyAuthentication`,
  never repaired: it is the wrong keyring or a deliberate change.

A record log with a keyring (`LogConfig::keys`) seals every segment it
creates, at open, at a roll, at a reset or after a cut empties the log,
under the keyring's newest data key and a fresh salt. Its writer seals each
record in place as it encodes it. The log starts a new segment before it
appends to an active segment that is:

- sealed and was reopened, by an open or a truncation;
- sealed and a write to it failed;
- plaintext, so nothing new is written in the clear once the log has a
  keyring.

The reasons, and what happens to an active segment that holds nothing, are
those of [sealed frames](#sealed-frames). The older segments of a log that
gained a keyring stay plaintext and read as before, and a Raft log over a
record log with a keyring marks the data root `encrypted-storage` before
its first write, as one over frames does.

### Generations

Every record header carries the generation that wrote the record. The field
is inside `header_crc`, so it is checked before any field is used and it is
cut off with its record on a torn tail.

**What goes in the field.**

- A Raft log's leader stamps its records with the generation it leads at:
  its Raft term plus one (see [Records as Raft entries](#records-as-raft-entries)).
  A follower stores the generation the leader sent for each record, never
  its own.
- A log that is not a Raft log (a cache log, a counter log) stamps every
  append with `0`, `UNKNOWN_WRITER`. It has one
  writer and no replicas, so there is no divergence for a generation to
  detect.
- A batch copied with named writer runs keeps those generations on any log.

**Unknown writers.** Generation `0` means "writer unknown" and is never
compared. It is exempt from the floor below, ignored by the startup scan's
check and by the cross-segment check, and left out of a segment's known
generations.

**The floor.** Known generations along a log never fall. The startup scan
checks this inside each segment, and the open checks it across segments: a
segment's first known generation must not be below the last known one
before it. A record whose generation is below the one before it is
`GenerationFell` corruption: every checksum held, so it was written that
way.

The writer refuses a record below the newest known generation
(`GenerationBelowFloor`) instead of raising it, because a raised stamp would
name a generation that did not write the record. The log keeps the floor
across a roll, a reopen and a truncation. A reopen takes it from the active
segment's full scan, or from the sealed segments before it when the active
one holds no known generation. A sealed segment's first and last known
generations come from its [known-generations file](#known-generations-file),
so the open does not walk the segment for them; a segment with none keeps
the floor before it. A cut takes the floor from the header of the record
just below the cut.

### Producer marks

An idempotent producer's batch is stored with its producer and sequence, so
every copy of the log says whose it is:

- **Bit 31** of `payload_len`: the record opens a batch. The 20-byte tag names
  the producer, the batch's sequence, and how many records the batch has.
- **Bit 30**: the record continues the batch the record before it belongs to.
- Neither is an ordinary record.

Bits 31 and 30 together, and bits 31 and 28 together, are not used. Builds
before batch entries wrote batch pieces and conditional pieces there; a
record with either fails the scan as corrupt record flags (`RecordFlags`).

Marking every record rather than only the first is what lets a log tell a
batch it holds all of from one whose leader stopped partway: a batch is held
once its last record is, and one whose next record does not continue it was
abandoned. The step to the next record is `36 + (20 if bit 31) + payload_len`,
still from the header alone.

### Generation-start records

**Bit 29** of `payload_len` marks a generation-start record: a new term's blank
entry, which ends the log before the leader serves. Its payload
is the generation, a big-endian `u64`, and it has no tag. It is the Raft
leader's blank entry, not a client's (see
[Records as Raft entries](#records-as-raft-entries)).

It takes an offset like any record in a record log. In a Raft log of frames,
past the offset-rule marker, it takes none (see
[The offset rule](#the-offset-rule)). Every reader but Raft skips it:
subscriptions and replay, Kafka fetch, consumer groups, and the cache and
counter projections. Raft replicates it like any other entry.

Bit 29 alone is this record. The other codes that use it are listed under
[Record kinds](#record-kinds); any other combination is `RecordFlags`.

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

Payloads are capped below 2^28, so the length never reaches bit 28. Bit 28
alone is this record.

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

Bodies are capped at 2^26 bytes, so the length never reaches bit 27. The
broker writes a publisher only once it is enabled (the `publisher_principal`
fleet feature in a cluster, `FELIX_RECORD_PUBLISHERS` on a single broker).

### Trim records

Bits 29 and 28 set together mark a trim record: a request that reads below
an offset, its floor, be refused. It is the storage half of the conditional
head trim in issue 1662. The 8-byte tag holds the floor, a big-endian `u64`.
The body is the trimming caller's headers, in the broker's layout. The step to
the next record is `36 + 8 + payload_len`, still from the header alone.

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


### Membership and counter records

Three kinds use a code of two or three kind bits:

| Bits | Kind | Body |
| --- | --- | --- |
| 30 and 29 | membership | a change to the shard's replica set, in the replication engine's layout |
| 30 and 28 | counter delta | a signed add to one counter, in the counter store's layout |
| 30, 29 and 28 | counter checkpoint | every counter's running sum, written when deltas are compacted |

None of them has a tag, so the step to the next record is still
`36 + payload_len`.

A Raft log writes membership records (see "Records as Raft entries"). An
append to a log that is not a Raft log and holds any of the three is refused
(`Unsupported`). Recovery treats them
like any other record: one cut short is a torn tail, and a damaged one in the
middle of a log stops the open.

### Group records

Bits 31, 30 and 29 mark a consumer group's write on a Raft stream shard: a
cursor advance, a dead letter, a redrive or its finish, a discard, a seek, a
delete, a claim, an ack above the cursor, a claims setting, or the attempt
counts of redelivered records. The record has no tag, so the step to the next record is still
`36 + payload_len`. The body is the broker's group entry (`GroupEntry` in
`felix-broker`):

```text
u8   version (1)
u8   op: 0 advance, 1 dead letter, 2 redrive, 3 finish redrive,
         4 discard, 5 seek, 6 delete, 7 claim, 8 ack, 9 configure,
         10 attempts
u32  group name length, then the name (UTF-8, never empty)
creation token                                    (ops 0 to 4, 7, 8, 10)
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
u8   claims setting: 0 leader, 1 durable          (op 9 only)
u32  records, then per record ascending:          (op 10 only)
     u64 offset, u32 attempts
```

A configure carries no creation token and always applies: the setting is
kept by group name, so a seek or a delete of the group leaves it
(`docs/group-claims-design.md`).
Neither a claim nor an attempts entry creates a group; on a group the table
does not hold, both are ignored.

A member built before ops 9 and 10 fails the apply of either as invalid
and stops. That is acceptable only because group entries are 0.8-only,
there is no fleet bit for them, and 0.8 starts fresh, so a supported
cluster never mixes the two builds.

Big-endian, like the rest of the format. A reader refuses an unknown
version, operation, creation kind or flag, and any byte past the end, rather
than skip it: every member must fold the same writes.

Only a Raft log writes one; a stream log refuses the append
(`Unsupported`). Nothing writes one yet: groups are not served on Raft
shards (`docs/per-shard-raft.md`, "Consumer groups").

### Conditional batches

A conditional publish names the offset it must land at, and lands there or
not at all. On a Raft log a conditional batch of several records is one batch
entry (a data frame, under [Batch frames](#batch-frames)), so it commits or is
cut as a unit and a reader never sees part of it. Until the fleet finalizes
`raft_batch_entries` a Raft shard refuses such a batch and writes nothing
(`felix-replication`, `raft/propose.rs`).

### Record kinds

In a record log every kind takes an offset, and offsets stay contiguous
whatever the kind. A Raft log of frames takes none for an entry that holds
no record once it passes the offset-rule marker (see
[The offset rule](#the-offset-rule)). Only **data** records reach a client: plain records, producer batch records
and commit records (returned as their event). Generation-start, trim,
membership, counter and group records are skipped by every client read:
subscriptions and replay, `StreamRead`, Kafka fetch and offset lookups,
consumer groups, cache watches, and the cache and counter projections. One
predicate, `RecordMark::is_data`, makes that call at each of those sites, so
a new kind must be decided once and cannot be missed at one site.

A skipped record in a record log, or below the marker in a Raft log, still
holds its offset, so a reader sees a gap there. A
subscriber that negotiated event offsets and skip counts (`docs/protocol.md`,
"Event batch offsets") is told how many offsets before a batch held no event,
so a jump it covers is not a drop and any other jump is. A consumer group's
record reports the same count. A Kafka consumer is moved past a trailing run
by an empty batch. Replication reads every kind (`read_replicated_from`),
but cannot yet ship membership, counter and group records (see above).

### Records as Raft entries

The `raft_log` module of `felix-storage` (cargo feature `raft`) reads a log
as an openraft log. Over a record log, which only the control plane's
metadata log is now, it adds no bytes to the format. It reads what every
record already stores:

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
shift, no term is ever stored as 0. Reading a record stamped 0, or a record
below the log's first index, as an entry is an error. It is never read as a term-0 entry.

In a record log a blank or membership entry takes an offset, because the
offset is the Raft index. Both are kinds every client read skips (above), so
the offsets a consumer sees stay dense apart from the gaps it is told about,
and a jump still means a drop. A frame log keeps the index and the offset
apart, and past the offset-rule marker such an entry takes none.

The adapter writes the same way. An append stores one record per entry at
the entry's index and stamps each with its own term plus one, so one append
can hold several terms. Truncation is the log's suffix truncation, and a
vote is saved to the `ballot` file.

A log opened as a Raft log (`LogConfig::raft_log`) differs from a stream log
in seven ways:

- **It fsyncs on commit.** The adapter refuses a log under any other fsync
  mode: a member acknowledges an entry only once it is on disk.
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

| Kind | Bits | Data |
| --- | --- | --- |
| plain | none | yes |
| opens a producer batch | 31 | yes |
| continues a producer batch | 30 | yes |
| generation start | 29 | no |
| commit | 28 | yes |
| trim | 29 and 28 | no |
| membership | 30 and 29 | no |
| counter delta | 30 and 28 | no |
| counter checkpoint | 30, 29 and 28 | no |
| group | 31, 30 and 29 | no |

Any other combination of kind bits is `RecordFlags`, bits 31 and 30 and bits
31 and 28 included (see [Producer marks](#producer-marks)).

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

A block length that claims more than the body
holds is `RecordHeaders` corruption: the checksum held, so the record was
written that way. The payload digest a producer batch is checked against
covers the payload only.

Bit 26 is also the top bit of the largest body, 2^26 bytes. So bit 26 over
a zero length is that body, and never a record with headers. A body with
headers stops one byte short of the limit, so the two never meet.

Replication carries a record's key and headers block with the record, as the
leader stored it, so a follower's log is the leader's byte for byte in this
respect and a follower that becomes leader delivers the same headers. A cluster member
accepts headers once its fleet has finalized `record_headers`.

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
| 4 | 2 | `version` | `3`; any other version is not read, and the index is rebuilt from its segment |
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

A stream or cache shard's Raft log stores one frame per Raft entry instead of
one record per entry. A frame is a whole batch: its Raft index, its leader's generation,
the offset of its first record and how many records it holds. A record's
offset is the frame's base offset plus its position in the frame, so the
offset and the Raft index are separate numbers. The design is in
[`raft-batch-entries-design.md`](raft-batch-entries-design.md).

The format, its scan, reader, writer and index are in
[`segment/frame.rs`](../crates/server/felix-storage/src/segment/frame.rs).
Only the control plane's metadata log still stores records as Raft entries,
as described in [Records as Raft entries](#records-as-raft-entries).

### Frame segment header (36 bytes)

A frame segment is a version 9 segment with flag bit 1 (`FRAMES_FLAG`) set.
A build that reads only records refuses the flag as `SegmentFlags`, and the
frame reader refuses a segment without it.

| Offset | Size | Field | Value |
| --- | --- | --- | --- |
| 0 | 4 | `magic` | `0x464C5347` (`"FLSG"`) |
| 4 | 2 | `version` | `9` |
| 6 | 2 | `flags` | `2` (`FRAMES_FLAG`), or `6` with bit 2 (`SEGMENT_SWITCHED_FLAG`) when the segment's first frame comes after the offset-rule marker; any other value is rejected |
| 8 | 8 | `base_offset` | no frame in the segment holds an offset below it |
| 16 | 8 | `created_at_micros` | wall clock at creation, informational |
| 24 | 8 | `first_index` | Raft index of the segment's first frame |
| 32 | 4 | `header_crc` | CRC-32 (IEEE) over bytes `0..32` |

The header is synced, with its directory entry, before any frame is
written. Damage to it is always an error.

### Sealed frame segment header (60 bytes)

A sealed frame segment holds the same frames with their bodies encrypted
(see [Sealed frames](#sealed-frames)). It is version 10 with flag bit 3
(`SEALED_FLAG`) set as well as `FRAMES_FLAG`, so a build that reads only
version 9 refuses it as `SegmentVersion` before it reads anything else.
Plaintext segments stay version 9, byte for byte, so one log can hold both,
older segments first. The design is in
[`encryption-at-rest-design.md`](encryption-at-rest-design.md).

| Offset | Size | Field | Value |
| --- | --- | --- | --- |
| 0 | 4 | `magic` | `0x464C5347` (`"FLSG"`) |
| 4 | 2 | `version` | `10` |
| 6 | 2 | `flags` | `10` (`FRAMES_FLAG` and `SEALED_FLAG`), or `14` with `SEGMENT_SWITCHED_FLAG`; any other value is rejected |
| 8 | 8 | `base_offset` | as in version 9 |
| 16 | 8 | `created_at_micros` | as in version 9 |
| 24 | 8 | `first_index` | as in version 9 |
| 32 | 4 | `data_key_id` | the [`keyring`](#keyring-a-shards-wrapped-data-keys) entry the segment's key derives from |
| 36 | 2 | `suite` | `1`: AES-256-GCM under a key derived with HKDF-SHA-384; any other value is `SealSuite` |
| 38 | 2 | `reserved` | `0`; any other value is `SealSuite` |
| 40 | 16 | `salt` | random, one per segment |
| 56 | 4 | `header_crc` | CRC-32 (IEEE) over bytes `0..56` |

Version 9 with `SEALED_FLAG`, or version 10 without it, is `SegmentFlags`.
A reader reads the version first and then the whole header the version
names. The header is synced before any frame, as in version 9.

### Frame

| Offset | Size | Field | Value |
| --- | --- | --- | --- |
| 0 | 4 | `word` | kind code in bits 31..28, bit 27 for a producer tag, bytes after this word in bits 26..0 |
| 4 | 8 | `index` | Raft index |
| 12 | 8 | `generation` | the leader's term plus one |
| 20 | 8 | `base_offset` | offset of the first record; for a frame with none, the next offset |
| 28 | 4 | `count` | records in the frame |
| 32 | 4 | `stream` | bit 0 (`FRAME_SWITCHED`): the frame is the offset-rule marker or comes after it; every other bit `0`, reserved for groups that hold several streams |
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
| 9 | retired: refused | | 28 bytes |
| 10 | offset rule | 0 | none; the body is the engine's |

A data frame of more than one record is a publish written as one entry,
which a leader does once its fleet has finalized `raft_batch_entries`
(`docs/per-shard-raft.md`, "Batch entries"). With bit 27 the tag names the
producer and the batch's sequence, and every record in the frame is that
batch's. Such a frame is written whole or not at all, so a reader never
sees part of it. A publish of one record is always a data frame of one
record, so a frame of several records comes only from a batch entry.

Code 9 is a piece: one record of a batch stored as an entry per record,
which builds before batch entries wrote. This build cannot apply one, so a
frame whose header verifies and names code 9 fails the open with
`RetiredPiece`, which names the entry. Its tag is still 28 bytes so the
header can be checked. It is never repaired: not as a torn tail, not past
the durable mark, and not with `repair_checksum_tail`, because dropping it
would cut a committed entry from this copy alone. A piece in the tail or
active segment fails the open. One inside a sealed segment with a valid
index is not decoded at open, so it fails the first read that reaches it,
by entry index or by offset. Neither is ever skipped. A header that does
not verify is damage and follows the usual rules. The copy, or the cluster,
starts again on empty directories. See "Logs that hold pieces" in
`docs/raft-batch-entries-design.md`.

#### The offset rule

A frame before the log's first offset-rule marker takes at least one
offset, records or not, so those offsets equal the indexes, as older builds
wrote them. The first marker and every frame after it carry `FRAME_SWITCHED`
and take one offset per record, so a frame that holds none (the marker, a
blank, a membership change, a trim, a group write, a later marker) takes no
offset: the frame after it carries the same base offset. The switch
therefore leaves no gap in a stream's offsets.

A cache shard's log never holds the marker, so every frame in it takes
at least one offset: a blank or membership change takes one, and a
frame of several cache writes takes one per write.

The rule is a function of the log below a frame: a marker, or any frame
after a switched frame, is switched, and no other is. A frame log
derives it on open from its last frame, or from the active segment's
`SEGMENT_SWITCHED_FLAG` when that segment holds none; a cut that removes
the marker takes the rule back with it; an append stamped under the other
rule is refused, as is an open that finds a frame whose bit does not
follow the frame before it, or a segment whose flag is not the rule the
segment before it leaves. A restart never takes the rule back. Older
builds refuse code 10, a nonzero `stream` and the segment flag.

There is no downgrade once a log holds the marker. An older build that
finds a newest segment it cannot scan may delete it as a half-created one
before it refuses to start, and that segment can hold acknowledged
entries. The marker is proposed only once the fleet has finalized
`raft_snapshot_offsets`, which already keeps older brokers out.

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

### Sealed frames

In a sealed segment every frame keeps its plaintext header, and its body is
replaced by the body's AES-256-GCM ciphertext followed by the 16-byte tag.
The length word counts the tag, so a sealed frame is 16 bytes longer than
the same frame in a plaintext segment, and the 64 MiB limit applies to the
sealed length. Scans, indexes and recovery read headers only, so they
need no key.

- The key is `HKDF-SHA-384(DEK, salt = segment salt, info = "felix segment
  key v1" ‖ keyring id ‖ data_key_id ‖ first_index)`, all integers big
  endian, where `DEK` is the keyring entry the segment header names.
- The nonce is the frame's byte position in the segment as a big-endian
  `u64`, then four zero bytes. Each position holds one frame for the life
  of the segment's key: a segment cut by recovery or truncation is never
  appended to again, and the next frame goes into a new segment with a new
  salt.
- The associated data is the frame's header up to its `header_crc`: the
  length word, index, generation, base offset, count, stream word and kind
  tag. A frame whose header was changed, or that moved to another position
  or segment, does not open.
- `header_crc` and `checksum` are taken as in version 9, over the bytes on
  disk, so the checksum covers the ciphertext and the tag. A frame is
  checked against its checksum first, so damage reads as it does in a
  plaintext segment, and recovery treats it the same way. A frame whose
  checksum holds and whose body does not open is `BodyAuthentication`,
  never repaired: it is either the wrong key or a deliberate change.

A Raft frame log with a keyring seals every segment it creates, under the
keyring's newest data key and a fresh salt. Its writer seals each frame in
place as it encodes it, so the checksum is taken once, over the
ciphertext. The log starts a new segment before it appends to an active
segment that is:

- sealed and was reopened, by an open or a truncation, since bytes past
  its end may already be on the device, sealed at the positions the next
  frames would take;
- sealed and a write to it failed, once the failed bytes are cut back off;
- plaintext, so nothing new is written in the clear once the log has a
  keyring.

One that holds frames is sealed as at a roll. One that holds none is
removed and created again, with a new salt. The older segments of a log
that gained a keyring stay plaintext and read as before. A log without a
keyring refuses a sealed segment at its first read as `SegmentKey`, never
as damage.

Before a Raft log that seals writes anything, it puts an
`encrypted-storage` marker file under the durable root and syncs it, as it
does `record-headers` before a record with headers, so the directory says
it may hold sealed segments before any is on disk. The marker is never
removed.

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
  records. A Raft log of frames keeps its mark in `frames.mark` (see the
  next section).

The writer repairs the file when it reopens a scanned segment: it cuts the
file to the last whole frame and syncs before anything is appended. No byte
before that point is changed, and no frame's index or offsets are
rewritten.

### A Raft log of frames

`raft_log::frame_log` keeps a Raft log as a directory of frame segments,
named `<first index, 20 digits>.frames` with the index beside it as
`.fidx`. Every stream and cache Raft group keeps its log here. Only the
control plane's metadata log still stores entries as records (see
[Records as Raft entries](#records-as-raft-entries)).

- **Every base offset is derived.** An entry's base offset is the previous
  entry's base plus its record count, or plus one when it holds no record,
  so offsets still equal indexes. An append stamped with any other base is
  refused before anything is written, and a segment whose header does not
  start at the previous segment's next index and derived offset fails the
  open. The same holds for every frame inside a segment when the open scans
  it. Only an empty log's start, a restart after a snapshot and a re-form
  epoch's first entry set a base that is not derived.
- **A re-form epoch starts a segment past its base.** The copy's
  `raft-epoch` file names each epoch by index: where the base ends and where
  the epoch's first entry goes. The offsets come from the log: the base ends
  at the offset after its last entry, and each index of the gap takes one
  offset, so the epoch's first entry starts that many offsets later. The
  gap snapshot carries the same offset, so a member that keeps the base and
  one that installs the snapshot agree. The epoch's
  first entry may then start past the log's end only when the log ends
  exactly at that base and the purged id is the entry just before the
  epoch, which is how a re-form's start leaves a copy. It begins a new
  segment, and the base stays below the purged id. The open accepts a
  segment past the one before it only for the same pair, so an append and a
  reopen agree on what is a jump. The segment header carries no flag for
  it, since the epoch file records the jump, and a Raft log of frames has
  no gap segments.
- **A segment reserves its blocks as it fills.** A new segment and a spare
  reserve 1 MiB past the header, or a sixteenth of the segment size if
  that is smaller, as a record segment does. Each time the frames pass half
  of the reservation it doubles, up to the segment size. The append only
  notes the step; it runs on a blocking thread after the append, so an
  append never waits on an `fallocate` while it holds the log. A step that
  has not run yet, or failed, only means a write allocates its own blocks.
  Reserving never moves the file size, so a scan still finds the valid
  bytes ending at EOF.
- **A segment gets its live name only after the one before it is synced.**
  A roll syncs nothing. The new segment starts as `pending-<n>.frames`, a
  blank file made and preallocated ahead of time (or created at the roll
  when none is ready), with its header written into it. The next flush
  syncs the retired segment, then the new one, renames the new one to its
  first index and syncs the directory. Only then does the durable bound
  rise past the old segment. So only the newest live segment can have a
  torn tail, and a sealed segment with one fails the open. At most one seal
  is pending. Meanwhile the new segment may grow past the segment size up
  to a ceiling. The ceiling is twice the most written
  while any of the last 32 seals was pending, between a quarter of a
  segment and a whole one. An append that reaches it with the seal still
  pending writes on into the active segment, because openraft's core awaits
  each append, and the leader holds new writes until the seal lands. No second roll
  happens while a seal is pending, so the rule above holds however large
  the segment grows. `felix_storage_raft_log_seal_ceiling_total` counts
  the appends that reached the ceiling, `felix_storage_raft_log_ceiling_passed_total`
  those that then wrote past the ceiling, and
  `felix_storage_raft_log_roll_fallback_total` the rolls that found no
  spare. Truncation, purges and resets take a
  seal lock before the log's, and the flush holds it only for the rename,
  never across the directory sync. Building a spare syncs the directory
  too, and a failure there poisons the log. After any failed sync of the
  directory, the seal's own sync of it fails as well (see
  `docs/durable-storage.md`, fsyncgate).
- **The open settles provisional files before it lists segments.** It
  first removes a newest live segment whose creation never finished (see
  below), so a restart that crashed while creating its segment does not
  hide the segment a provisional one follows. Then it keeps one
  `pending-<n>.frames` only when it is the only one with a whole header and
  the newest live segment holds a frame, has no torn tail and ends exactly
  at that header's first index and base offset. Then it syncs both, renames
  the provisional one and syncs the directory before it lists segments. Every
  other provisional file is removed. Only a provisional file's header is
  read. An error reading it fails the open, since the file may hold
  written entries. After a process crash the page cache
  still holds both segments, so the check passes and every written entry
  survives, as `Periodic` and `Quorum` need. After a power cut that tore the
  older segment, the newer one was never synced, so removing it loses
  nothing a sync covered. A truncation or reset that removes a provisional
  segment syncs the directory before it returns, so the file cannot come
  back to pass the check after the log was filled again.
- **A durable mark says how far the newest segment was synced.**
  `frames.mark` has the layout of [`durable.mark`](#durablemark-how-far-the-log-was-synced),
  with the segment named by its first index. It is written after each sync
  returns, with no sync of its own, so after a power cut it can lag but
  never runs ahead. The open reads it before the scan. In the newest
  segment, damage at or past the mark is a torn tail and is cut, even with
  sound frames after it: a power cut can drop one unsynced page and keep a
  later one. In a newest segment newer than the mark's, damage anywhere
  past the header is a torn tail: its header was synced before it got its
  live name. A flush that finishes a seal writes the mark only after the
  directory sync, so the mark never names a segment that could still be
  provisional. Damage
  before the mark, damage in any older segment, and a newest segment older
  than the mark's (left when a truncation removed later segments) follow
  the strict rules. A missing or unreadable mark also means the strict
  rules. The open rewrites the mark, synced, once the tail is repaired.
  A truncation moves it back to the cut, synced, before it returns, so
  nothing is appended past the cut while the mark is still past it. A
  separate name keeps a record log's `durable.mark` from being read as
  one.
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
- **A read by offset starts at the entry that holds the offset.** A batch
  entry is one frame, so a read never returns part of a batch.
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
  destination complete or absent. The source is closed first, and a close
  waits out any write still running, a purge's segment removal included,
  so the source cannot change under the copy. It also carries every other file an open
  reads: the purged id, the re-form epochs, the adopted-base mark, the
  reservation, the vote, the commit id (`raft-committed`), the snapshot,
  the carried floor and the forgotten batches.

## Known-generations file

`<id>.gen` names where a sealed segment's first and last known
generations sit (the first and last records not stamped 0). Every log
writes one beside every sealed segment. The open uses the first for the
cross-segment check and the last for the floor. Without the file the open
would have to walk every sealed segment whose ends hold unknown records, on
every start, and a log that is not a Raft log is all unknown.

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
| `flags` other than `0` | Reject: `SegmentFlags`. Unknown bits may change the layout behind them, so they are not masked off |
| Bad header CRC | Reject: `SegmentHeaderChecksum` |
| Short read | `Truncated { needed, available }`: the one shape recovery may repair |
| Bad record header CRC | `RecordHeaderChecksum`: the length cannot be trusted |
| Bad record CRC | `RecordChecksum` |
| A combination of kind bits that is not a listed kind (see [Record kinds](#record-kinds)) | `RecordFlags` |
| `payload_len` over the limit | `RecordTooLarge`, raised *before* any allocation |
| A publisher or a key-and-headers block that does not fit its body | `RecordPublisher`, `RecordHeaders` |
| Offset gap within a segment | `OffsetOutOfOrder` |
| A record whose known generation is below the known one before it, in its segment or the one before | `GenerationFell` |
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
- The record header is 36 bytes, generation included. A file that ends
  inside it is `Truncated`, and the zero-fill rule below measures the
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

`format.rs` pins exact bytes for a segment header and for a record of each
shape. Changing any of them is a format change: bump `FORMAT_VERSION` and
update this document.

```text
SegmentHeader::new(base_offset = 1, created_at_micros = 2):
  46 4C 53 47  00 09  00 00
  00 00 00 00 00 00 00 01
  00 00 00 00 00 00 00 02
  D0 FE 7E 9D
  00 00 00 00

SegmentHeader::sealed(base_offset = 1, created_at_micros = 2,
                      data_key_id = 3, salt = 16 × AB):
  46 4C 53 47  00 0A  00 08
  00 00 00 00 00 00 00 01
  00 00 00 00 00 00 00 02
  00 00 00 03  00 01  00 00
  AB AB AB AB AB AB AB AB AB AB AB AB AB AB AB AB
  7F 57 CC 50

encode_record(offset = 7, timestamp = 9, payload = "hi"), generation 0:
  00 00 00 02
  00 00 00 00 00 00 00 07
  00 00 00 00 00 00 00 09
  00 00 00 00 00 00 00 00
  9C 27 9B A4
  68 4A BC 2F
  68 69

encode_record(offset = 7, timestamp = 9, payload = "hi", publisher = "al"):
  08 00 00 05
  00 00 00 00 00 00 00 07
  00 00 00 00 00 00 00 09
  00 00 00 00 00 00 00 00
  5F D8 8F E4
  64 9B E4 2B
  68 69  61 6C  02

encode_record(offset = 7, timestamp = 9, payload = "hi", key and headers = "k"):
  04 00 00 07
  00 00 00 00 00 00 00 07
  00 00 00 00 00 00 00 09
  00 00 00 00 00 00 00 00
  C4 C6 B5 25
  73 62 52 08
  00 00 00 01  6B  68 69

encode_record_at(generation = 5, offset = 7, timestamp = 9, payload = "hi"):
  00 00 00 02
  00 00 00 00 00 00 00 07
  00 00 00 00 00 00 00 09
  00 00 00 00 00 00 00 05
  EC 4D 6F 2B
  01 BF 2C E8
  68 69

A conditional piece as builds before batch entries wrote it (position 2,
len 5). Decoding it fails with `RecordFlags`, found `0x9000_0002`:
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
  00 00 00 00 00 00 00 00
  B1 C7 E9 D4
  DF 5F 17 E2
  00 00 00 00 00 00 00 05
  68 69
```

## Versions

This build reads segment version 9 and, for sealed segments only,
version 10. It reads index version 3 only.

A segment of any other version is refused at open with
`CorruptionKind::SegmentVersion`, naming the shard, the segment and the
version found. The header is checked before any record, so recovery never
takes a segment of another layout for a torn tail and nothing is cut.
Segments are the data, so they are refused, never rebuilt. 0.8 starts
fresh: the way forward from an older data directory is a new one, not a
second decoder.

The index and the [producer snapshot](#producers-the-producer-snapshot) are
derived from the segments. One of any other version is refused and rebuilt
from its log, never trusted.

Frame segments (flag bit 1) are a version 9 layout too: one batch frame per
Raft entry, written by every durable Raft stream and cache group (the control plane's
metadata log stays a record log; a memory group runs on an in-memory log, where
offsets equal indexes and no frame is written).

Version 9 is frozen. The frame, the offset rule and the snapshot, reservation
and epoch files that carry offsets are final, so a change to what any of them
holds is a version 10 with a migration. Code 9 and the batch-piece record
flags are retired rather than removed: a build refuses them (see "Logs that
hold pieces" in `docs/raft-batch-entries-design.md`), and nothing writes them.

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
that wrote the records from its offset on, on a follower too.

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
trade an outage for a convenience. No record is lost with it.

The entries are bounded, because every open reads the whole file.

**A reset or truncation changes it under the `rewind-pending` marker.** The
records and this file are written in separate steps, so a crash between them
could leave records with no history (so a divergence among them is rebuilt
away rather than truncated in place) or a history over records that are gone. The marker below makes the
pair change as one.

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

A Raft shard directory holds a `replica` file: the highest leadership
generation this broker accepted a leader of the shard at (the Raft term plus
one), the commit offset it knows, one past the last record a majority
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
acknowledged.

The commit offset is written behind the advance that raised it, so no batch
waits on this file. Under `FsyncMode::OnCommit` the write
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
offset again. It is never read back ahead.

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
offset is refused with `StorageError::BelowCommit`.

The one thing that lowers the commit offset is a restore to a backup point
(`DiskLog::restore_to`), run offline against a copy: it writes the lowered
offset here first, then cuts the log to it. See `docs/durable-storage.md`,
"Restoring to a backup point".

## `engine`: which engine writes the directory

0.7 ran a stream shard on a different replication protocol, the hybrid, and
its segments cannot be read as a Raft log: a Raft log holds entries above its
commit index that no majority agreed on. The segments do not say which engine
wrote them, so a Raft shard's directory holds an `engine` file with the one
line `raft`. Only Raft writes it.

- `engine_marker::claim_for_raft` writes it before the shard's log is opened
  for the first time: a temporary file, fsynced, renamed, then the directory
  fsynced. No entry is written to an unmarked directory. It refuses a
  directory that holds segments and no marker, because the hybrid wrote those.
- Every open without `LogConfig::raft_log` refuses a directory that holds the
  marker.
- Any other content is refused: a newer build wrote it.

0.8 does not migrate a hybrid directory. A broker with durable storage
refuses to start, before storage opens, when the root or its `caches` or
`counters` store holds a directory with segments and no Raft copy file
(`refuse_hybrid_data` in `services/felix-broker-service/src/node/startup.rs`,
which asks `felix_storage::raft_copy::hybrid_data_under`). The `groups` and
`dead-letters` stores are not checked: on a Raft root they can hold only
in-memory streams' group state, which is not served after a restart. The message tells the operator
to point `FELIX_DURABLE_STORAGE_DIR` at an empty directory.

A marker may carry a second line, `base <G> <N>`, which the in-place switch
from the hybrid wrote. 0.8 has no switch, and a marker with the line still
reads as a Raft marker.

A metadata store's log is a Raft log with no marker: nothing else ever opens
its directory.

> `crates/server/felix-storage/src/disk_log/engine_marker/tests.rs`,
> `a_raft_directory_is_refused_by_the_hybrid`,
> `a_hybrid_directory_is_refused_by_raft` and
> `an_unknown_engine_is_refused_by_both`.

## `raft-purged`: a Raft log's last purged id

A Raft log (`LogConfig::raft_log`) that has purged entries holds a
`raft-purged` file: the index of the last purged entry, the generation
that stands for its term (the term plus one) and, in versions 2 and 3, the
offset after that entry.

```text
 0   4  magic        u32  "FLPG"
 4   2  version      u16  1, 2 with the end below, or 3
 6   2  reserved     u16  zero
 8   8  index        u64  index of the last purged entry
16   8  generation   u64  that entry's term plus one, never zero
24   8  end          u64  versions 2 and 3: the offset after that entry
24   4  crc          u32  version 1: crc32 over bytes 0..24
32   4  crc          u32  versions 2 and 3: crc32 over bytes 0..32
```

Version 1 means the entry ends at `index + 1`. Version 2 is written only
when it ends anywhere else, so while every entry takes one offset the file
is byte for byte what it was. A version 2 file that spells `index + 1` is
refused, and a build that predates version 2 refuses the file. Version 3
is version 2's layout, end always written, for an id whose next entry comes
after the offset-rule marker (see "The offset rule"); a log emptied by the
purge restarts switched. A build that predates version 3 refuses it, so
none restarts a switched log under the old rule. The end
comes from the log while it holds the entry, and otherwise from the
stored snapshot when the snapshot ends at that entry: a stream group's
snapshot carries its end in the `FLSO` layout (`raft_snapshot_offsets`).
A re-formed voter's start writes the purged id at the gap's end with the
offset its gap snapshot carries, both derived from where the base ends in
the log, so the voter's first append and a learner that installs the
snapshot put the epoch's first entry at one offset. That append refuses a
purged id whose end is not where the base's end puts the gap's end.

Written through a temporary, an fsync, a rename and a directory sync, before
the purge deletes any segment. A purge that ends inside the log returns once
the file is on disk and unlinks the sealed segments wholly at or below
`index` behind it, oldest first, each unlink made durable before the next.
The segments leave the log's list under its lock and are unlinked after the
lock is released, so appends and reads never wait on those syncs.
A crash part way leaves those segments. Their records are not entries,
the open ignores them, and the next purge removes them. An unlink that
fails stops the log: the segment is off the log's list by then, and a later
reset would leave it beside the new base. The log's first index is one past `index`,
or the oldest segment's base when that is higher. Records at or below
`index` that remain in a segment are not entries. When `index` is at or
past the log's last record the log is empty, and the purge resets the
segments to start at `index + 1`, at the offset the file's end names.
An append that restarts an empty log right after the purged id or the
stored snapshot starts at that entry's end too, and an open that finds no
segment starts there. After a snapshot install, the records it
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
highest Raft index it may report as flushed before it raises the file again,
and the offset below which every offset of those entries lies.

```text
 0   4  magic        u32  "FLRS"
 4   2  version      u16  2
 6   2  reserved     u16  zero
 8   8  index        u64  the highest reserved Raft index
16   8  next offset  u64  every offset of an entry through index is below it
24   4  crc          u32  crc32 over bytes 0..24
```

Version 1, written by earlier builds, is 20 bytes: the same header and
index, then a crc32 over bytes 0..16. It still reads, as a next offset of
index + 1. That covers every offset of those entries while no entry holds
more than one record, since an offset is then never above its index. A file
whose length does not match its version, or whose crc does not match, does
not decode. Every write is version 2 and lowers neither number. There is
no downgrade: the version is written on every raise, open, start and
rotation, with no level gate, so an older 0.8 preview refuses a Raft copy
that holds one (`InvalidData` on open). A raise covers the offsets of
the entries it covers, not just their indexes: it goes a million offsets
past the end of the entry that needs it, so a batch entry's offsets stay
under the bound. A start reserves every offset below the epoch's first offset.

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
entry yet reads as never reached. Every release that has `raft-reserved`
has this mark too, so only such an unreleased build is affected. Wipe its
data root, or re-form its Raft shards, before upgrading.

Written through a temporary, an fsync, a rename and a directory sync. A
rotation reads the highest reservation of the old directory and every kept
directory of the shard (a re-form reads the same set, including the
current directory's own file), and writes it into the new directory before the
copy file, so a directory with a copy file always carries what it replaced,
and a crash before that leaves a directory the next open rotates again. It
carries the highest of each number, which can come from different copies.
A kept directory whose reservation is above the current copy's in either
number is never reclaimed.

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
or append by a build that carries this file, with no fleet gate: every
release that runs Raft shards carries it (0.8.0-preview.1 behind the `raft`
build feature, 0.8.0-preview.2 by default), so no older build meets the file. Going back to a build
without it after any copy reserved is unsafe (#2611).

A build that carries this file but reserves only under `periodic` or
`none` leaves an `on_commit` copy unreserved. The first open by a build
that reserves in every mode raises it over the copy's whole log before
Raft counts anything, so an upgraded copy is covered. Every release with
the file reserves in every mode, so only an unreleased build can leave such
a copy.

## `raft-floor`: a Raft stream copy's carried floor

A Raft stream copy that installed a purge snapshot holds a `raft-floor`
file: the highest floor it has served, with the trim that set it.

```text
 0   4  magic        u32  "FLFR"
 4   2  version      u16  1
 6   2  reserved     u16  zero
 8   8  offset       u64  the Raft index of the trim that set the floor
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
A different version is refused, never misread. Under a keyring the file is
sealed whole, as [Sealed state files](#sealed-state-files) describes, since
the headers it keeps are a record's own; nothing can rebuild it, so one that
does not open fails the open.

A Raft copy places every trim, held or carried, by its entry's index.
Past the offset-rule marker a trim takes no offset, so two trims with no
record between them share one, while their indexes still order them and
compare with the commit index a trim waits for. Below the marker the index
is the offset, so a file or snapshot from an older build reads the same.

### The purge snapshot (`FLSP`)

A stream snapshot written for a purge is laid out under its own magic, so
a build that predates purges refuses it instead of reading it as forgotten
producers. It travels in the snapshot message and is stored in
`raft-snapshot`.

```text
 0   4  magic        u32  "FLSP"
 4   4  crc          u32  crc32 over the body
 8   4  forgotten_len  u32
12   c  forgotten    the forgotten producers, as `producers.forgotten` lays them out
 .   8  offset       u64  the carried trim's Raft index
 .   8  floor        u64  the carried floor (the one a member installs against)
 .   4  headers_len  u32
 .   n  headers      the carried trim's headers
 .   -  groups       the group table, to the end
```

### The stream snapshot with its next offset (`FLSO`)

Once the fleet finalizes `raft_snapshot_offsets`, every stream snapshot a
member builds from its log carries the offset after its last entry (for
the gap snapshot a re-form writes, the offset where the epoch's first entry
starts), so a member that
installs it, or restarts over it with a log that no longer holds that
entry, resumes at that offset. A snapshot without one ends one past its
last entry's index, which held for every snapshot written while an entry
took one offset. Until the fleet finalizes the feature a member writes the
older layouts byte for byte, and refuses to write a snapshot whose end is
not one past its index, since an older member would read it that way. A
build that predates the layout refuses it, as it refuses `FLSP`.

```text
 0   4  magic        u32  "FLSO"
 4   4  crc          u32  crc32 over the body
 8   8  next_offset  u64  the offset after the snapshot's last entry
16   1  has_floor    u8   1 when a carried floor follows, else 0
 .   8  offset       u64  the carried trim's index     } only when
 .   8  floor        u64  the carried floor            } has_floor
 .   4  headers_len  u32                               } is 1
 .   n  headers      the carried trim's headers        }
 .   4  forgotten_len  u32
 .   c  forgotten    the forgotten producers, as `producers.forgotten` lays them out
 .   -  groups       the group table, to the end
```

A snapshot whose next entry comes after the offset-rule marker (see "The
offset rule") has magic `"FLSW"` and the same layout. A member that
restarts its log past such a snapshot starts it switched, so its next
empty entry takes no offset, as on the members that kept the marker. The
magic and the next offset sit in the first 16 bytes, which the snapshot
store reads without decoding the rest.

The snapshot's last entry and membership stay in openraft's snapshot
metadata and in `raft-snapshot`'s JSON metadata, which have no offset:
the next offset travels in the data, so the snapshot message and the
stored file carry it the same way.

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
 4   2  version      u16  2
 6   2  epochs       u16  E, the copy's group epoch
 8   8  incarnation  u64  the stream incarnation
16  56  base 1..E    one per epoch, in order:
          0   1  flags        u8   bit 0: the base holds an entry
                                   bit 1: the first offset is recorded
                                   bit 2: the lost range end is recorded
          1   7  reserved          zero
          8   8  base index   u64  the base's last log id: index,
         16   8  base epoch   u64    group epoch
         24   8  base term    u64    and term
         32   8  first index  u64  the epoch's first index
         40   8  first offset u64  the epoch's first offset, else zero
         48   8  lost end     u64  where the lost offsets end, else zero
16+56E 4  crc          u32  crc32 over every byte before it
```

Version 1 has 40-byte bases without the last two fields, and flags of 0
or 1. A file whose bases record no offsets is still written as version 1,
byte for byte as before, so a copy's file changes only once a re-form
records them (metadata level 61). A version 1 base reads with no recorded
offsets: its first offset is its first index.

When a base records a first offset, the copy's log starts the epoch's first
entry there, not at an offset derived from the first index. A recorded
first offset below where the base ends in the log is refused. Until the
fleet finalizes `raft_reform_offsets`, a re-form records the first index as
the first offset, so a broker that predates it, which derives the start
from the first index, starts at the same offset.

An epoch's lost range runs from its base's next offset up to the lost
end: offsets a leader reported committed that the base does not hold. The
rest of the jump, up to the first offset, is padding nobody saw committed.
A re-form takes the lost end from the highest next offset the control
plane holds for the group, capped at the first offset, and leaves it out
when no leader reported one. A lost end above the first offset does not
decode. One below the base's end index does: an entry with no record takes
no offset, so the base's next offset can sit below that index, and a copy
reads the range from its own log. Bases are matched against the control plane's
record by base and first index only: a copy started from a record below
level 61 holds no offsets.

A record carries its term but not its epoch, so the epoch of the entry at
an index is derived from these bases: in a copy at epoch E, it is the
highest epoch e at or below E whose first index is at or below the index.
An index from epoch e's base end up to its first index is a gap that no
record takes. A voter's frame log starts a new segment at the first index
and reads across the jump; see [A Raft log of frames](#a-raft-log-of-frames).
Below every base, it is epoch 0. Log ids are compared by (epoch, term),
then index, so every term of an epoch is above every term of an earlier
one.

Written through a temporary, an fsync, a rename and a directory sync. A
rotation moves it into the kept directory with the rest of the copy. One
that does not decode fails the re-form's reads, and so does one whose
reserved bytes are not zero, whose first index is below its base's end,
whose base n + 1 ends on an entry of an epoch above n, whose flags have a
bit its version does not define, whose offset field is not zero when its
flag is clear, or whose lost end is above its first offset. A file whose
length does not match its version and epoch count does not decode, so a
short file of either version is refused, never read as the other. A kept copy whose file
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

Under a keyring, both `raft-snapshot` and `raft-snapshot.recv` are sealed
in chunks, as [Sealed snapshots](#sealed-snapshots) describes. The control
plane's `store/raft-snapshot` is sealed the same way under its log's
keyring.

A stream shard's snapshot data is empty, or the forgotten producers alone in
the `producers.forgotten` layout, or, once the shard has group writes, both
together. The forgotten producers here are the file's first list, always
empty, followed by the tombstones (count u32, then producer_id, sequence,
last, u64 each), all under the one crc. A member that predates tombstones
refuses the install of a snapshot with them: the data does not parse. The
first list held cut batches in builds before batch entries, and a snapshot
where it is not empty is refused, in every layout below.

```text
0   4  magic          u32  "FLST"
4   4  crc            u32  crc32 over the rest
8   4  forgotten length  u32  zero for none
12     forgotten producers (producers.forgotten layout), then the group table to the end
```

The group table is the shard's consumer groups as of the snapshot's last
entry (`felix-broker`, `GroupTable::encode`). A reader refuses names or
offsets out of order, so one table has one encoding. It reads version 4
only. Versions 1 and 2 carried no acks above the cursor, so reading one as
"no acks" could redeliver acked records, and version 3 carried no attempt
counts or claims settings. 0.8 starts fresh, so a snapshot with an older
table, such as one a v0.8.0 preview wrote, is refused and the shard must be
recreated.

```text
u8   version (4)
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
  u32  attempt counts, then each ascending by offset:
    u64  offset, u32 attempts
u32  settings, then per configured group in name order:
  u32  name length, then the name (UTF-8)
  u8   claims setting: 0 leader, 1 durable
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

## `ballot`: a Raft log's vote

Beside `replica`, once a Raft log has saved a vote: the generation (the term
plus one) and the node id voted for.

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
version 2 file. A Raft log saves one whenever openraft hands it one (see
[Records as Raft entries](#records-as-raft-entries)). A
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
ballot behind `replica` belongs to an older
generation, and the shard opens with no leader and no mark.

Written the same way as `replica`, and before it when a generation is raised,
so the ballot is on disk before anything from that leader is stored or
acknowledged. On open, a ballot at the generation
in `replica` names its leader, one ahead of it is a raise whose `replica`
write has not happened yet and its generation is taken, and one behind it, or
none, names no leader. A Raft log's vote (`DiskLog::save_vote`) relies on
that: it writes only the ballot at a new generation, and the next commit write
carries the generation into `replica`, so a vote costs one file's fsyncs
(issue #2317). A file that is present and does not decode fails the open, as
`replica` does.

An empty leader (`leader_len` 0) is a generation an older release gave up:
no leader is accepted at that generation and only a newer one replaces it. No
current build writes one, and a Raft vote never names an empty leader.

## Retired files

The hybrid engine kept files that nothing reads any more. A shard open
removes `replica-set`, its `replica-set.tmp.<pid>.<n>` temporaries,
`switch-seal` and `switch-seal.tmp` from the shard's directory, and a start
removes `copy-trust`, `copy-trust-kept` and their `.tmp` temporaries from the
durable root. Neither reads them first, so one that does not decode no longer
fails the open. A root that still holds a shard directory the hybrid wrote
keeps its `copy-trust` files: the broker refuses to start on it before the
start runs (`refuse_hybrid_data`, see [`engine`](#engine-which-engine-writes-the-directory)),
and a rollback to 0.7 needs the marks in them.

> `crates/server/felix-storage/src/disk_log/tests/retired_files.rs` and
> `a_start_removes_the_retired_copy_trust_files_unread` in
> `crates/server/felix-storage/src/run_state/tests.rs`.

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
      54+n   1  tenant key tag  u8   version 2 only: 0 no tenant key, 1 a tenant key, 2 not known
      55+n  16  tenant key id   bytes, present only when the tag is 1
 end-4   4  crc          u32  crc32 over every byte before it
```

The version is 1 or 2. A file is written as version 2 only while some entry
names a tenant key, which needs encrypted storage; otherwise it is written
as version 1 byte for byte, so a broker that predates version 2 still opens
it. A broker that predates version 2 refuses a version 2 file at open.

In version 2 the tag and key id record which tenant key the shard's keyring
was wrapped to when the segment was uploaded. A rewrap later does not change
them. They are what the tenant key census counts for offloaded segments, so
a version is not retired while an entry names it. A version 1 entry has no
tag. It reads as "no tenant key" when the shard has no keyring and as "not
known" when it has one, and a shard with a not-known entry makes the census
report its tenant as unsure. When a plaintext shard gets its keyring, the
step that makes it rewrites the file first as version 2 with its entries tagged
"no tenant key", so later opens do not guess. An entry goes with a truncation,
a reset, or the deletion of its copy past `LogConfig::offload_retention`.
Local retention keeps it, so without that bound the version stays pinned,
which blocks a retire and loses nothing.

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

## `offload.removing`: copies being deleted

While a shard deletes copies past `LogConfig::offload_retention`, this file
names them. It has the layout of `offload.manifest`, always version 2, so the
tenant key tag is explicit. It is written before the entries leave the
manifest and removed once the objects are gone. A copy named in both files
belongs to the manifest. The tenant key census counts both. A file that does
not decode deletes nothing and makes the census incomplete, so it blocks
retiring a key; it does not fail the open. A broker that predates it ignores
it, and the copies it names stay in the store until a newer one opens the
shard.

The archive holds the same bytes beside the first copy, as `<key>.removing`,
while the deletion runs. See `docs/durable-storage.md`, "Tiered storage:
offload".

## `producers`: the producer snapshot

Each idempotent producer's place in the log is derived from the marks: for
every producer, the newest sequence held and where its recent batches landed,
plus a batch still waiting for records. Each remembered batch also carries a
digest of its payloads, which is how a leader tells a re-send from a different
batch under the same sequence (see `docs/protocol.md`, "Idempotent producers"). Replaying the whole log on every open
would make opening a large shard slow, so the state is saved at each rollover,
as of the new segment's base offset, once the retired segment is sealed.

```text
 0   4  magic        u32  "FLPS"
 4   2  version      u16  5
 6   2  reserved     u16
 8   8  as_of        u64  the state covers every record below this offset
16   4  producers    u32
20   4  body_crc     u32  crc32 over what follows
24   1  open              1 when a batch is waiting for records, then one `partial`
     4  cuts         u32  always 0
     4  forgotten    u32  always 0
     4  evicted      u32  always 0
     4  carried      u32  always 0
     …  producers × { id u64, last_sequence u64, batches u16,
                      batches × { first u64, last u64, pieces u32 (0), digest } }

partial = producer_id u64, sequence u64, len u32,
          has_first u8 (1), first u64,
          held u32, next u64, pieces u8 (0), digest
digest  = present u8 (0 or 1), value u64 (0 when absent)
```

The `open` batch is a batch at the tail the log holds some records of and
not all. `held` is the position its next record has and `next` is one past
the offset of the last record held. Only a record log has one between
appends: on a Raft log a batch is one entry, so it is held whole or not at
all. A held batch's `last` is `first + len - 1`.

The four tables, the batches' `pieces` and the partial's `has_first` and
`pieces` held cut batches, which builds before batch entries kept. They are
always written empty, 0, 1 and 0. A snapshot with anything else there holds a
cut batch this build cannot account for, so it fails the open with an error
that says so, rather than be rebuilt from a log that may no longer hold the
batch. See "Logs that hold pieces" in `docs/raft-batch-entries-design.md`.

The digest is CRC-64/XZ, chained over the batch's records in order: starting
from 0, each record takes it to `crc64(digest u64 ‖ r u64)`, where
`r = crc64(payload_len u64 ‖ payload)`. For an open batch it covers the
`held` records so far. It is not stored in the records: every replica computes
it from the payloads it holds, on append and when replaying the log, so it is
the same everywhere a batch is. Changing the function is a snapshot format
change.

Only version 5 is read. Any other version is ignored, like a damaged
snapshot, and the state is rebuilt from the log; the open logs a warning
naming the file and the version it found. The snapshot is derived, so that
costs a read of the log and loses nothing.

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
producers the one whose newest batch is oldest is forgotten.

A producer a purge forgot completely is the one thing that is not a function
of the records left, and the snapshot is neither flushed nor kept across a
truncation. So those producers are saved in their own file,
`producers.forgotten`, beside the snapshot:

```text
magic  u32  0x464C5046
crc    u32  crc32 of the rest
count  u32  always 0
count  u32  always 0
base   u64  the installed snapshot's base, u64::MAX for none
count  u32  then count × { producer_id u64, sequence u64, last u64 }   tombstones
```

The two empty lists held cut batches in builds before batch entries. A file
where either is not empty fails the open, as a snapshot holding a cut does.
A file that ends after the first list was written before the rest were kept,
and holds nothing else.

The tombstones are present only when there is at least one. A tombstone is a
producer a purge (or a reset with no snapshot installed) forgot completely:
every batch of it was below the new base. `sequence` is its newest batch and
`last` the offset of that batch's last record. A re-send of that sequence or
an older one is refused with `sequence_expired`; without it, a re-send at
sequence 0 would look like a new producer's first batch and be written
again. At most 4096 tombstones are kept, and past that the one with the
lowest `last` goes. A producer whose tombstone went that way and that then
re-sends its sequence 0 is written again: the one case the tombstones do not
cover. Only the native idempotent path is refused: a Kafka producer keeps its
id across an epoch bump and restarts at sequence 0, so its re-send is written
as before (see issue 2702). Tombstones are derived from committed records
below the base, so a snapshot carries them (see "Idempotent publishes" in
`docs/per-shard-raft.md`).

A build that predates tombstones reads a file with them as damaged and
refuses to open the Raft log.

`base` is the base of the snapshot whose tombstones were taken in last. It
is cleared only once the reset to it has dropped the log, so a reset redone
after a crash still follows the install.

It is written through a temporary and a rename, and flushed with its
directory, before a purge unlinks a segment and before a reset drops the
log. A purge or reset that cannot write it fails and removes nothing. Every
open and every rebuild after a truncation merges it into the table. A reset of
a Raft log buries every producer whose batches are all below the new base,
unless a snapshot at that base was installed: then the snapshot's tombstones
speak for those records. An unreadable file fails the open: the log cannot say what it held.

Under a keyring, both `producers` and `producers.forgotten` are written as
[sealed state files](#sealed-state-files).

A member installed from a snapshot takes in the tombstones the snapshot
carries. A member caught up by copying segments knows only what the records
it was sent say.

A purge or snapshot base is an entry boundary and a batch is one entry, so
a log pruned to an offset and a copy that starts at that offset remember the
same producers, as long as neither bound above was reached.


## `head`: the trim records' head entries

One entry per trim record the log holds, which is everything needed to derive
the head floor: the floor is the largest among the entries below the apply
bound. Every log writes it at each roll, as of the new segment's base offset, after the retired segment is sealed.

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
records after `as_of` are read from the log header by header, and those in
the active segment come from recovery's scan. A missing, short, stale or
damaged file is rebuilt by reading every segment that way, and the open saves a fresh one. A truncation or reset removes it,
durably, before anything is written past the cut.

Like the producer snapshot it is written through a temporary and a rename but
not flushed: one lost to a crash costs a longer open. Under a keyring it is
written as a [sealed state file](#sealed-state-files).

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
the whole log, which is what it exists to avoid. Under a keyring it is
written as a [sealed state file](#sealed-state-files).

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

## `keyring`: a shard's wrapped data keys

One file in a shard directory, written once encryption at rest is on for
the shard. It holds the shard's data keys, each wrapped to the tenant's
hybrid key, so the file alone opens nothing:

```text
 0   4  magic          u32  "FLKR"
 4   2  version        u16  1
 6   2  flags          u16  0
 8  16  id                  the keyring id, random, bound into every key it holds
24  16  tenant_key_id       the tenant hybrid key the entries are wrapped to
40   2  count          u16  1 to 1024 entries
42      entries, oldest first:
         0   4  id          u32  rising, never reused
         4   8  created_ms  u64
        12   2  wrapped_len u16
        14      wrapped     a felix-suite wrapped key ("FLWK")
 end-4   4  crc            u32  crc32 over everything before it
```

Each entry's wrap context is `"felix keyring key v1"`, the length of the
shard's scope as a `u32` and the scope, the keyring id and the entry id, so
an entry copied into another shard's keyring, or under another id, does not
unwrap. The scope is the cluster id's length as a `u32`, the cluster id
and the tenant name, so a keyring copied to another tenant's or cluster's
shard does not open there. New segments use the newest entry. An entry may
be removed only once no segment names it, and the newest entry is never
removed.

The newest entry rotates. When a log makes a segment and the newest entry
is 7 days old or the shard's keys have sealed 256 GiB since the last
rotation (`RotationPolicy`), it starts a rotation on a thread of its own and
seals the segment under the newest key there is now. The segments it makes
after the rotation lands use the new key, so the file and directory syncs
never sit on the append path. The rotation reads the file again under the
shard's rotation lock, checks again that one is due, adds the entry, stores
and syncs the file, and only then publishes the key, so no segment names a
key that is not on disk and two logs due at once add one key. It is
refused, with nothing written, when the file on disk is another keyring or
lacks a key the shard holds; a refused or failed rotation is logged and not
tried again for a minute. A store that fails after its rename has put the
new file in place, so the keys are read back from the file and those are
used, keeping memory and disk the same. The byte count is kept in memory, so a restart
starts it again, and the age still bounds how long new segments keep
taking one key. Only a new segment asks for a rotation, so a shard that
starts no segment keeps its key however old it gets; a prune alone never
adds a key. Every log of a shard shares
one open keyring, so a key one log adds is the one the others read: opens
of one shard directory are serialized, and the second compares the file
with the open keys under the rotation lock, so it is answered the same
handle even while a rotation is storing its key. The code is in
[`encryption/segment_keys.rs`](../crates/server/felix-storage/src/encryption/segment_keys.rs).

An entry goes once no file names it, so deleting data destroys its key. A
rotation, a retention pass that removed segments, and a Raft purge that
removed the last segment under a key each read which keys the shard's files
name: a segment's seal, a sealed snapshot's or sealed file's key id, in the
shard's directory with everything under it (a staging log) and in the
copies `.kept/` holds for it. The rotation and the purge do it on the
rotation's own thread, so neither holds up a log. Compaction's deletes
do not start one, so a key whose last segment compaction removed waits for
the next of those. Entries that no file
names are removed and the keyring is stored, synced. The newest always
stays, and so does the key of any writer that took the keys and has not yet
written the bytes that name its key. A writer holds what it took until
then, and the held copies are checked before the files are scanned, so a
writer that lets go in between has already written its file. That is also
why an empty file, such as a spare segment, can count as naming no key. When the scan cannot be sure, nothing
is removed: a file it cannot read, a segment header that does not decode
(torn by a crash or still being written), or a shard with an
`offload.manifest`, whose copies in the object store name keys no local
file does. The scan is in
[`encryption/named.rs`](../crates/server/felix-storage/src/encryption/named.rs).

A stopped shard can be re-encrypted (`felix-broker reencrypt`): its
keyring gets a fresh entry, stored first, and every file under it that
names an older entry is written again beside itself as
`<name>.reencrypting`, synced and renamed over it. A segment keeps its
header but for the seal (the new key id and a new salt) and every frame or
record at the same position with the same header; only each body, its tag
and the checksum change. A snapshot and a file replaced whole are sealed
anew. The older entries then go as any unnamed entry does. A
`.reencrypting` file a crash left behind is removed by the next run, which
starts with another fresh entry and finishes the job. So is a temporary
the broker was replacing a file through (`head.tmp`, `producers.tmp`,
`producers.forgotten.tmp`, `raft-floor.tmp`, `keys.idx.tmp`,
`raft-snapshot.tmp`, `raft-snapshot.recv`): it is sealed for the final
name, never read, and superseded by the file it was replacing. A snapshot
is resealed a 64 KiB chunk at a time. A subdirectory with a keyring of its
own is a shard of its own and is not rewritten with its parent. The code is in
[`encryption/reencrypt.rs`](../crates/server/felix-storage/src/encryption/reencrypt.rs).

A provider opens a shard's keyring as it opens the shard. A shard with a
`keyring` opens it with the tenant key the file names, current or older,
and is refused when the node no longer holds that key. One wrapped to an
older tenant key is then rewrapped to the current one: every entry is
wrapped again under the new key, the data keys inside unchanged, and the
file is stored and synced; a rewrap that fails is logged and the shard opens
on the older key. A tenant key rotation reaches shards already open the same
way, when the provider is asked to rewrap them
(`KeyringSource::rewrap_open_shards`), and keyrings no shard has open,
closed shards and `.kept/` copies, when it is asked to walk the data roots
(`KeyringSource::rewrap_at_rest`); each of those is rewrapped under its
shard's slot lock, so an open waits for it. A shard without one
gets a new keyring, stored and synced before the shard writes anything,
when its tenant has a key, and stays plaintext otherwise. The code is in
[`encryption/source.rs`](../crates/server/felix-storage/src/encryption/source.rs).

A Raft copy names its tenant in `LogConfig::tenant`, and each open of its
log takes the keyring in the directory the open settles on, since a
rotation or a re-form start changes which directory that is. The keyring
names keys, not records, so a directory holding only its copy file and
keyring is reused, not kept. A rotation that moves a copy into `.kept/`
moves its keyring with it and stores the same keyring in the new copy
before its copy file. A crash after the move leaves it only in `.kept/`, so
the next rotation takes the newest one there. A re-form start that brings
a kept copy's records back gives a copy with no keyring the kept one's,
and refuses a kept copy sealed under another. A copy of a frame log to
another directory carries the keyring with the segments. Before a copy
whose tenant has a key opens, its open marks the root `encrypted-storage`,
since a base pull's staging log and a re-form start write frames past the
Raft log's own marking. The code is in
[`raft_copy/judge.rs`](../crates/server/felix-storage/src/raft_copy/judge.rs)
and [`raft_copy/start.rs`](../crates/server/felix-storage/src/raft_copy/start.rs).

Written to `keyring.tmp`, synced, renamed over `keyring` and the directory
synced, so a crash leaves the old file or the new one. A file that does not
decode, or that names another tenant key than the shard's, is refused and
never rebuilt, since the segments cannot be read without it. The
code is in
[`encryption/keyring.rs`](../crates/server/felix-storage/src/encryption/keyring.rs).

## Sealed state files

Under a keyring, the files a shard replaces whole (`head`, `producers`,
`producers.forgotten` and `keys.idx`) are written sealed: the file's
plaintext layout, as each section above gives it, is encrypted whole as one
AES-256-GCM message.

```text
 0   4  magic        u32  "FXSF"
 4   2  format       u16  1
 6   4  data_key_id  u32  the keyring entry the file's key derives from
10  12  nonce             random
22   …  ciphertext        the plaintext file, encrypted
 …  16  tag
```

The key is `HKDF-Expand(DEK, "felix file key v1" ‖ keyring id ‖
data_key_id ‖ name)`, with `name` the file's name (`keys.idx`, not
`keys.idx.tmp`). The associated data is bytes `0..22`, then the keyring id,
then the name, so a sealed file renamed to another state file, or copied
under another keyring, does not open. A new file always uses the newest data
key and a fresh nonce.

A reader tells a sealed file from a plaintext one by the magic. A plaintext
file, written before the shard had a keyring, is read as it always was and
sealed the next time it is written. A sealed file that does not open, or
that is read without a keyring, counts as unreadable: `head`, `producers` and
`keys.idx` are derived, so they are rebuilt from the log; `producers.forgotten`
is not, so the open fails with `SegmentKey` or an authentication failure,
as a sealed segment would. `keys.idx` is written by streaming without a
keyring; under one, the whole index is built in memory before it is sealed.
`raft-floor` is sealed the same way. The code is in
[`encryption/body_key.rs`](../crates/server/felix-storage/src/encryption/body_key.rs)
and [`encryption.rs`](../crates/server/felix-storage/src/encryption.rs).

### Sealed snapshots

A snapshot can be large and is streamed to peers, so `raft-snapshot` is not
sealed as one message. Its metadata and data are cut into chunks of 64 KiB
(the last may be shorter), each sealed with AES-256-GCM:

```text
 0   4  magic        u32  "FXSN"
 4   2  format       u16  1
 6   4  data_key_id  u32  the keyring entry the file's key derives from
10  16  salt              random, one per file
26  40  header            the `FLSS` header above, in the clear
66   …  chunks            per chunk: its ciphertext, then a 16-byte tag
```

The file's key is `HKDF-SHA-384(salt, DEK)` expanded over
`"felix snapshot key v1" ‖ keyring id ‖ data_key_id`. Chunk *i* uses the
nonce *i* (8 bytes big-endian, then 4 zero bytes); every file has its own
salt and so its own key, which is what makes the chunk number a safe nonce.
A chunk's associated data is bytes `0..26`, then bytes `0..36` of the
`FLSS` header (magic through data length: the snapshot's index, generation
and lengths), then one byte, 1 for the last chunk and 0 otherwise. A
snapshot with no metadata and no data still has one empty chunk. A cut,
reordered or spliced file, or one whose header was changed, does not open,
and a reader can stream it chunk by chunk.

The `FLSS` crc stays over the plaintext header, metadata and data, and is
not part of the associated data: a receive writes it once the data has all
arrived, after the chunks are sealed. The file is
`26 + 40 + body + 16 × max(1, ⌈body / 65536⌉)` bytes, with `body` the
metadata and data lengths together; any other length fails the open.

A sender reads its stored file chunk by chunk and sends the plaintext over
the peer connection; the receiver seals it again under its own keyring as
it writes `raft-snapshot.recv`. A snapshot kept in the clear, written before
the log had a keyring, is still read, and the next install seals its
replacement. A sealed snapshot read without its keyring fails the open, as
a snapshot that does not decode does. The code is in
[`raft_log/snapshot/sealed.rs`](../crates/server/felix-storage/src/raft_log/snapshot/sealed.rs).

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
| `routes` | Every shard assignment that names this node, in the shape the assignment feed sends |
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
rewinds them. A start
without the control plane checks the fields: it may use a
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
again and nothing else says the id is new. A start credits the record only
when all of these hold against the control plane's record of the node:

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
restore check then decides by the same rule. A missing file claims nothing.
An older release neither reads nor writes the file.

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
bound record when the control plane's record names the minted id, has the bound
`registered_at_millis`, and its incarnation is the bound one or the next.

Only the run that wrote the id may bind the record. Any other start removes
an unbound record, so a run that stopped before its first dated registration
loses the credit: a later registration may come after the node ran from
another directory. A start also removes a record naming another id than the
directory's, one the control plane's record does not credit, and one that
does not decode. A rotation removes the record before it writes
`last-rotation`. A start from the view keeps a bound record for the deferred
restore check to decide by the same rule. A missing file claims nothing.
An older release neither reads nor writes the file.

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
an unclean crash rotated it, at a start that found the directory's copies
kept: the lost-copy marker says `kept`, and the control plane's record names
that id or one already listed (a second crash before the new id registered).
Newest first, at most 16. A restore or a replacement for a lost copy adds
nothing. A registration that names one of these ids names this directory's
own copy, so it is no evidence of a wipe. A missing file, or one that does
not decode, names no id, and so does a crash after the id rotated but before
the old id was recorded. An older release neither reads nor writes the file.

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

No 0.8 build writes or reads this layout. It is the cursor value 0.7's
hybrid kept as a cache-log entry on its own root (key: the group's name),
documented so older data is recognised. The two layouts are told apart by
length; the first byte versions the newer one.

```text
Legacy, 8 bytes:
 0   8  offset        u64 BE  where the group resumes

Dependent, 33 bytes:
 0   1  version       u8      2
 1   8  offset        u64 BE  where the group resumes
 9   8  dlq_end       u64 BE  the shard's dead-letter log end at the commit
17   8  dlq_gen       u64 BE  the generation that wrote the entry just below
                              dlq_end, 0 when dlq_end is 0
25   8  origin        u64 BE  the last position the group was put at needing
                              no dead letter
```

A Raft stream shard keeps group state as entries in the shard's own log (see
[Group records](#group-records)), and an in-memory stream keeps it in memory.

## Dead-letter entries

No 0.8 build writes or reads these entries. 0.7 kept a shard's dead letters as cache-log entries in its `dead-letters/`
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

0.7 applied the clear, and a rebuilt group settling dead letters at or above
its cursor, only once the fleet had finalized `group_cursor_dependencies`.

A build before the `clear` entry skips it when it lists dead letters, since
its suffix is not a number, and deletes it with the group. Reading a log
part way through a seek, it sees the dead letters not yet deleted as dead.
