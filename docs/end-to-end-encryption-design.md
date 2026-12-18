# End-to-end encryption: design

Status: decided, not built. Nothing on this page exists yet. It tracks
[#3918](https://github.com/GetFelix/felix/issues/3918), and the decisions are
collected at the end.

[`encryption-at-rest-design.md`](encryption-at-rest-design.md) keeps disks,
backups and offloaded objects unreadable without the cluster's keys. A broker
still holds those keys and serves plaintext to every reader it authorizes.
This design is the other half: a stream whose payloads are encrypted by the
publishing client and opened only by readers that hold a private key the
broker never sees. It reuses the at-rest design's hybrid wrap (suite 1), its
key ids and its wrapped-key encoding, and extends the signed statement from
[`producer-signatures-design.md`](producer-signatures-design.md). It defines
none of them again.

## What it protects

With at-rest encryption, the attacker it stops is someone holding a disk, a
backup or an object without the running broker. End-to-end encryption stops
the broker itself, and its operator, from reading payloads. A broker that is
compromised, or run by someone the publishers and readers do not trust, stores
and forwards ciphertext and never holds a key that opens it.

A hostile broker can still:

- drop a record, delay it, or never deliver the newest ones;
- reorder records across publishers and shards, and serve two readers
  different subsets;
- replay a record it has seen, at a new offset or to a new reader;
- refuse service to anyone.

It can also still see everything that is not the payload: record sizes,
record counts and where each batch starts and ends, timing, the stream and
shard, routing keys, record keys, headers, the publishing principal, producer
ids and sequences, and which data key and which recipients a batch names.
Payload sizes are not padded. A reader that needs sizes hidden pads its own
payloads.

A reader can detect some of these (see "Gaps and replays"). Cryptography
cannot prevent any of them, because the broker decides what a reader
receives.

End-to-end encryption does not replace TLS or at-rest encryption. TLS still
hides headers and routing keys from the network, and at-rest still hides them
from a stolen disk.

## Trust comes from configuration

Everything a reader or publisher trusts comes from its own configuration,
never from the broker or the control plane. That covers four things:

- whether a stream is end-to-end at all;
- the manifest key that vouches for the recipient list;
- the publisher keys a reader accepts;
- the reader's own recipient private key.

The first item matters as much as the others. If a reader learned from the
broker that a stream is encrypted, a hostile broker could say it is not and
serve plaintext records it made up. So a reader configured to read a stream
end-to-end fails closed. It refuses to read, and reports why, when the broker
did not advertise `FEATURE_SEALED_STREAMS`, when `subscribed` or
`stream_shards` lacks `"sealed": true`, and when any payload is not a sealed
record that opens and verifies. There is no fallback to plaintext. The broker's
`sealed` field only lets a reader report a misconfiguration clearly.

## Keys

| Key | What it is | Who holds it |
| --- | --- | --- |
| Recipient key | A suite 1 hybrid key pair (ML-KEM-1024 and P-384), one per reader group | Public half in the stream's recipient manifest; private half with that reader group only |
| Manifest key | A hybrid signing key pair that signs the stream's recipient manifest | The application's administrator; publishers are configured with its public half |
| Publisher key | A hybrid signing key pair per publisher | Private half with the publisher; readers are configured with the public halves they trust |
| Data key | 32 random bytes, per publisher, rotated | The publisher in memory; readers after unwrapping it |
| Batch key | HKDF-SHA-384 of the data key, the shard, the producer id and the sequence | Never stored; derived on both sides |

A recipient key's id is the at-rest key id: the first 16 bytes of SHA-384
over the label and both public keys, as `felix-keys` computes it. So the same
key pair can be named the same way in both designs.

### Several recipients

A stream has one or more recipient keys, one per reader group: say one for
analytics and one for the billing service. Every data key is wrapped to every
active recipient, so removing a group means dropping its key from the
manifest, not re-keying the other groups. A reader group can hold several
recipient keys over time, which is how rotation works (below).

### The recipient manifest

The list of recipients is the most sensitive thing in this design. Anyone who
can add a public key to it reads every record written after. So publishers
must not take the list from the broker or the control plane on trust.

The manifest is a small signed document: the tenant, namespace and stream, a
version number, a `valid_until` time, and each recipient's key id, label and
public key. The manifest key signs it with the same signature suite as
publisher signatures. The control plane stores it with the stream's metadata
and serves it to whoever may publish, but only to distribute it.

A publisher checks the signature against the manifest key it was configured
with and refuses a manifest that fails, has expired, or has a lower version
than one it has already seen. When its manifest expires and it cannot get a
newer valid one, it stops publishing and says why. Publishing to a recipient
list nobody has vouched for lately is the failure this guards against.

The expiry exists because a publisher that has just started has seen no
version yet. A hostile control plane can hand it an older manifest that is
still valid, one that names a recipient since removed. Nothing in the
manifest can stop that; `valid_until` bounds it. So a removal is complete
only once every manifest that names the removed recipient has expired, and
the validity period is the price of that window. Someone holding the manifest
key has to re-sign before `valid_until`, which means either a person on a
schedule or automation that holds the key. That trade-off, and rotating or
revoking the manifest key itself, are decision 8.

### The data key and the batch key

Each publisher makes a data key when it starts, and a new one every 24 hours
or every 2^24 batches, whichever comes first, and at once when the manifest
changes. Both limits are settings. They are long because every data key costs
an entry in each shard's key table for as long as the shard holds records
under it (see "The key table"). The data key is never written to disk. A
publisher that restarts makes a new one, because its sequences may start
again and a reused key with a reused sequence would reuse a nonce.

The data key is wrapped to each recipient with suite 1, exactly as the
at-rest design wraps a shard's data key. Only the `context` differs:

```text
"felix-e2e-v1" ‖ tenant ‖ namespace ‖ stream ‖ publisher key id ‖ data key id
```

each string length-prefixed. The cluster id is left out on purpose, unlike at
rest, so that a mirrored copy of the stream in another cluster still opens. It
means an envelope can be copied to a stream with the same tenant, namespace
and stream names in another cluster. That gives an attacker nothing: the
envelope opens only for its recipient, and the reader still checks the data
key's commitment and the batch's signature, so a copied envelope cannot make a
forged record verify.

The data key's id is 16 random bytes. Its commitment is 32 bytes of
HKDF-SHA-384 of the data key with the info string `"felix-e2e commit"`. The
commitment goes into every signed batch, and a reader checks it after
unwrapping. AES-GCM does not commit to its key, so without this a dishonest
publisher could wrap a different data key to each reader group and show each
group different plaintext under one signed ciphertext.

Each batch gets its own key:

```text
batch_key = HKDF-SHA-384(salt = "felix-e2e batch v1", ikm = data_key,
                         info = shard ‖ producer_id ‖ sequence), 32 bytes
```

The shard is in there because an idempotent producer numbers its batches per
shard, so a producer id and sequence alone repeat across shards.

### Encrypting a record

Every record of a batch is sealed on its own with AES-256-GCM under the batch
key. The nonce is the record's position in the batch, 4 bytes big-endian,
after 8 zero bytes. A batch key seals one batch, and a position appears once
in it, so the nonce needs no state.

Each record is sealed separately because the broker keeps working in records.
A subscriber can start at any offset, a trim can cut through a batch, a
consumer group claims single records and a `stream_read` page ends wherever
its count does. Each of those would break if a reader needed the whole batch
to open any of it.

The associated data binds the record to where it was published:

```text
"felix-e2e-v1"
data suite                             u16, 1 = AES-256-GCM with HKDF-SHA-384
tenant, namespace, stream              length-prefixed UTF-8
shard                                  u32
publisher key id, data key id          16 bytes each
producer_id, sequence                  u64, u64
position, count                        u32, u32
SHA-384 of the record's key and headers block, or 48 zero bytes if none
```

The offset is not in it. Offsets are assigned by the broker when the batch is
appended, after the client has sealed it, so the client cannot know them. The
producer id and sequence take their place: they name the batch uniquely
within the shard and the client knows them before it sends. Hashing the
plaintext key and headers means they stay readable to the broker but cannot
be changed without the record failing to open.

A re-send of a batch whose answer never came sends the same sealed records
again. The client keeps the sealed batch until it is acknowledged and never
seals it a second time. That keeps the idempotent producer's payload digest
matching, and means two different plaintexts are never sealed under one
batch key and nonce, even when the application builds the batch again.

## Publisher authenticity

Encryption alone does not say who wrote a record. The recipient public keys
are public by design, so anyone holding them can make a well-formed sealed
batch: another tenant's client, a publisher the readers never meant to trust,
or the broker. A reader group that can open a data key can also seal new
records under it.

Broker authentication does not close this. The broker checks the publishing
connection's token and stamps the principal on the record, but in this design
the broker is the party not trusted. It can stamp any principal it likes, and
it can append records nobody published.

So every batch on an encrypted stream is signed by its publisher, and readers
check the signature against a list of publisher keys they trust.

### The signed statement

The statement extends the producer signatures design's. Every field is
covered, including the version and suite ids, so a signature cannot be moved
to another format or suite:

```text
"felix-e2e-batch-sig-v1"               22 ASCII bytes, the domain prefix
signature suite                        u16
sealed record version                  u8, 1
data suite                             u16
tenant, namespace, stream              u16 length + UTF-8 each
shard                                  u32
producer_id, sequence                  u64, u64
count                                  u32
publisher key id                       16 bytes
data key id                            16 bytes
data key commitment                    32 bytes
h_0 .. h_(count-1)                     48 bytes each
```

`h_i` is SHA-384 over record `i`'s sealed bytes from its version byte to the
end of its tag. The signature block, which only the last record has, is never
hashed, so the last record's hash is well defined and the same with or
without it.

Signing the sealed records lets anything that has the ciphertext check the
signature, including a broker later if brokers ever verify (see decision 6).
The commitment ties the signature to one data key.

The signature is hybrid, in the same spirit as the wrap: ML-DSA-87 (FIPS 204)
and ECDSA on P-384 with SHA-384, both over the statement, both required to
verify. The statement's first fields name the suite, so neither half can be
stripped and passed off as a single-algorithm signature. A signature is 4,627
bytes of ML-DSA plus 96 of ECDSA. A publisher's public key is 2,592 plus 97.
Both are in `aws-lc-rs` 1.19, which Felix already links; its ML-DSA API is
stable since 1.18. This is a new signature suite id; the producer signatures
design's Ed25519 is another, so a reader can tell them apart.

### Verifying one record at a time

The last record of a batch carries the signature block: the signature suite,
the publisher key id, all `count` hashes and the signature. Any record of the
batch can then be checked on its own: hash it, compare the hash with entry
`position` of the list, and verify the signature once per batch. A reader
caches verified batches by producer id and sequence, so the signature is
checked once however many of the batch's records it sees.

The block goes on the last record because trims and retention both remove a
prefix of the shard: while any record of a batch is left, its last record is
too. A reader holding record `position` of `count` at offset `o` finds the
last one at `o + count - 1 - position`, because a batch's records always take
consecutive offsets in one shard:

- A publish goes to one shard. `resolve_route` in
  `services/felix-broker-service/src/serving/quic/handlers/publish/route.rs`
  resolves a single shard per publish, and the batch is written to that
  shard's log only.
- A durable shard is a Raft group, a group of one on a standalone broker.
  `Broker::propose_idempotent` in
  `crates/server/felix-broker/src/broker/publish/proposed.rs` stores an
  idempotent batch as one log entry, so the log holds all of it or none, and
  a multi-record batch is refused until the fleet finalizes
  `raft_batch_entries`. One entry takes one run of offsets.
- Where a log takes the append itself, `Broker::claim_batch_idempotent` in
  `crates/server/felix-broker/src/broker/publish.rs` writes the batch with
  one `StreamLog::begin_append_marked` call
  (`crates/server/felix-broker/src/durable.rs`), which takes the whole
  batch's range at once through `DiskLog::append_claimed`. The one case that
  writes a batch in two parts, finishing a batch whose leader stopped partway
  (`ProducerSequence::Partial`), goes through `StreamLog::continue_batch`,
  which writes nothing unless the held start is still the last thing in the
  log; the broker then classifies the batch again. So the two parts are
  adjacent.

The reader still checks that the record it fetched names the same producer
id, sequence and data key, so a broker that serves a different record there
is caught.

Decided: end-to-end streams are durable in the first version. An in-memory
stream has no `stream_read` to fetch a batch's last record with, and loses its
producer sequences with its leader, which the replay checks depend on. Creating
an encrypted in-memory stream is refused until both are built (#3922).

What each case costs:

| Case | What the reader does | Cost |
| --- | --- | --- |
| A subscriber reading forward | The last record arrives with the batch, usually in the same frame | Holds at most one unverified batch per publisher and shard, bounded by the stream's batch size limit |
| A subscriber that starts mid-batch | Reads on to the batch's last record before releasing anything | None beyond that wait |
| A trim or retention cut through a batch | The last record is still there; the surviving records verify | None |
| A consumer group claim of one record | Fetches the batch's last record with `stream_read` at the offset above, then verifies | One extra read per batch not yet seen, and the consumer needs read permission on the stream as well as `group.consume` |
| Dead letters and redrive | Work on offsets in the same stream, so the record is still where it was sealed and verifies as before | None |
| An application copying a record to another stream | The AAD names the original stream, so the copy does not open there. Copy the sealed record as the payload of a new record, or open it and publish it again under its own signature | Defined by the application |

The block on the last record is about 4.7 KiB plus 48 bytes per record of the
batch, so about 48 bytes per record at large batch sizes. A Merkle tree with a
proof in every record was weighed: it saves the hash list but costs every
record `log2(count)` hashes, and still needs the signature fetched from
somewhere. Signing every record was rejected at 4.7 KiB each.

### The trusted-publisher list

The list comes from the reader's own configuration, through the same key
resolver the producer signatures design gives the Rust client: a publisher
key id goes in, a public key and a name come out, or nothing. On an encrypted
stream the reader refuses unsigned batches and batches from keys it does not
know. There is no setting that accepts them, because an unsigned record on an
encrypted stream is exactly what a forgery looks like.

## Gaps and replays

The sequence numbers are the idempotent producer's: per producer id, per
shard, from zero, and covered by the AEAD and the signature. Every record also
has a stable id the client exposes to the application: publisher key id,
producer id, shard, sequence and position.

A subscription that reads one shard forward keeps, per publisher key and
producer id, the highest sequence it has released. That mark belongs to the
one subscription and holds only while it reads forward. Within it, a reader
can detect:

- a replayed batch: its sequence is at or below the mark, so the reader drops
  it;
- a missing batch: the sequence jumps;
- a missing record inside a batch: a position is absent before the next batch
  starts;
- a record moved to another stream, shard or tenant, or with altered key or
  headers: it fails to open.

Reading backwards on purpose starts fresh. A seek, a rewind, or a new
subscription from an earlier offset drops the marks for that shard, because
reading old records again is what was asked for. A reader that restarts from
its committed offset keeps its marks with that offset, or a replay from before
the restart would look new. The Rust client stores them beside the offset when
it stores the offset itself, and documents the rest.

Consumer groups get no sequence checks. Claims arrive out of order, a record
whose claim timed out is delivered again, several members share one shard,
and redrive hands a dead letter back. All of that is legitimate, and a replay
by the broker looks the same as any of it. Group consumers are at-least-once
already, so they deduplicate on the record id above; that is also how they
absorb a replay. A group consumer cannot detect a gap.

What no reader can detect:

- the newest batches withheld, or everything delayed: no later record shows
  the hole;
- batches dropped across a producer restart, since the new run starts at a
  new producer id and the reader cannot tell the old run's last sequence;
- ordering between publishers or between shards, which the broker chooses;
- a hole at the start of what it reads, because a reader that starts at an
  offset, or after retention or a trim, takes the first sequence it sees as
  its starting point;
- two readers being shown different subsets.

Two things narrow this, both optional. The first batch under a new data key
can sign the previous data key's id and the last sequence it used per shard,
which lets a reader notice a lost tail when a publisher rotates, though not
when it restarts. And an application that needs to bound delay can publish a
signed heartbeat on a schedule and have readers alarm when it is late. Felix
does not build either into the first cut.

## Rotation and removal

Rotating a reader group's recipient key: add the new public key to the
manifest beside the old one, so publishers wrap to both. Once every publisher
has moved to the new manifest, drop the old key from it. The old private key
must be kept while any record in the stream has a data key wrapped only to
it. The broker knows which recipient ids each stored data key was wrapped to
(see "The key table"), so it can answer which recipient keys live records
still need, and `felixctl` shows when an old key is no longer needed.
Retention then ages the old records out.

A reader group that holds both keys can instead re-wrap old data keys to its
new key and add the new envelopes to the broker's key table. No record is
re-encrypted, since the data key does not change, and the reader can check
the commitment as before. After that the old private key can be destroyed
early.

Adding a reader group gives it every record written after publishers pick up
the new manifest. It gets older records only if a group that can already
read them re-wraps their data keys to it, the same way.

Removing a reader group: drop its key from the manifest. Publishers rotate
their data key at once, and nothing written after is wrapped to it. What
removal cannot take back:

- records the group already read, and data keys it already unwrapped;
- records still in the stream under data keys wrapped to it. An honest broker
  can stop serving the stream to that group through RBAC and drop its
  envelopes from the key table, but a group that copied the ciphertext and its
  envelopes keeps them;
- records written by a publisher that has not yet seen the new manifest, or
  that was handed an older one still inside its `valid_until`.

If the removed group's private key leaked, the only complete answer is to let
retention remove every record written while it was a recipient.

## Wire and broker

### The stream setting

A stream gets an optional `end_to_end` object in its metadata, set when it is
created: the signed manifest, and the limits publishers must follow. Absent
means a plaintext stream, so every stream that exists today, and every frame
sent to one, stays byte-identical. The control plane takes the manifest's
recipient ids out of the signed document for the broker's checks, and accepts
a new manifest only if its version is higher.

A stream cannot be switched to end-to-end after creation, or back. A stream
with both kinds of record would have readers guessing which records to
trust.

Brokers learn the setting with the rest of the stream's metadata. A cluster
creates an encrypted stream only after it finalizes a new `sealed_streams`
fleet feature, because a broker that does not know the setting would ignore it
and accept plaintext.

### Negotiation

Two new bits, both offered and answered on `auth` like the others, and
neither in `ORIGINAL_V1_FLAGS` or the 0.8 baseline:

- `EXT_SEALED_BATCH`, the next free bit of the extension word (`0x0000_0004`
  as this is written). It changes the publish batch's layout, so it is an
  extension bit, not a feature.
- `FEATURE_SEALED_STREAMS`, the next free bit of the second feature word. It
  says the broker answers `sealed_keys` and sends `"sealed": true` on
  `subscribed` and `stream_shards` for an encrypted stream. The field is sent
  only to a client that offered the bit, so other clients get the frames they
  always did.

A subscriber needs no new layout. Sealed records are payloads, so an old
client reading an encrypted stream receives ciphertext it cannot open, which
is harmless. A client configured for end-to-end reading fails closed without
the feature, as above.

### The batch header

A publish to an encrypted stream is a binary idempotent batch (`0x0100`) with
`EXTENDED` set and `EXT_SEALED_BATCH` in the extension word. The sealed block
follows the other prefixes, before the count:

```text
u8      version                 1
u16     data suite              1
u8      envelope_count          0 when the shard already holds this data key
u8[16]  data key id
u8[16]  publisher key id        present only when envelope_count > 0
u8[32]  data key commitment     present only when envelope_count > 0
repeat envelope_count times:
  u8[1737] wrapped key          FLWK encoding, suite 1
```

A wrapped key is 1,737 bytes: the 24-byte FLWK header (magic 4, suite 2,
reserved 2, recipient key id 16), then the ML-KEM-1024 ciphertext (1,568),
the ephemeral P-384 key (97) and the sealed key with its tag (48). That is
`WRAPPED_KEY_LEN` in `crates/server/felix-keys/src/wrapped.rs`. The at-rest
design's prose lists the parts without the magic and reserved bytes.

A publisher sends the envelopes on every batch to a shard under a data key
until one of those batches is acknowledged, and only the key id after that.
A batch that got no answer, or a `not_leader` answer, is re-sent with its
envelopes; the envelopes are outside the payload digest, so this is still the
same batch to the idempotent producer. After `stale_recipients` the publisher
fetches the manifest, makes a new data key and starts again with envelopes.
If a shard answers `unknown_data_key`, because the table dropped the entry
after retention removed every record that named it, the publisher sends the
envelopes again.

Each record's payload is a sealed record:

```text
u8      version                 1
u8      flags                   bit 0: the signature block follows the tag
u16     data suite              1
u8[16]  data key id
u64     producer_id
u64     sequence
u32     position
u32     count
u8[n]   ciphertext and 16-byte tag
if bit 0 (last record only):
  u16   signature suite
  u8[16] publisher key id
  u8[48 × count] h_0 .. h_(count-1)
  u32   signature length
  u8[]  signature
```

That is 60 bytes per record over the plaintext, plus the signature block once
per batch. The producer id, sequence, position and count repeat in every
record because the broker stores and serves records, not batches, and a
reader that gets one record alone must still be able to place and open it.

### The key table

Every shard of an encrypted stream keeps a table. An entry is keyed by the
principal that sent it and the data key id, and holds the publisher key id,
the commitment, the envelopes, and the highest offset of any record that names
that data key.

Entries are first writer wins, per principal. A batch that brings envelopes
for a data key id its principal already registered keeps the existing entry;
an identical re-send is answered as normal, a different one is refused with
`invalid_request`. Keying by principal means one tenant client cannot squat
another's data key id to block its publishes. A reader's `sealed_keys` request
returns every entry for the data key id, at most a few, and the reader keeps
the one whose envelope opens and whose commitment matches the signed batch, so
a squatted entry costs a lookup and nothing else.

The table is capped at 1,024 live entries per shard, as the at-rest keyring
caps its data keys (`MAX_DATA_KEYS`), and at 64 per principal. Both are
settings. A batch that would add past either cap is refused with
`key_table_full`, which a publisher can retry once retention frees entries.
With the default rotation of 24 hours and 7 days of retention, a publisher
holds about 8 entries per shard, so a shard fits about 128 publishers.

Garbage collection needs no per-segment index. Trims, retention and a Raft
purge only ever remove a prefix of the shard, so an entry is dead once the
shard's first offset passes the entry's highest offset. The leader updates
that offset as it appends, and drops dead entries when the log start moves.

On Raft, an entry is added in the same log entry as the batch that brought
it, so every member holds the same table and a new leader serves it. It is
part of the shard's Raft snapshot. With 1,024 entries and four recipients,
the table is about 7 MiB, which every snapshot carries; the cap is what bounds
it. Outside Raft it lives in a `sealed-keys` state file beside `producers`,
replaced whole.

The table cannot just be rebuilt from the records that carried the
envelopes, because retention can delete the batch that brought a key while
later batches under it remain. For the same reason, tiered offload uploads a
copy of the table with the segments it covers, as the at-rest design does
with the keyring, so an offloaded segment can still be read.

A reader asks for keys it has not seen with `sealed_keys`: the stream, the
shard, the data key ids and its own recipient key id. The answer has, per
entry, the publisher key id, the commitment and the one envelope wrapped to
that recipient, about 1.8 KiB. A broker that leaves an envelope out only
stops the reader reading, which it could do anyway.

### What the broker refuses and checks

On an encrypted stream the broker refuses, with `invalid_request` and
`detail.reason` = `sealed_required`, and writes nothing:

- a JSON publish, a binary batch without `EXT_SEALED_BATCH`, and a batch that
  is not idempotent;
- `publish_if` and `commit`, until they get a sealed form;
- a publish through the Kafka or MQTT listener, whose clients cannot seal.

A fire-and-forget batch cannot be told, so it is dropped and counted, as
headers are.

What the broker still validates on a sealed batch:

- the sealed block and every sealed record parse, with no bytes left over;
- every record names the block's data suite and data key id, and the batch's
  producer id and sequence;
- positions run from 0 to count minus 1, count matches the batch, only the
  last record carries a signature block, and that block holds `count` hashes;
- the data key is in the shard's table for this principal or the batch brings
  its envelopes, and the envelopes name every recipient of the current
  manifest, so a publisher with a stale manifest is told (`detail.reason` =
  `stale_recipients`) rather than leaving a group unable to read;
- the key table's caps;
- the token's permission, quotas and sizes, as for any publish.

It cannot check the AEAD tags or the signatures in the first cut. An honest
broker could verify signatures the way the producer signatures design's
Design B does, if the trusted-publisher list were registered with it.
Decision 6 leaves that for later.

```mermaid
sequenceDiagram
    participant P as Publisher
    participant B as Broker
    participant R as Reader
    P->>B: first batch under a data key: envelopes + sealed, signed records
    B->>B: check layout, recipients, producer sequence, caps
    B->>B: store records, then add the data key to the key table
    B-->>P: publish_ok
    B->>R: event batch: sealed records
    R->>B: sealed_keys(data key id, own recipient id)
    B-->>R: envelope, publisher key id, commitment
    R->>R: unwrap, check commitment, verify signature, open, release in order
```

## What does not work on an encrypted stream

Anything that needs to read a payload on the broker side stops working.
Each one either refuses at creation or says so in the docs:

| Feature | On an encrypted stream |
| --- | --- |
| Schema checks | Felix has none today. Any added later must refuse an encrypted stream when the check is attached. |
| Content filters on payloads | Felix has none today; same rule. Filters on routing keys, record keys and headers still work, because those stay plaintext. |
| felix-gateway | The gateway relays JSON and publishes for browsers as itself, so it cannot seal for them. Publishing through it is refused; reading delivers sealed payloads the browser cannot open without the client code. Documented, with browser support as a later step. |
| Kafka and MQTT listeners | Publishing is refused. Kafka fetch and MQTT delivery hand out the sealed payload unchanged, which an application can open with a Felix client library. Documented. |
| Caches and counters | Not covered. A counter is arithmetic the broker does, so it cannot be encrypted at all. An application can seal cache values itself; a sealed cache format is not part of this design. |
| Atomic commits and `publish_if` | Refused until they have a sealed form. |
| Key compaction | Felix streams have none yet, and cache compaction works on cache keys. Compaction by record key would still work, since keys are plaintext or a keyed hash that is stable per key. |
| Consumer groups | Work, with the costs in "Verifying one record at a time" and no sequence checks (see "Gaps and replays"). |
| Producer signatures in headers | Not used. The signature lives in the sealed record instead of a `felix.sig` header. |

## SDK conformance

Every client must write and read exactly the same bytes, so the format is
defined once, here and in `docs/protocol.md` when it is built, and checked
with shared vectors.

The Python, Node.js and C clients wrap the Rust client and the C# client
binds the C library, so the sealing and verifying code is written once, in
Rust, and each binding exposes it: a way to give the publisher its key and
the manifest key, and the reader its recipient private key, the streams it
reads end-to-end and its publisher key resolver. Third-party clients, and a
browser client later, implement the format from the vectors.

Two kinds of test follow the layout that exists:

- Byte vectors in `crates/protocol/felix-wire/tests/vectors/`, beside the
  record headers ones: `sealed_publish_first` (a batch bringing two
  envelopes), `sealed_publish` (a batch naming a known key), and the sealed
  records and signed statement inside them, with every key, nonce, random
  value and the expected plaintext in the JSON so any language can rebuild
  and open them. The wrap itself is already pinned by `felix-keys`' suite 1
  vector, which a client checks too. Negative vectors cover a flipped tag, a
  moved record (other shard, other sequence), an altered header, a wrong
  commitment, a hash list that does not match, and a signature by an unknown
  key; each must be refused.
- Scenarios in `crates/testing/felix-conformance/scenarios.toml`, under a new
  "End-to-end encryption" section and run by `felix-conformance verify`:
  round trip, reader refuses an unsigned batch, reader refuses an unknown
  publisher, reader fails closed on a plaintext stream it was told is
  encrypted, broker refuses a plaintext publish, replay dropped, gap
  reported, one record verified alone after a trim through its batch,
  recipient removal (a removed group cannot open what is written after), and
  a reader opening records under a rotated data key. The client fixture gains
  an encrypted stream with two recipient groups.

## What the at-rest work must not close off

The at-rest work is being built now. This design depends on it in these
ways:

- The suite code has to stay usable by clients. Where it lives is decision 9.
- `context` stays a byte string the caller chooses. The suite must not add
  the cluster id or keyring fields itself; this design binds different
  fields.
- Suite ids are one registry. A suite number means the same thing in both
  designs, so suite 2 (the HPKE RFC) is available to both, and signature
  suites get their own numbers in the same place.
- The wrapped-key encoding stays a fixed length per suite, so the sealed
  block can carry it without its own length.
- Whole-file sealing has to take new state files. The per-shard
  `sealed-keys` table is another file replaced whole, like `producers`, and
  offload has to carry it like the keyring.
- Nothing may assume payloads compress. At rest seals sealed payloads again;
  that costs a tag and is fine, but a later compression step would gain
  nothing on encrypted streams and should not be on by default for them.

## Decisions

1. **Wrapped keys live in the shard's key table.** Decided: a publisher sends
   the envelopes in the batch header on first use per shard, and the broker
   keeps them in the shard's key table. Sending every envelope in every batch
   needs no broker state but costs about 1.7 KiB per recipient per batch,
   many times a small payload. A table in the control plane would grow with
   every rotation of every publisher, in a store not meant for data.
2. **The signature suite is ML-DSA-87 with ECDSA P-384.** Decided: it is the
   CNSA 2.0 choice and pairs with the wrap's ML-KEM-1024 and P-384. ML-DSA-65
   with Ed25519 would save about 1.3 KiB per batch. Both are measured before
   the wire format is frozen, since the signature block's size and the suite
   id are part of it, but the suite is settled.
3. **Every batch is signed.** Decided: small batches pay about 4.7 KiB and one
   hybrid signature each. Signing a hash chain every k batches can follow as
   an option; it makes a reader wait for the next signature before releasing
   anything.
4. **An application-held manifest key vouches for the recipient list.**
   Decided: publishers pin it, and the control plane only stores and serves
   the signed manifest. If the control plane vouched, a compromised control
   plane could add itself as a recipient, which is the attack this feature
   exists to stop.
5. **Routing keys and headers stay plaintext.** Decided: by default, with a
   client helper that replaces the routing key with HMAC-SHA-384 under an
   application-supplied secret. Felix routes on whatever bytes it gets, so the
   broker needs no change. Anything secret belongs in the payload.
6. **Brokers do not check signatures in the first cut.** Decided: readers that
   verify are what protect against a hostile broker. Honest brokers refusing
   forged writes needs the trusted-publisher list registered with the
   cluster, which the producer key registry in the producer signatures design
   would provide later.
7. **Browsers are not in the first cut.** Decided: publishing through
   felix-gateway is refused. Browsers do not offer ML-KEM or ML-DSA through
   WebCrypto yet, so a browser client would ship them as WebAssembly, which
   is its own piece of work.
8. **The manifest is valid for 24 hours and re-signed daily.** Decided: it is
   signed with the publisher signature suite, a `felixctl` job holding the
   manifest key re-signs it, and a publisher whose manifest has expired stops
   publishing. A longer validity would keep the key offline more of the time
   but widen the window in which a fresh publisher can be handed a superseded
   manifest that still names a removed recipient. The key rotates by a
   handover: the old key signs a manifest naming the new key, and publishers
   that verify it pin the new one. A leaked manifest key cannot be revoked in
   band, since the thief can sign handovers too; recovery is to configure
   every publisher with a new key and rotate every recipient the thief could
   have added.
9. **The shared suite code moves to an Apache-2.0 crate.** Decided: the wrap,
   the key id, the wrapped-key encoding and their vectors move before the
   at-rest work makes `felix-keys` their only home, tracked in
   [#3921](https://github.com/GetFelix/felix/issues/3921). `felix-keys` is
   AGPL-3.0, as a server crate, and `felix-client` is Apache-2.0, so the
   client cannot depend on it. Custody stays in `felix-keys`. The primitives
   come from `aws-lc-rs` 1.19 (`ISC AND (Apache-2.0 OR ISC)`) and
   `aws-lc-sys` 0.47 (ISC, Apache-2.0, MIT and BSD-3-Clause parts), which
   provide ML-KEM and ML-DSA; both are permissive and already linked by the
   client through rustls. No separate ML-KEM or ML-DSA crate is in the tree.

## Plan

Each step is a branch with its own tests.

1. This design.
2. The Rust client and the broker: the shared suite crate from decision 9;
   the signature suite; the sealed block and sealed record codecs in
   `felix-wire` with the byte vectors; the `end_to_end` stream setting, the
   `sealed_streams` fleet feature and manifest handling in the control plane;
   the broker's refusals, checks, key table and `sealed_keys`; sealing,
   verification and the key resolver in the Rust client; and the conformance
   scenarios. Benchmarks of the hybrid signature and of a sealed publish at
   batch 1 and 64 go in this step.
3. The other clients: Python, Node.js, C and C# expose the Rust client's
   implementation and pass the scenarios. Third-party clients get the vectors.
4. The docs-site: a security page for end-to-end encryption, a row on the
   threat model page, the status table on "What Felix is for", and
   `docs/protocol.md` for the new bits and layouts.
