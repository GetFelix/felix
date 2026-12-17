# End-to-end encryption: design

Status: proposed, not built. Nothing on this page exists yet. It tracks
[#3918](https://github.com/GetFelix/felix/issues/3918), and the open questions
are at the end with a recommended answer for each.

[`encryption-at-rest-design.md`](encryption-at-rest-design.md) keeps disks,
backups and offloaded objects unreadable without the cluster's keys. A broker
still holds those keys and serves plaintext to every reader it authorizes.
This design is the other half: a stream whose payloads are encrypted by the
publishing client and opened only by readers that hold a private key the
broker never sees. It reuses the at-rest design's hybrid wrap (suite 1), its
key ids and its wrapped-key encoding, and the signed statement from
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
timing, the stream and shard, routing keys, record keys, headers, the
publishing principal, producer ids and sequences, and which data key and
which recipients a batch names. Payload sizes are not padded. A reader that
needs sizes hidden pads its own payloads.

A reader can detect some of these (see "Gaps and replays"). Cryptography
cannot prevent any of them, because the broker decides what a reader
receives.

End-to-end encryption does not replace TLS or at-rest encryption. TLS still
hides headers and routing keys from the network, and at-rest still hides them
from a stolen disk.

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
public key. The manifest key signs it. The control plane stores it with the
stream's metadata and serves it to whoever may publish, but only to
distribute it. A publisher checks the signature against the manifest key it
was configured with and refuses a manifest that fails, has expired, or has a
lower version than one it has already seen. The expiry is there because a
publisher that has just started cannot tell an old manifest from the current
one by version alone, and a hostile control plane could otherwise serve it a
manifest that still names a removed recipient.

### The data key and the batch key

Each publisher makes a data key when it starts, and makes a new one every
15 minutes or every 2^20 batches, whichever comes first, and at once when the
manifest changes. Both limits are settings. The data key is never written to
disk. A publisher that restarts makes a new one, because its sequences may
start again and a reused key with a reused sequence would reuse a nonce.

The data key is wrapped to each recipient with suite 1, exactly as the
at-rest design wraps a shard's data key. Only the `context` differs:

```text
"felix-e2e-v1" ‖ tenant ‖ namespace ‖ stream ‖ publisher key id ‖ data key id
```

each string length-prefixed. The cluster id is not in the context, unlike at
rest, because a reader does not know which cluster served it and a mirrored
copy of the stream must still open.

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

Each record is sealed separately because the broker keeps working in
records. A subscriber can start at any offset, a
trim can cut through a batch, a consumer group claims single records and a
`stream_read` page ends wherever its count does. Each of those would break if
a reader needed the whole batch to open any of it.

The associated data binds the record to where it was published:

```text
"felix-e2e-v1"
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

A re-send of a batch whose answer never came sends the same sealed bytes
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
check the signature against a list of publisher keys they trust. The signed
statement is the one from the producer signatures design, extended:

```text
"felix-e2e-batch-sig-v1"
tenant, namespace, stream              length-prefixed UTF-8
shard                                  u32
producer_id, sequence                  u64, u64
count                                  u32
publisher key id                       16 bytes
data key id, data key commitment       16 + 32 bytes
h_1 .. h_count                         SHA-384 of each sealed record
```

Signing the sealed records lets anything that has the ciphertext check the
signature, including a broker later if brokers ever
verify (see Questions). The commitment ties the signature to one data key.

The signature is hybrid, in the same spirit as the wrap: ML-DSA-87 (FIPS 204)
and ECDSA on P-384 with SHA-384, each over the statement with a prefix naming
the signature suite, both required to verify. A signature is 4,627 bytes of
ML-DSA plus 96 of ECDSA. A publisher's public key is 2,592 plus 97. This is a
new signature suite id; the producer signatures design's Ed25519 is the other
one, so a reader can tell them apart.

The trusted-publisher list comes from the reader's own configuration, through
the same key resolver the producer signatures design gives the Rust client: a
publisher key id goes in, a public key and a name come out, or nothing. A
reader never learns the list or the policy from the broker. On an encrypted
stream the reader refuses unsigned batches and batches from keys it does not
know; there is no setting that accepts them, because an unsigned record on an
encrypted stream is exactly what a forgery looks like.

The signature rides on the batch's last record, as in the producer signatures
design. A reader holds a batch's records until it has all of them and the
signature verifies, then releases them in order. A reader that starts in the
middle of a batch reads back to its first record.

## Gaps and replays

The sequence numbers are the idempotent producer's: per producer id, per
shard, from zero, and covered by the AEAD and the signature. A reader keeps,
per publisher key, producer id and shard, the highest sequence it has
released.

What a reader can detect:

- a replayed batch: its sequence is at or below the highest released, so the
  reader drops it;
- a missing batch inside a run it reads without skipping: the sequence jumps;
- a missing record inside a batch: a position is absent when the signature
  arrives, or the hashes do not match;
- a record moved to another stream, shard or tenant, or with altered key or
  headers: it fails to open.

What it cannot detect:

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

A reader that restarts has to keep its high-water marks with its committed
offset, or a replay from before the restart looks new. The Rust client stores
them where it stores the consumer group offset when it can, and documents the
rest.

## Rotation and removal

Rotating a reader group's recipient key: add the new public key to the
manifest beside the old one, so publishers wrap to both. Once every publisher
has moved to the new manifest, drop the old key from it. The old private key
must be kept while any record in the stream has a data key wrapped only to
it. The broker knows which recipient ids each stored data key was wrapped to
(below), so it can answer which recipient keys live records still need, and
`felixctl` shows when an old key is no longer needed. Retention then ages the
old records out.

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
- records written by a publisher that has not yet seen the new manifest. This
  is bounded by how often publishers refresh it and by `valid_until`.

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
is harmless.

### The batch header

A publish to an encrypted stream is a binary idempotent batch (`0x0100`) with
`EXTENDED` set and `EXT_SEALED_BATCH` in the extension word. The sealed block
follows the other prefixes, before the count:

```text
u8      version                 1
u8      envelope_count          0 when this shard already holds this data key
u8[16]  data key id
u8[16]  publisher key id        present only when envelope_count > 0
u8[32]  data key commitment     present only when envelope_count > 0
repeat envelope_count times:
  u8[1737] wrapped key          the at-rest FLWK encoding, suite 1
```

A publisher sends the envelopes on its first batch to each shard under a new
data key, and only the key id after that.

Each record's payload is a sealed record:

```text
u8      version                 1
u8      flags                   bit 0: the signature follows the ciphertext
u8[16]  data key id
u64     producer_id
u64     sequence
u32     position
u32     count
u8[n]   ciphertext and 16-byte tag
if bit 0:
  u16   signature suite
  u32   signature length
  u8[]  signature
```

That is 58 bytes per record over the plaintext, plus the signature once per
batch. The producer id, sequence, position and count repeat in every record
because the broker stores and serves records, not batches, and a reader that
gets one record alone must still be able to place and open it.

### The key table

Every shard of an encrypted stream keeps a table: data key id to publisher
key id, commitment, and the envelopes it was sent. The leader adds an entry
when a batch brings envelopes, in the same log entry as the batch on Raft, so
every member holds it and a new leader serves the same table. It lives in a
`sealed-keys` state file beside `producers`, and in the shard's Raft snapshot.
An entry is dropped once no record in the shard names its data key, the same
rule the at-rest keyring follows.

The table cannot just be read back from the records that carried the
envelopes. Retention deletes whole segments, so the batch that brought a key
can be gone while later batches under the same key are still there.

A reader asks for keys it has not seen with `sealed_keys`: the stream, the
shard, the data key ids and its own recipient key id. The answer has, per
data key, the publisher key id, the commitment and the one envelope wrapped
to that recipient, about 1.8 KiB. A broker that leaves an envelope out only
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
- every record names the block's data key id, and the batch's producer id
  and sequence;
- positions run from 0 to count minus 1, count matches the batch, and only
  the last record carries a signature;
- the data key is in the shard's table or the batch brings its envelopes,
  and the envelopes name every recipient of the current manifest, so a
  publisher with a stale manifest is told (`detail.reason` =
  `stale_recipients`) rather than leaving a group unable to read;
- the token's permission, quotas and sizes, as for any publish.

It cannot check the AEAD tags or the signatures in the first cut. An honest
broker could verify signatures the way the producer signatures design's
Design B does, if the trusted-publisher list were registered with it; that
is a question below, not part of this design.

```mermaid
sequenceDiagram
    participant P as Publisher
    participant B as Broker
    participant R as Reader
    P->>B: first batch under a data key: envelopes + sealed, signed records
    B->>B: check layout, recipients, producer sequence
    B->>B: store records; add data key to the shard's key table
    B-->>P: publish_ok
    B->>R: event batch: sealed records
    R->>B: sealed_keys(data key id, own recipient id)
    B-->>R: one envelope, publisher key id, commitment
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
| Consumer groups | Work. Claims, acks, dead letters and redrive move records without reading payloads. Group consumers need `sealed_keys` and the client's verify path. |
| Producer signatures in headers | Not used. The signature lives in the sealed record instead of a `felix.sig` header. |

## SDK conformance

Every client must write and read exactly the same bytes, so the format is
defined once, here and in `docs/protocol.md` when it is built, and checked
with shared vectors.

The Python, Node.js and C clients wrap the Rust client and the C# client
binds the C library, so the sealing and verifying code is written once, in
Rust, and each binding exposes it: a way to give the publisher its key and
the manifest key, and the reader its recipient private key and its publisher
key resolver. Third-party clients, and a browser client later, implement the
format from the vectors.

Two kinds of test follow the layout that exists:

- Byte vectors in `crates/protocol/felix-wire/tests/vectors/`, beside the
  record headers ones: `sealed_publish_first` (a batch bringing two
  envelopes), `sealed_publish` (a batch naming a known key), and the sealed
  records inside them, with every key, nonce, random value and the expected
  plaintext in the JSON so any language can rebuild and open them. The wrap
  itself is already pinned by `felix-keys`' suite 1 vector, which a client
  checks too. Negative vectors cover a flipped tag, a moved record (other
  shard, other sequence), an altered header, a wrong commitment and a
  signature by an unknown key; each must be refused.
- Scenarios in `crates/testing/felix-conformance/scenarios.toml`, under a new
  "End-to-end encryption" section and run by `felix-conformance verify`:
  round trip, reader refuses an unsigned batch, reader refuses an unknown
  publisher, broker refuses a plaintext publish, replay dropped, gap
  reported, recipient removal (a removed group cannot open what is written
  after), and a reader opening records under a rotated data key. The client
  fixture gains an encrypted stream with two recipient groups.

## What the at-rest work must not close off

The at-rest work is being built now. These are what this design depends on:

- The suite code must be usable by clients. `felix-keys` is AGPL-3.0, as
  a server crate, and `felix-client` is Apache-2.0. The wrap, the key id, the
  wrapped-key encoding and their vectors need to sit in an Apache-2.0 crate
  that both depend on, with custody staying in `felix-keys`. Nothing in that
  part should assume a cluster or a keyring.
- `context` stays a byte string the caller chooses. The suite must not add the
  cluster id or keyring fields itself; this design binds different fields.
- Suite ids are one registry. A suite number means the same thing in both
  designs, so suite 2 (the HPKE RFC) is available to both, and signature
  suites get their own numbers in the same place.
- The wrapped-key encoding stays a fixed length per suite, so the sealed
  block can carry it without its own length.
- Whole-file sealing has to take new state files. The per-shard `sealed-keys`
  table is another file replaced whole, like `producers`.
- Nothing may assume payloads compress. At rest seals sealed payloads again;
  that costs a tag and is fine, but a later compression step would gain
  nothing on encrypted streams and should not be on by default for them.

## Questions

Each needs a decision before the build starts. The recommendation is first.

1. **Where wrapped keys live.** Recommended: in the batch header on first use
   per shard, kept by the broker in the shard's key table. Sending every
   envelope in every batch is simpler and needs no broker state, but costs
   about 1.7 KiB per recipient per batch, which at batch size 1 is many times
   the payload. A table in the control plane would grow with every rotation
   of every publisher, in a store that is not meant for data.
2. **Signature suite.** Recommended: ML-DSA-87 with ECDSA P-384, the CNSA 2.0
   choice that pairs with the wrap's ML-KEM-1024 and P-384. The alternative,
   ML-DSA-65 with Ed25519, saves about 1.3 KiB per batch and matches the
   producer signatures design and tokens. The cost of both is to be measured
   before deciding, as the at-rest design did for AES and ML-KEM.
3. **Signing every batch.** Recommended: yes, at first. Small batches pay
   about 4.7 KiB and one hybrid signature each. Signing a hash chain every k
   batches is cheaper but makes a reader wait for the next signature before
   releasing anything, and can follow as an option.
4. **Who vouches for the recipient list.** Recommended: an application-held
   manifest key pinned in publishers, with the control plane only storing and
   serving the signed manifest. Letting the control plane vouch is simpler to
   run, but then a compromised control plane can add itself as a recipient,
   which is the attack this feature exists to stop.
5. **Routing keys and headers.** Recommended: plaintext by default, with a
   client helper that replaces the routing key with HMAC-SHA-384 under an
   application-supplied secret for applications that want keys hidden. Felix
   routes on whatever bytes it gets, so the broker needs no change. Headers
   stay plaintext; anything secret belongs in the payload.
6. **Broker-side signature checks.** Recommended: not in the first cut.
   Readers that verify are what protect against a hostile broker. Having
   honest brokers also refuse forged writes needs the trusted-publisher list
   registered with the cluster, which the producer key registry from the
   producer signatures design would provide later.
7. **Browsers.** Recommended: not in the first cut, and refused through
   felix-gateway as above. Browsers do not offer ML-KEM or ML-DSA through
   WebCrypto yet, so a browser client would ship them as WebAssembly, which is its own piece of
   work.

## Plan

Each step is a branch with its own tests.

1. This design, and the decisions on the questions above.
2. The Rust client and the broker: move the suite code into an Apache-2.0
   crate; add the signature suite; the sealed block and sealed record codecs
   in `felix-wire` with the byte vectors; the `end_to_end` stream setting, the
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
