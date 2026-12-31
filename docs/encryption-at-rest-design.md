# Encryption at rest: design

Status: decided, being built for 0.9.0. The decisions are collected at the
end. This replaces the "Envelope encryption per region and tenant" line in
[`design.md`](design.md) with a concrete design, and closes the "No
encryption at rest" gap on the
[threat model page](../docs-site/src/content/docs/security/threat-model.md).
It complements [`tenant-key-custody-design.md`](tenant-key-custody-design.md),
which keeps signing seeds away from members that do not need them. This
design keeps every byte Felix stores unreadable to someone who reads the disk,
a backup or an offloaded object without the keys.

## Why post-quantum now

In late November and early December 2026 three things landed together.
Anthropic published lattice cryptanalysis describing a theoretical quantum
attack on the problem under ML-KEM and ML-DSA. The UK NCSC said on 1
December that it is no threat to the standardised algorithms and that
migration should continue on schedule with cryptographic agility built in.
On 2 December the NSA, CISA and ONCD said that weaknesses AI labs had found
affect "some cryptography currently in use" without an immediate,
widespread threat, and pushed for faster migration to post-quantum
algorithms. The NSA advisory lists CNSA 2.0 parameters: ML-KEM-1024,
AES-256 and SHA-384. Symmetric ciphers and hashes are not affected.

Three consequences for Felix:

- The bulk cipher is not the problem. AES-256-GCM over stored data keeps
  about 128 bits of security against a quantum attacker.
- The exposure is every place a key crosses a public-key boundary: a data
  key wrapped to a public key, and any channel that carries key material or
  decrypted data, protected by a key exchange. Data written to disk today
  and copied by an attacker can be opened years later if that wrap or that
  key exchange breaks. This is the "harvest now, decrypt later" case, and it
  is the reason to use post-quantum wrapping from the first release that
  encrypts anything.
- Neither family of public-key math is beyond doubt right now: lattices got
  new theoretical analysis, and the agencies say some classical
  cryptography is weakened. So every public-key step is hybrid, ML-KEM and
  an elliptic curve together, and opening a key needs both to be broken.
  Every wrapped key also names its suite, so a suite can be retired without
  a new format.

## What is stored today

Everything goes through `crates/server/felix-storage/src/io.rs` and
`fs.rs`. There is no mmap and no zero-copy path from disk to the network:
every read decodes and checks a record before it is copied into a
`LogRecord`. That is what makes an encryption layer inside the record and
frame codecs practical.

| File | Holds | Written |
| --- | --- | --- |
| `<id>.frames` | Every Raft stream and cache shard's log, which is also its data: payloads, keys, headers, publishers, cache values | Appended; a Raft conflict cuts the tail |
| `<id>.log` | Record segments: non-Raft streams, caches and counters, and the control plane's metadata log, which carries signing seeds | Appended; recovery may cut a torn tail |
| `raft-snapshot` | A stream shard's consumer groups and producers, or a cache shard's whole state | Replaced whole |
| `keys.idx` | Every live cache key | Replaced whole after each compaction pass |
| `head` | Trim records, with their headers | Replaced whole |
| `producers`, `producers.forgotten` | Producer ids, sequences, digests | Replaced whole |
| `raft-floor` | A carried head floor, with the trim record's headers, kept after a snapshot install skips the trim | Replaced whole |
| `store/raft-snapshot` (control plane) | The whole metadata store as JSON, with signing seeds and refresh-token hashes | Replaced whole |
| Offloaded `.segment` objects | Sealed `.log` segments, byte for byte | Uploaded once |
| Indexes, marks, epochs, ballots, identity and marker files | Offsets, indexes, terms, ids | Replaced or rewritten |

The indexes are derived and never trusted, and the marks and markers hold
numbers. They stay plaintext.

## Key hierarchy

Four levels. Each wraps the one below it, so rotating a level rewrites only
the small things that level wraps.

| Key | What it is | Where it lives | Wraps |
| --- | --- | --- | --- |
| Root key | A KMS key, or a hybrid key pair in a local file | The custody backend (see "The custody seam") | Tenant key private halves |
| Tenant key | A hybrid key pair per tenant per cluster | Public half in the metadata store; private half in the metadata store, sealed under the root key (see "Sealing a tenant key") | Shard data keys |
| Data key (DEK) | 32 random bytes | The shard's `keyring` file, wrapped to the tenant key | Nothing; segment keys derive from it |
| Segment key | HKDF-SHA-384 of the DEK, the keyring's id, the segment's first index or offset and a random salt in the segment header | Never stored | The segment's frames or records |

A cluster is one region in 0.9, so "per region and tenant" from
`design.md` is "per cluster and tenant" here. Cluster-scoped data (the
control plane's store, internal streams) uses a cluster tenant key, held the
same way.

Data keys never leave the node that made them. Each replica of a Raft group
has its own keyring and its own data keys, and entries cross between
replicas decoded, inside the peer QUIC connection. Losing one replica's
keyring therefore loses that replica's copy only, and the group repairs it
the way it repairs a lost disk: the member is replaced and copied from a
peer.

A segment key derives from the keyring's own random id, not from the shard
directory's name. Same-node copies (`raft_log/frame_copy.rs`, the staging
in `raft_copy/`, a re-form's base pull) move segment files to another
directory; they carry the keyring with them, and the segments still open.

## The hybrid wrap

A key is wrapped to a public key with one suite in 0.9:

| | |
| --- | --- |
| Suite id | 1 |
| KEM | ML-KEM-1024 (FIPS 203) and ECDH on P-384 |
| KDF | HKDF-SHA-384 |
| AEAD | AES-256-GCM |

The parameters are the `MLKEM1024-P384` KEM of the IETF draft
`draft-ietf-hpke-pq-05`, with the KDF and AEAD that draft's test vectors use
for it. ML-KEM-1024 and AES-256 are the CNSA 2.0 choices, and P-384 the
CNSA 1.0 curve, so the pair satisfies both while the agencies allow hybrids.

Wrapping a 32-byte key `k` to a recipient with ML-KEM encapsulation key
`pk_m` and P-384 public key `pk_e`:

1. Encapsulate to `pk_m`, giving ciphertext `ct_m` and secret `ss_m`.
2. Make an ephemeral P-384 key pair `(e, E)` and compute `ss_e = ECDH(e, pk_e)`.
3. `wrap_key = HKDF-SHA-384(salt = "felix-wrap suite 1", ikm = ss_m ‖ ss_e,
   info = SHA-384(pk_m ‖ pk_e) ‖ ct_m ‖ E ‖ context)`, 32 bytes.
4. `sealed = AES-256-GCM(wrap_key, nonce = 0, aad = context, k)`.

The wrapped key on disk is the suite id, the recipient key's 16-byte id,
`ct_m` (1568 bytes), `E` (97 bytes) and `sealed` (48 bytes). Each wrap uses
a fresh encapsulation and a fresh ephemeral key, so `wrap_key` is used once
and a zero nonce is safe.

Both shared secrets go into the KDF, so recovering `k` needs both ML-KEM
and P-384 broken. Hashing the recipient's public keys and including both
ciphertexts binds the result to this recipient and this encapsulation,
which is the same reason X-Wing and the hybrid KEM drafts include them.
`context` names what the key is for: the cluster id, the tenant id, the
keyring id and the key's id inside the keyring. A wrapped key copied into
another shard's keyring, another tenant or another cluster does not open.

This is Felix's own combiner, not HPKE. The hybrid KEM drafts are still
moving (the generic combiner draft is at revision 12) and Felix only ever
opens what Felix wrapped, so nothing needs to interoperate yet. When the
HPKE post-quantum RFC is final, suite 2 is that RFC exactly, checked
against its test vectors, and suite 1 stays readable.

Every primitive comes from `aws-lc-rs`, which is already in the tree under
rustls. Felix adds no new cryptography crate, and a FIPS build swaps in
`aws-lc-fips-sys` without code changes.

## Encrypting frames and records

A frame keeps its header in the clear and encrypts its body:

- The segment header becomes a version 10 header with `ENCRYPTED_FLAG`.
  It adds the data key's id in the keyring, the suite and a 16-byte random
  salt. A plaintext segment stays version 9, so a log can hold both, oldest
  first.
- The frame body (its records, or the opaque body of a membership or offset
  rule frame) is replaced by its AES-256-GCM ciphertext and 16-byte tag. The
  length bits count the tag.
- The AEAD's associated data is the frame header, bytes `0..36+t`, so the
  index, generation, base offset, count and kind are authenticated with the
  body they describe.
- The nonce is the frame's byte position in the file, 8 bytes big-endian,
  then 4 zero bytes.
- `header_crc` and `checksum` are computed as now, over the ciphertext.

Records in a record segment work the same way: the 36-byte header and the
producer or trim tag stay in the clear, the body (key and headers, payload,
publisher) is encrypted, and the record header is the associated data.

What stays readable on disk: offsets, Raft indexes, generations, record
counts, kinds, lengths, timestamps, producer ids and sequences, and the
directory names, which carry stream and cache names. Those are what recovery
needs, and hiding the names is a later change (see Questions).

### Why the position is a safe nonce

AES-GCM fails badly if a key ever seals two different plaintexts under one
nonce. A segment key is used for one file, and the position is unique in
that file only if no position is written twice. Records are never rewritten,
but a log can cut its tail and append again over the cut: recovery cuts a
torn tail, and a Raft conflict cuts the entries a new leader replaces. The
cut bytes may have reached the disk, and the new bytes differ.

So an encrypted log never appends after a cut in the same file. After any
cut, the segment is sealed at the cut and the next append opens a new
segment, with a new salt and so a new key. The rule costs a short segment
after a crash or a conflict, both rare. With it every byte position under a
segment key is written at most once, and the nonce needs no state and no
space.

### What recovery needs

Recovery reads headers only: lengths, CRCs, indexes and offsets are all in
the clear, and the CRC covers the ciphertext. The torn tail rules in
[`storage-format.md`](storage-format.md) apply unchanged, and a scan never
needs a key. Opening a shard for reads needs its keyring unwrapped, and so
does any open that reads bodies, such as a cache shard rebuilding its
state.

## Encrypting whole files

Files replaced whole (`keys.idx`, `head`, `producers`,
`producers.forgotten`, `raft-floor`) are sealed as one AEAD message under a key derived
from the shard's newest data key, with a random 96-bit nonce stored in front
and the file's name and the keyring id as associated data. They are written
through `state_file::store` as today.

Snapshots can be large and are streamed to peers, so `raft-snapshot` and the
control plane's snapshot are sealed in 64 KiB chunks. Each file has a random
salt and so its own key, chunk *i* uses nonce *i*, and the associated data names the snapshot's index and generation and
whether the chunk is the last. A cut or reordered snapshot fails to open,
and a reader can stream it chunk by chunk. A snapshot sent to a peer is
opened by the sender and sealed again by the receiver as it writes `.recv`,
because the receiver has its own keys.

### Threat model for plaintext migration files

When a shard already has a keyring, `open_whole_file` and `SnapshotStore::open_with`
still accept a file without the `FXSF` or `FXSN` magic as plaintext. That is
the live migration path from an unencrypted shard to an encrypted one, and the
next rewrite seals the file. Because plaintext files are accepted, encryption
at rest protects against unauthorized read access to disks, volume snapshots,
and backups, not against an attacker with write access to the shard directory
(who could replace a sealed state file with a plaintext one). Key pruning scans
every sealed segment, whole-file state file (`head`, `producers`,
`producers.forgotten`, `keys.idx`, `raft-floor`), and `raft-snapshot` before
dropping any data key, so a key stays in the keyring until no file names it.

## The custody seam

The root key is behind one trait in `felix-keys`:

```rust
pub trait KeyCustody: Send + Sync {
    fn root_id(&self) -> KeyId;
    fn wrap(&self, key: &SecretKey, context: &[u8]) -> Result<Vec<u8>, KeyError>;
    fn unwrap(&self, wrapped: &[u8], context: &[u8]) -> Result<SecretKey, KeyError>;
}
```

The wrapped form is opaque bytes, because a KMS returns its own format and
Felix only stores it. The calls are synchronous: they happen when a tenant
or shard opens, never on the read or write path, and a backend that talks to
a network service blocks on its own client.

The backends, in the order they ship:

- **Local file.** A hybrid key pair (ML-KEM-1024 and P-384) in a file
  readable by the broker's user only; Felix refuses to load it if group
  or other users can read it. `wrap`
  needs only the public half, so a member that never opens anything can be
  given only that, as a public key file of its own. The control plane is
  such a member: it seals tenant keys and never opens one.
- **OpenBao or Vault transit.** An `aes256-gcm96` key, called with the
  context as the transit context. The wrap inside the KMS is symmetric, so
  it is already quantum-safe. The data key crosses the network on the way in
  and out, so the TLS connection to the KMS must negotiate a hybrid
  post-quantum group; Felix refuses a classical one unless the operator
  says otherwise (see "Channels that carry keys"). `TransitCustody` in
  `felix-keys` (feature `transit`) wraps to `FLTW`, version 1, then the
  transit ciphertext, so a file wrap and a transit wrap are never confused.
  Its blocking HTTP client lives on a thread of its own, because that
  client runs a runtime that may not be made or dropped on an async thread;
  callers on a runtime make the calls on a blocking thread. The token is
  read from a file on every call so an agent can renew it. Configured with
  the `FELIX_ENCRYPTION_TRANSIT_ADDR` family of settings on brokers and the
  control plane alike.
- **AWS KMS**, with the context as the encryption context, under the same
  TLS rule.
- **PKCS#11**, later, for HSMs.

An unwrapped tenant key is held in memory for as long as the node serves
the tenant, and data keys for as long as the shard is open. Unwrapping
happens at open, not per read.

### Sealing a tenant key

A custody backend wraps 32-byte keys, and a tenant key's private half is
3216 bytes (the ML-KEM-1024 decapsulation key and the P-384 scalar). So
`SealedTenantKey` in `felix-keys` seals the private half with AES-256-GCM
under a fresh 32-byte key-encryption key, and the custody wraps that key.
The public half is stored beside it in the clear. Both the custody wrap and
the seal bind the public key's id and the cluster and tenant, so a sealed
key moved to another tenant, or paired with another public half, does not
open. A root rotation rewraps only the key-encryption key. The encoding is
in `crates/server/felix-keys/src/tenant.rs`.

A tenant has no key until `POST /v1/tenants/{t}/encryption-keys` makes one
(metadata level 65), and a tenant with none is stored in the clear, so that
call is what turns encryption on. The control plane generates the pair,
seals it under the root's public half (`FELIX_ENCRYPTION_ROOT_PUBLIC_KEY_FILE`)
and stores the sealed form; each later call adds a version and makes it
current, up to 16 versions per tenant (a 17th answers `409`; the check is in
apply, so every replica refuses together). A retired version
(`DELETE /v1/tenants/{t}/encryption-keys/{kid}`, metadata level 68) no longer
counts, so a retire frees a slot. The cluster in the context is the
metadata group's id, empty for the in-memory store: the id brokers already check at start
(`controlplane_group`). Brokers read every tenant's sealed keys at once
with `GET /v1/encryption-keys` (one tenant's with
`GET /v1/tenants/{t}/encryption-keys`); both need `node.view`.

A broker with `FELIX_ENCRYPTION_ROOT_KEY_FILE` loads the root key, reads
every tenant's keys before any shard opens, and opens each with the root.
It keeps the sealed keys it read in `tenant_keys` under the durable root
and starts from that copy when the control plane does not answer; with
neither it stops after 30 seconds, and keys that do not open stop it at
once. It reads them again at the control-plane sync interval: a new
version becomes current for new keyrings, a tenant no longer listed keeps
its keys and keeps encrypting (the copy keeps it too, and the broker warns).
A key version the copy holds but the answer lacks stays in the copy, sealed as
stored: a control plane restored from an older export lists fewer versions,
and shards may still be wrapped to the missing one. The answer wins for
versions both have and for which is current. A version leaves memory and the
copy only once an answer names it retired and a census of this process,
started after that, finds nothing under it (the salvage rule in
[`tenant-key-retirement-design.md`](tenant-key-retirement-design.md)). If the
copy cannot be written, the broker writes it again with the next answer, and
includes every version the failed write would have added, even one that answer
no longer lists. Until it is written, no new key is used for a keyring, so a
restart from the copy opens every shard. A tenant whose first key is waiting
has its new shards refused, never opened in the clear, and so are its existing
plaintext shards if they open again meanwhile. A tenant whose keys do not open
keeps what it had and is logged. The broker tries those keys again with the
control plane's next answer after 30 seconds, then after twice as long each
time up to 5 minutes, so a KMS that was away for a moment heals by itself. Until
they open, every refresh is reported as failed, and the tenant stays `behind`
in the census, so none of its versions can be retired. A key the control plane
no longer lists that was left out at a start is tried the same way. A shard
opens only when its tenant's status is known: a tenant with a held key is
sealed, one the control plane says has no key is plaintext, and one the broker has not heard of is refused as unavailable
until the control plane answers for it. A shard is sealed from the first segment it creates after its tenant has a
key; one opened before that installs a keyring live once the key applies here
and seals segments and snapshots written from then on, rolling the active
plaintext segment on the next append.
A cluster member makes no new keyring before its fleet has finalized
`encrypted_storage` (`TenantKeyStore::seal_when`).

After a restart with the control plane unreachable, the copy lists only
tenants that have keys, so a tenant not known to encrypt reads as unknown and
its shards are refused until the control plane has answered once: the broker
fails closed and never opens one in the clear. No new keyring is made either,
and none is rewrapped, for any tenant until an answer from the control plane
has applied for it in this process (`Wait::Answer`): the copy may come
from a restored backup and name as current a version retired since. So with the
control plane unreachable at start, shards that already have a keyring open
and serve, but no new encrypted shard can be made; such an open is refused as
unavailable (`KeyringError::Unanswered`) and retried once an answer applies.
The same holds for a tenant the broker has keys for that the control plane no
longer lists: it keeps its keys and its existing shards, but gets no new
encrypted shard until it is listed again. The broker asks about such a tenant
at most every 30 seconds while its opens are refused. The offline
`felix-broker reencrypt` takes the copy the same way, so it rotates data keys
but never moves a keyring to another tenant key version. The broker warns once per tenant
per outage (reason `control plane unreachable`, `the copy of the tenant keys
cannot be written` or `tenant not yet resolved`),
and the metrics listener's `GET /encryption/tenant-keys` reports
`unresolved_tenants`, `control_plane_reachable`, `keyrings_on_older_keys`
and, once one has been taken, the last keyring `census`,
with the gauges `felix_tenant_keys_unresolved_tenants` and
`felix_tenant_keys_keyrings_on_older_keys`. A stream whose tenant is unresolved is
parked by the catalog sync, or at a start from the broker's saved view, and
registered once the tenant resolves, so it does not hold up other tenants'
streams or readiness. While it is parked, every lookup of it answers as for a
Raft shard that is not open yet: `shard_unavailable` with reason `not_ready`
to a Felix client, which retries, and `NOT_LEADER_OR_FOLLOWER` to a Kafka
client, which refreshes its metadata and asks again. Shard discovery, Kafka
metadata and the MQTT mount table list it like any other stream. A stream the
control plane does not list is still not found. The parked set is in
`crates/server/felix-broker/src/broker/parked.rs`. A tenant the control plane
deletes is forgotten as unknown or listed, so one made again under the same id
is asked about anew.

A tenant's first key can arrive after the broker was told the tenant has
none, and that answer stands until the next refresh. So the control plane
also names encrypting tenants where a broker learns what to open: each
snapshot and change page of streams, caches and shard assignments lists, in
`encrypting_tenants`, the tenants of its items that have a key. The broker
takes the names before the items: the "no key" answer is dropped, a later one
from a lagging control-plane member is not taken, and the tenant is unknown,
so its shards are refused until the key has arrived and been written to the
broker's copy. The control plane reads the keys after the items, and both come
from one log, so an item made after a key is never listed without the name.

A member that lags can still name a tenant that has been deleted and made
again without a key. So each page also dates its names with the key counter
(`encrypting_tenants_seq`). A tenant that had a key at that count is in every
answer read at the same count or later, until it is deleted. An answer that has
reached the count and does not list the tenant therefore takes the name back,
and the tenant is asked about again (`drop_stale_names`). A name without a date,
from an older control plane, stays until the tenant is deleted or the broker
restarts.

On a broker that seals, this means that once
`POST /v1/tenants/{t}/encryption-keys` has answered, any stream or cache
created afterwards, and any shard placed on it afterwards, is sealed from its
first segment. It holds for a new tenant and for one that was plaintext until
then. A cluster member that has not yet heard from a heartbeat that
`encrypted_storage` is finalized does not seal, whatever the feeds say. It opens
a shard without a keyring in the clear, even when the rest of the fleet has
heard (`TenantKeyStore::seal_when`).

A shard assigned before the key was added is a second case. If no page has
named its tenant since, it can still open in the clear until the broker's next
successful refresh. That is one sync interval while refreshes succeed, and as
long as the outage lasts on a broker cut off from the control plane.

In both cases, once the broker's refresh applies the tenant's first key and
`encrypted_storage` is finalized, any shard that opened in the clear installs a
keyring live without closing or interrupting writes, rolls its active plaintext
segment on the next append, and seals every segment and snapshot written from
then on. Segments written earlier remain readable in the clear until retention
or offline `felix-broker reencrypt` removes them.

The names are worked out as the page is answered. Nothing new is replicated,
so this needs no metadata level. An older broker ignores the field and an
older control plane leaves it out; in both cases the gap lasts until the
refresh, as before. Creating a tenant together with its first key was
considered and left out. It would not help a tenant that exists already, and
a stream created after the key is covered without it.

### A broker without a root key

A durable broker without a root key cannot hold a tenant's key, so it opens no
shard of a tenant that has one. It never writes such a tenant in the clear
because of its own configuration, and it serves every other tenant as before.
The code is in `cluster/tenant_keys/rootless.rs`.

- **What it knows.** It takes the names in the feeds, and asks
  `GET /v1/encryption-keys` at the sync interval, since a tenant can get its
  first key with nothing new to list. It keeps the names in
  `encrypting_tenants` under the durable root, and also reads the `tenant_keys`
  copy an earlier start with a root key left. So a restart with the control
  plane down refuses the same tenants.
- **Plaintext clusters vs. encrypting clusters at start.** A cluster that has
  never encrypted anything starts and serves without an answer about keys, also
  with a control plane that has no such route. Once a broker without a root key
  has observed any encrypting tenant (in `encrypting_tenants` or an earlier
  `tenant_keys` copy), that fact is kept in `encrypting_tenants` even if those
  tenants are later deleted; on any later start from the saved view, tenants
  not yet confirmed by `GET /v1/encryption-keys` answer `Unknown` and wait
  until the control plane answers, rather than opening in the clear. Only the
  very first encrypting tenant on a previously plaintext cluster, added while
  the broker was down before it ever saw encryption, cannot be told apart from
  a cluster that encrypts nothing.
- **Shards it already has.** A plaintext shard that is open when its tenant
  gets a key is closed once the broker hears of the encrypting tenant, and
  refused from then on until a restart with the root key. A sealed shard is
  refused, since its key is not held. Nothing on disk is changed, dropped or
  moved, and a restart with the root key opens both.
- **New shards go elsewhere.** A broker with a root key reports
  `encryption_root_key` in the features it registers, and placement gives a
  durable shard of a tenant that has a key only to brokers that report it. It
  has to: a Raft group forms only once every member has opened its copy, so one
  broker that refuses keeps the whole group from starting. With no such broker
  the shard is not placed. With fewer than the replication factor it waits
  unformed until one more reports the key. Both give the reason. An operator's
  move onto a broker without the key is refused with
  `no_encryption_root_key`. A shard placed before its tenant's first key, whose
  group has no stored target yet, is placed again without such a broker.
- **Groups that already have one.** A group formed before its tenant's first
  key can have such a broker as a member, and keeps it. After the broker's next
  restart its copy does not open and the group runs without it: a group of three
  with one such broker keeps its quorum and has no copy to spare, and with two
  it stops. The other copies are not affected.
- **During an upgrade.** The report needs no metadata level. A control plane
  before this ignores it and places as it did, and the broker still refuses.
  A broker that predates the report counts as one without a root key, so new
  shards of a tenant with a key wait until enough brokers are upgraded. The
  report cannot be finalized, because that would lock out every broker without
  a root key.
- **How it shows.** One error in the log for each tenant, naming the setting
  that is missing, the gauge `felix_tenant_keys_tenants_without_root_key`, and
  `tenants_without_root_key` in `GET /encryption/tenant-keys`. Clients get
  `shard_unavailable` and retry. The broker stays ready, because its other
  tenants are served.
- **Taking a name back.** Only a deletion of the tenant does. An answer that
  leaves the tenant out does not, as for a held key: the control plane may have
  been restored from an older export. A name that arrived after a deletion this
  broker saw may come from a member that lags, so a later answer without it
  takes that one back. So a tenant that was deleted while this broker was down,
  and made again without a key, stays refused here, also after a restart: to
  the broker that looks the same as a control plane that lost the key. The
  tenant's new groups with this broker in them do not form. Give the broker the
  root key, or delete the tenant and make it again while the broker runs.

It sends no census, so the control plane counts it as `never_reported` and
refuses every tenant key retire while it is registered.

Each Raft copy names its tenant, and each open of its log takes the
keyring in the directory it settles on (`docs/storage-format.md`,
"`keyring`: a shard's wrapped data keys"). The code is in
`services/felix-broker-service/src/node/encryption.rs` and
`services/felix-broker-service/src/cluster/tenant_keys.rs`. Its module
`tenant_keys/answers.rs` takes each answer and lists the steps in order, with
the reason for each.

## Rotation and re-encryption

- **Data keys** rotate per shard after 7 days or 256 GiB written, whichever
  is first, and on request. The new key is added to the keyring in the
  background, off the append path, and the segments made after it use it
  (see `docs/storage-format.md`, "`keyring`: a shard's wrapped data
  keys"). Only a new segment asks for a rotation, so the limits bound the
  segments one key is given to: an idle shard that starts no segment keeps
  its key however old it gets, and the data under it is no more than it
  was. An old key is removed from the keyring once the last
  segment that names it is deleted by retention or a Raft purge. Deleting
  data therefore destroys its key soon after. Compaction of a cache or
  counter log deletes segments without that step, so a key whose last
  segment compaction removed stays until the shard's next rotation or a
  retention pass that deletes a segment.
- **Tenant keys** rotate on request. The control plane adds a new version
  and every node rewraps its keyrings for that tenant (a small file each).
  No data is rewritten. On a broker, each refresh pass rewraps every open
  shard's keyring still on an older key
  (`KeyringSource::rewrap_open_shards`), so a rewrap that failed is tried
  again at the next pass, and a shard opened later is rewrapped as it opens;
  the data keys inside are unchanged. A pass after a tenant's current key
  changes, or after a census counted keyrings on an older key, also walks
  the data directory and rewraps the keyrings of closed shards and `.kept/`
  copies (`KeyringSource::rewrap_at_rest`), each under the slot lock of the
  shard it belongs to, at 64 a second. Staged Raft data sits under its
  shard's own keyring, so it moves with it; offloaded copies are not
  rewritten. `keyrings_on_older_keys` counts only the open shards' keyrings
  still on an older key, so a 0 there does not mean an older tenant key can
  be destroyed. A census counts what that gauge leaves out: every `keyring`
  file under the data directory, open or closed, in `.kept/` or in a copy
  being built, by the version it is wrapped to (`encryption::Census`,
  skipping `.deleted/` and `.discarded/`). The broker takes one at start,
  after each rewrap pass that follows a key change and every 10 minutes,
  and `GET /encryption/tenant-keys` shows the last one as `census`, with
  the control plane's key counter it was taken against (`keys_seq`) and
  the tenants whose newest keys did not open (`behind`). A keyring write
  that can change its wrap, and a rename of a directory holding one, is
  recorded so a census running meanwhile reads that directory again, and
  a new keyring takes its tenant's current key as it is stored, under a
  lock the census waits on. See "The census: what a broker counts" in
  [`tenant-key-retirement-design.md`](tenant-key-retirement-design.md).
  Once every node's census clears a version, an operator can retire it
  (`DELETE /v1/tenants/{t}/encryption-keys/{kid}`, metadata level 68): the
  control plane removes its sealed form and keeps a tombstone, and each
  broker drops its copy after a census of its own finds nothing under it.
  Each offload manifest entry records the tenant key its keyring was
  wrapped to at upload (`docs/storage-format.md`), so the versions
  offloaded segments name can be counted.
- **The root key** rotates by rewrapping each tenant key's private half, one
  metadata command per tenant key version. With a root key file:
  1. `felix-broker encryption-root generate --out new.key` writes the new
     key file and `new.key.pub`.
  2. Brokers are restarted, one at a time, with `new.key` as
     `FELIX_ENCRYPTION_ROOT_KEY_FILE` and the old file in
     `FELIX_ENCRYPTION_PREVIOUS_ROOT_KEY_FILES`. They open each tenant key
     under the root it names (`RootSet`), so keys under either open.
  3. Every control-plane member is restarted with `new.key.pub`, so new
     tenant keys are sealed under the new root. A member still on the old
     public half would go on sealing new keys under the old root.
  4. `felix-broker encryption-root rotate --from old.key --to new.key.pub`
     first checks that the control plane seals under the new root
     (`GET /v1/encryption-keys` answers the member's root id) and refuses
     otherwise. It then reads every version, reseals each one still under
     the old root (the same key pair; only its key-encryption key is
     wrapped again) and puts it back with
     `PUT /v1/tenants/{t}/encryption-keys/{kid}` (metadata level 66). The
     control plane takes only the same key pair, with the same sealed
     private half, under the root it now holds, from an operator with
     `tenant.manage` on the cluster. A version that does not decode or
     open is reported and skipped, and the run exits non-zero. `--dry-run`
     lists what is left, and a second run moves nothing once all are done.
     Each broker also moves its own copy of a tenant the control plane no
     longer lists (a deleted tenant whose keys have not yet been dropped after
     its shards are gone, or a tenant missing without a tombstone), and of a key
     version the control plane lacks (after a restore), to the new root, at
     its next refresh while it holds both roots.
  5. `rotate --check --from old.key --to new.key` must exit 0: it moves nothing
     and fails while any version is under the old root or a root that is
     neither, or the control plane does not say it seals under the new one.
     Given `new.key` itself rather than `new.key.pub`, it also opens every
     version under the new root, since the control plane cannot check the
     wrapped key a reseal carries.
  6. Brokers are restarted without `FELIX_ENCRYPTION_PREVIOUS_ROOT_KEY_FILES`
     and the old file is destroyed. A broker that was down through step 4
     needs the control plane reachable when it starts: its copy still names
     the old root, and it refuses to start on a key it cannot open, except
     for a tenant the control plane no longer lists, or a key version it
     lacks, which it logs (`felix_tenant_keys_dropped_unopened_total`) and
     leaves out, with the shards wrapped to it refused. Copies of the old sealed forms remain in
     metadata snapshots and backups taken before step 4, wrapped to the old
     root, so they are unreadable once it is gone.

  A transit root rotates inside the KMS (`vault write -f
  transit/keys/<key>/rotate`): its key keeps its name, so the root id is
  unchanged, and the KMS opens what earlier versions wrapped until its
  `min_decryption_version` is raised.
- **Re-encryption** is only needed when a data key itself is believed
  exposed. Rotating the key stops new data using it, and retention ages out
  the old data. For data kept a long time, `felix-broker reencrypt` runs on
  a stopped broker's data directory: each sealed shard's keyring gets a
  fresh data key, every segment, snapshot and sealed file under an older
  key is sealed again under it and swapped in by rename, and the older keys
  are dropped once no file names them
  (`felix_storage::encryption::reencrypt_shard`). A segment keeps every
  frame or record at the same position with the same header, so indexes
  and durable marks still point at the same bytes. It opens the tenant keys
  from the broker's copy with the broker's own root key settings, and
  `--tenant` limits it to some tenants. Copies under `.kept/` are left as
  they are and keep the keys they name, and a shard with offloaded segments
  is refused. A shard that fails is reported and the run goes on to the
  next, exiting non-zero at the end. With `--tenant`, a shard whose tenant
  cannot be told is reported as skipped rather than failed. A tenant key in
  the copy that no longer opens, such as a deleted tenant's after a root
  rotation, is reported and left out: its shards fail, and naming that
  tenant with `--tenant` is refused. A temporary a
  crash left beside a file being replaced (`head.tmp`,
  `raft-snapshot.recv` and the like) is removed, as the broker would. A
  crash can also tear a segment's tail, which only the broker's startup
  repairs: the tool reports that segment as damaged and leaves it, so start
  the broker once, stop it, and run the tool again.
- **Turning encryption on** for a node that already has data writes new
  segments encrypted and leaves the old ones as they are, readable, until
  retention removes them. `felix_storage_plaintext_segments` counts them,
  over the shards open with a keyring, so the operator can see when none
  are left (`encryption/plaintext.rs`).
- **Erasing a tenant** destroys its tenant key: the metadata command removes
  the wrapped private half and every node drops its copy. Copies of the
  wrapped private half in old metadata log entries, snapshots and backups
  are still wrapped to the root key, so with one shared root key the erase
  is complete only after a root rotation and a purge. A KMS backend can give
  each tenant its own root key, and deleting that KMS key completes the
  erase at once.

## Crash and recovery

The ordering rules, each enforced where the write happens:

1. A data key is in the keyring, synced, before any segment header names
   it.
2. A segment header is synced before its first frame, as today.
3. A key leaves the keyring only after every segment naming it is unlinked
   and the directory synced.
4. After any cut, the next append opens a new segment.
5. A rewrap replaces the keyring whole through `state_file::store`, so a
   crash leaves the old keyring or the new one, and both open.

A keyring that is missing or does not decode while a segment names it is
damage, refused at open like interior corruption. It is never rebuilt,
because the keys cannot be. A segment whose body fails to authenticate is
damage too, reported with the shard, segment and position. Neither is
treated as a torn tail.

When the custody backend cannot be reached at startup, the broker opens
nothing that needs a key and stays unready, naming the backend, rather than
serving some shards and not others. A KMS outage after startup does not
affect open shards: their keys are in memory.

A pre-0.9 build cannot read version 10 segments: it would take one for a
damaged segment. So sealing waits for the `encrypted_storage` fleet feature.
Until it is finalized a broker makes no new keyring, though a shard that
already has one opens under it. A new cluster finalizes it at its first
registration; a cluster upgraded from 0.8 leaves it to the operator, so the
upgrade can be rolled back until then. Once it is finalized the control plane
refuses a broker that does not report it, before that broker opens its
storage. The first encrypted write leaves an `encrypted-storage` marker at the
durable root, as `record-headers` does, and a directory with the marker
refuses to join a fleet without the feature
(`cluster::membership::join_refusal`).

## Channels that carry keys

The data on disk is only as safe as the key exchanges that protect the same
data and keys in flight:

- Peer connections carry decoded entries and snapshots. Felix's rustls
  provider already offers `X25519MLKEM768` first, but falls back to a
  classical group if the peer does not offer it. With encryption at rest on,
  the peer listener and dialer offer hybrid groups only
  (`PeerTransportConfig::hybrid_key_exchange_only`, set from the root key
  file): `X25519MLKEM768`, `SECP256R1MLKEM768` and `SECP384R1MLKEM1024`, in
  that order. A broker without encryption still offers `X25519MLKEM768`
  first, so the two agree on it and turning encryption on refuses no Felix
  peer.
- The connection to a KMS carries data keys. It must negotiate a hybrid
  group unless the operator opts out by name.
- Client connections carry payloads, which are the client's to protect.
  They keep offering the hybrid group first and still accept classical
  clients, with a setting to require hybrid.

## Performance budget

Measured on the build machine for this design (4 vCPUs, Intel Xeon at
2.3 GHz with AES-NI and VAES, aws-lc-rs 1.19):

| Operation | Time |
| --- | --- |
| AES-256-GCM seal, 128 bytes | 125 ns |
| AES-256-GCM seal, 1 KiB | 196 ns |
| AES-256-GCM seal, 16 KiB | 1.26 µs (13 GB/s) |
| AES-256-GCM seal, 64 KiB | 4.47 µs (14.7 GB/s) |
| AES-256-GCM open, 1 KiB | 229 ns |
| ML-KEM-1024 encapsulate / decapsulate | 16 µs / 20 µs |
| P-384 key generation and ECDH | 235 µs |

The record log on the same machine, before this change (`felix-log-tool
bench`, `--fsync none`, concurrency 1, 200,000 records, a fresh directory
per run):

| Payload | Batch | Records/s | p50 | p99 |
| ---: | ---: | ---: | ---: | ---: |
| 128 B | 1 | 34,382 | 26 µs | 62 µs |
| 128 B | 16 | 249,515 | 49 µs | 98 µs |
| 1 KiB | 1 | 22,608 | 41 µs | 90 µs |
| 1 KiB | 16 | 172,539 | 54 µs | 92 µs |

At 1 KiB a seal is 0.5% of a batch-1 append there, and 3.4% of the 5.8 µs
each record costs at batch 16, where every record is sealed on its own. A
frame is sealed once for the whole batch, so a 16-record frame of 1 KiB
records costs 1.26 µs, or 1.4% per record. This machine's disk path is
slower than the Mac Studio's in `storage-performance.md`, so the shares
there will be larger; the gate cells below are what decide.

A wrap costs about 250 µs and an unwrap about 140 µs, once per shard open
or key rotation. Ten thousand shards opening at startup cost about 1.4 s of
CPU for unwraps, spread over the open pool.

On the data path a frame costs one seal on the append thread and one open
per disk read (reads from the replay ring and the Raft tail cache are
already plaintext in memory). Against the release gate in
[`release-gate.md`](release-gate.md):

- With encryption off, nothing changes: segments are version 9 and the
  path is the same code. The existing cells hold at their 0.97 throughput
  and 1.10 p99 rules.
- Encryption on gets its own cells, cell 1 and cell 2 rerun with
  encryption on. The budget is 0.95 of the unencrypted throughput and 1.05
  of its p99 at 1 KiB, batch 1, and 0.93 throughput at 64 KiB, batch 64.
  The tightest storage budget is 300k records/s at batch 1, or 3.3 µs per
  record, and a 1 KiB seal is about 6% of that. On `on_commit` the seal
  runs before the write and the fsync wait dwarfs it.
- Each frame or record grows by its 16-byte tag. At 1 KiB that is 1.6% more
  bytes written.

`felix-log-tool bench --encrypt` seals the record log under a keyring made
for the run, so the record log's cost can be measured with the rest of the
storage budgets. Its JSON line says `"encrypted": true`.

## Decisions

- **Encrypting brokers need a node id.** A broker with a root key and
  durable storage refuses to start without `FELIX_NODE_ID`, so it registers
  as a node and the control plane can know what keys it holds. A root key
  without durable storage encrypts nothing and needs none.
- **AES-256-GCM for data, hybrid ML-KEM-1024 and P-384 for every wrap.**
  The data cipher is already quantum-safe. Hybrid wrapping means neither a
  lattice break nor a classical break alone opens a key, which is the right
  stance after this month's news.
- **ML-KEM-1024, not 768.** CNSA 2.0 names 1024, the cost is a few
  microseconds per shard open, and a wrapped key is written once. The TLS
  side stays on `X25519MLKEM768`, which is what browsers, rustls and KMS
  endpoints negotiate.
- **Felix's own combiner as suite 1, the HPKE RFC as suite 2.** The drafts
  are still changing; a suite id in every wrapped key keeps the format
  agile.
- **Encrypt inside the frame and record codecs, headers in the clear.**
  Recovery keeps working without keys and the torn tail rules do not change.
  Block-level encryption under `fs.rs` was considered and rejected: a
  length-preserving cipher has no integrity, and an authenticated one breaks
  the positions the indexes and recovery depend on.
- **Position nonces with a new segment after every cut.** No nonce bytes on
  disk, no counter to persist, and no nonce reuse even when a cut tail had
  reached the disk.
- **Data keys per shard per replica, never sent anywhere.** Replication and
  snapshots move decoded data inside post-quantum TLS. A lost keyring costs
  one replica's copy.
- **Keys in a `keyring` file beside the segments, not in segment headers.**
  Rotating a tenant key rewrites small files; segments are never rewritten.
- **Two small crates hold the cryptography.** `felix-suite` (Apache-2.0)
  holds the suites, key types and the wrapped-key encoding, because the
  clients' end-to-end encryption uses the same wrap. `felix-keys` (AGPL-3.0)
  holds the custody backends on top of it, for the broker and the control
  plane. Each is small with one cryptographic dependency, which keeps them
  easy to review and fuzz. `felix-keys` is not published.
- **Off by default in 0.9.0.** It is a new format with a downgrade marker,
  so turning it on should be an operator's choice until a release has run
  it.

## Questions

1. **Directory names.** Shard directories carry stream and cache names in
   the clear. Hashing them with a cluster key would hide them, but every
   tool that reads a data directory by name would change. Recommended: a
   0.10 change, with `felixctl` doing the mapping.
2. **Memory.** Payloads are plaintext in the replay ring, the Raft tail
   cache and the cache engine. Swap can write them out. Recommended: say so
   in the operator docs and recommend encrypted swap; no code change.
3. **End-to-end encryption**, where the broker only routes ciphertext, is a
   client feature and separate from this design. It is designed in
   [`end-to-end-encryption-design.md`](end-to-end-encryption-design.md).

## Next steps

Each is a branch with its own tests, smallest first.

1. `felix-suite` and `felix-keys`: suite 1 wrap and unwrap, key types and
   the wrapped-key encoding in `felix-suite`; the custody trait and the
   local-file backend in `felix-keys`, with a fuzz target for each decoder.
2. `felix-storage`: the `keyring` file, segment key derivation and the body
   cipher, with crash-point tests for the ordering rules.
3. Frame segments version 10: writer, scan, reader, the new-segment-after-cut
   rule and the downgrade marker.
4. Record segments version 10, which covers the control plane's metadata
   log.
5. Snapshot chunk sealing, and whole-file sealing for `keys.idx`, `head`
   and the producer files. `raft-floor` comes in with a snapshot install, so
   it is sealed with the snapshots.
6. Tenant keys in the metadata store (a new metadata level), broker
   configuration and the custody wiring.
7. Hybrid-only peer TLS, and the OpenBao transit backend.
8. Rotation commands, `felix-broker reencrypt`, metrics, the gate cells
   and `--encrypt` on the bench.
9. Offload: upload a copy of the keyring beside the segments it covers.
