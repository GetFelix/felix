# Retiring old tenant encryption keys: design

Status: implemented in 0.9.0 (#3953), all seven steps of the plan below:
the census counts keyrings and offloaded segments by version, keyrings are
made and rewrapped only under keys from a control-plane answer of the
running process, brokers send their census, and an operator retires a
version at metadata level 68 once every node's census clears it. It extends "Rotation and re-encryption"
in [`encryption-at-rest-design.md`](encryption-at-rest-design.md), which
explains the keys involved.

A tenant key rotation adds a version and makes it current. Every broker
then rewraps its keyrings to the new version, but the older versions stay
in the control plane for good, up to 16 per tenant. Retiring a version
removes its sealed private half from the control plane and from every
broker's copy, so data wrapped only to it can no longer be opened by
anyone who later gets the root key.

A retire cannot be undone. If a broker still has one keyring wrapped to the
retired version, that shard copy is unreadable from then on. So the control
plane retires a version only when every registered node has said, in a
report it can trust, that it holds no keyring wrapped to it.

## What was decided

Three decisions were made on the issue, and the rest of this design follows
from them:

1. A version is retired only once every registered node reports that it
   holds no keyring wrapped to it. A broker that encrypts must run with a
   node id. No retire happens on an operator's word.
2. Copies offloaded to the object store are held by no node, so a version
   is not retired while any of the tenant's shards has offloaded segments
   sealed under it. Re-encrypting or removing those segments clears the way.
3. The cap stays at 16 versions per tenant. If 0.9 is short on time,
   retirement does not ship, and nothing in 0.9 may make adding it later
   need a migration.

A node's report has to count the keyrings of open and closed shards, the
copies under `.kept/` and the staged Raft data, and a registered node that
has not reported since the version stopped being current blocks the retire.

## Where keyrings live on a broker

A keyring is the `keyring` file in a shard directory
(`crates/server/felix-storage/src/encryption/keyring.rs`). Its header holds,
in the clear, the keyring id and the id of the tenant key version every
entry is wrapped to (bytes 24 to 40). Reading which version a keyring needs
takes no key, only a read of the file and its CRC.

A broker's data root can hold keyrings in these places:

| Place | Opened by | Rewrapped today |
| --- | --- | --- |
| A shard directory open now | the log that serves it | yes, after each refresh pass and as it opens |
| A shard directory not open now | nothing until the shard opens again | yes, by the pass at rest below |
| `.kept/<shard>.<copy id>/`, a Raft copy rotation moved aside | a later start that copies it back (`raft_copy/start.rs`, `carry_keyring`) | yes, by the pass at rest below |
| A same-node copy being built (`raft_log/frame_copy.rs`, no production caller today) | the copy, which renames it into place | no |
| `.deleted/<dir>`, a deleted stream waiting for removal | nothing | no |
| `.discarded/<shard>.<n>/`, a half-built standalone re-form directory moved aside (`raft_copy/alone.rs`) | nothing; it is never purged | no |

Two kinds of staged Raft data have no keyring of their own. A learner's
base pull writes `base-staging/` inside the shard directory, and
`Staging::begin` refuses to start unless the staging log is sealed under the
shard's own keyring (`raft_copy/staging.rs`). A snapshot received from a
peer is written to `raft-snapshot.recv` in the shard directory, sealed under
the same keyring (`raft_log/snapshot/staged.rs`). Both need exactly the
keyring of the directory they sit in, so counting and rewrapping that
keyring covers them.

A copy under `.kept/` carries the keyring of the shard it came from, with
the same keyring id. The shard's own keyring keeps every data key a kept
copy names (`encryption/named.rs` scans `.kept/` before it prunes), so a kept
keyring can be rewrapped on its own, and a kept copy that is copied back
later opens either way.

Offloaded segments in the object store are the shard's sealed segments,
byte for byte. Today they open through the shard's local keyring, which
also never prunes a key while the shard has offloaded segments. Uploading a
keyring copy beside them is step 9 of the encryption design's next steps;
once that ships, an object store copy needs the version its keyring copy
was wrapped to when it was uploaded.

## The census: what a broker counts

A census is one count of every keyring a broker holds, by tenant key
version. A broker takes one:

- once at start, after its storage roots are admitted and before it
  reports itself ready;
- after every rewrap pass that follows a change in a tenant's current key;
- every 10 minutes otherwise, so a keyring that a rewrap could not move is
  still seen.

It walks every data root the broker opens (the durable root and its
`caches/` and `counters/` roots) and decodes every file named `keyring`
anywhere under them, except under `.deleted/` and `.discarded/`. Nothing
ever opens a directory in either: `.deleted/` waits for removal, and
`.discarded/` holds half-built directories a standalone re-form moved out
of the way, kept only for inspection. Counting them would block every
retire for good, since the rewrap pass skips them too. A change that ever
reads from `.discarded/` has to add it to the walk and the rewrap pass.

The walk includes directories ending in `.frame-copy`, a same-node copy
being built (`raft_log/frame_copy.rs`, which nothing in production calls
today), and `keyring.reencrypting` from `felix-broker reencrypt`. Every
other keyring write goes through `state_file::store` and its
`keyring.tmp`, including `carry_keyring` in a start; `copy_kept` copies no
keyring. The walk skips `keyring.tmp`, because a temporary a crash left is
never loaded (`state_file.rs`) and one being written is renamed only by a
store the fences below catch. This finds closed shards, kept copies and copies being
built without opening any of them, and it cannot miss a new place a later
change puts a keyring in. Counting too much
is safe: it only delays a retire. A keyring that does not decode makes the
census incomplete, and an incomplete census blocks every retire until it is
fixed, since the version it needs is unknown.

The walk runs on a blocking thread at a low rate. A keyring is a few KiB,
so ten thousand shards cost tens of MiB of reads per census.

Two things can change what is on disk while the walk runs, and both are
fenced:

- **A keyring is written, copied or moved during the walk.** A copy
  rotation renames a shard directory into `.kept/`, and a same-node copy
  renames its building directory into place. A walk that lists the source
  after the rename and the destination before it would miss the keyring.
  A copy is also not atomic: `copy_frame_log` copies the log's files one by
  one, the keyring after the segments, so a source rewrapped between the
  walk's two looks can leave a building directory that gets a keyring under
  the older version after the walk passed it. So every keyring write in
  `felix-storage` that can change which version a file is wrapped to (a
  new keyring, a rewrap, a copy of a keyring file, a carried keyring) and
  every rename of a directory that holds one names its directories as a
  change in flight before the operation starts, and records them in a
  small change log, raising a counter, once it ends, landed or not. A
  data key rotation keeps the wrap and records nothing. The census's last
  look, under the exclusive creation lock, finds the log quiet and nothing
  in flight under its roots before it counts. A change in flight makes it
  wait (up to 2 s, then the census is incomplete); a walk that saw the
  counter move re-reads only the directories in the log since it started,
  so a busy node does not make it start over. Recording only after the
  operation is not enough: the walk can list `.kept/` before a rename into
  it and the shard directory after, and finish before the record lands. Re-reads are bounded: if the
  log overflowed, or the walk has re-read three rounds and changes keep
  coming, the census is reported incomplete and tried again at the next
  interval. Only the broker writes
  its data root while it runs, so a log in the process sees every change. A same-node copy also holds
  its source's slot lock (see "Getting keyrings off an older version") for
  the whole copy, so a rewrap never lands in the middle of one.
- **A shard makes a new keyring during the walk.** `KeyringSource::open_new`
  takes the tenant's current key, stores a new keyring wrapped to it and
  then publishes the open handle. A shard that took the current key before
  a refresh changed it could store its keyring after the walk passed its
  directory. Today the key can be taken long before the store:
  `KeyringSource::pinned` keeps the tenant's whole status, key included,
  for an operation that awaits in between (a log open in `log/config.rs`,
  and the Raft copy paths in `raft_copy/fresh_epoch.rs`, `start.rs` and
  `judge.rs`). So a pinned source keeps only whether the tenant encrypts,
  which is what the marker decision needs, and `open_new` reads the live
  current key itself, under a shared creation lock. If the pin says the
  tenant encrypts and the live status no longer gives a key (unknown, or
  plaintext), the open is refused; it never writes in the clear. The live
  key has to come from an answer this process applied. The `tenant_keys`
  copy a start loads may come from a restored backup and still name as
  current a version retired since, so until an answer for the tenant
  applies, `open_new` refuses to make its keyrings and the rewrap pass
  leaves them alone. Existing keyrings still open from the copy. While it
  still holds the creation lock, `open_new` records the new handle in a
  registry: the directory and a weak reference to the handle, whose
  `wrapped_to` can be read without the directory's slot lock. The census
  takes the creation lock exclusively for a moment after the walk and adds
  the version of every live handle in the registry, dropping entries whose
  handle is gone.

  A handle can be dropped before the census takes the lock, which takes it
  out of the registry. So `open_new` records its new keyring's directory in
  the change log, and raises the counter, while it still holds the creation
  lock, and the census makes its last read of the counter under the
  exclusive lock. A keyring made with an older current key is then on disk
  before the walk reached it, in the registry, or in the change log the
  census reads before it finishes.

  The lock order is: a directory's `DirLock` (the lock a log takes on its
  directory, `disk_log/dir_lock.rs`), then its slot lock, then the creation
  lock, then a handle's own lock. A start holds the `DirLock` and then
  takes the slot lock; `open_new` runs under the slot lock and takes the
  creation lock shared; the census takes the creation lock and never a slot
  lock or a `DirLock`; the rewrap pass never takes a `DirLock` while it
  holds a slot lock; nothing takes a slot lock while it holds the creation
  lock or a handle's lock. The census cannot read open handles through
  `KeyringSource::open_shards` for this reason, since that locks each slot.

The census also counts, for each version, the shards with offloaded
segments under it. Each offload manifest entry
(`disk_log/offload/manifest.rs`) records the tenant key version the shard's
keyring was wrapped to when that segment was uploaded, which needs a new
manifest version. A shard counts toward every version its entries name. An
entry written before the field existed names no version when the shard has
a keyring; such a shard makes the census report its tenant as unsure, which
blocks every retire for that tenant until those entries are removed. Today
only a truncation or a reset removes an entry; retention does not
([#3983](https://github.com/GetFelix/felix/issues/3983)), so a version stays
pinned until one of those runs. Blocking is the safe failure here. Until keyring copies are
uploaded, this is stronger than strictly needed: the objects only open
through the local keyring, which is rewrapped. It is kept so that the rule
does not change on the day the copies ship.

The census reads each manifest from disk, so open and closed shards and
kept copies count alike. An entry is recorded long after its upload read
the keyring's version, so a census could pass the directory between a
rewrap and the record and miss the older version. An upload therefore names
itself to the census (`census::Upload`) before it reads the version and
until its entry lands; the census counts the version of every upload under
way without waiting for it, and the upload's end is recorded in the change
log so a walk that read the manifest early reads it again. An unsure shard's
tenant is the one its keyring's version belongs to; a shard whose tenant
cannot be told that way makes the census incomplete.

### What a broker reports

The census goes to the control plane in a new call,
`PUT /v1/nodes/{node_id}/tenant-key-census`:

```json
{
  "incarnation": 7,
  "registered_at_millis": 1798000000000,
  "storage_id": "a3f0...",
  "keys_seq": 42,
  "complete": true,
  "older": [
    { "kid": "9c1e...", "keyrings": 3, "offloaded": 0 }
  ],
  "unsure_tenants": []
}
```

`older` lists every tenant key version that some keyring or offloaded
segment on this node names, including the version the broker takes as
current. The broker does not filter by its own view of the current key:
that view can be behind (see `keys_seq` below), and the control plane,
which knows the true current version, ignores the entry for it. A version
absent from the list is needed by nothing here. A version is named by its id, which is
unique across tenants, so the report names no tenant except in
`unsure_tenants`.

`keys_seq` says how fresh the broker's view of the keys was. The control
plane keeps a counter that every key add and every retire raises, and
`GET /v1/encryption-keys` answers it as `seq`. The broker reports the `seq`
of the last answer it applied before the census started, and only an
answer it applied whole counts. Today a tenant whose new key does not open
on a broker keeps what it had (`TenantKeyStore::apply_answer` takes each
tenant whole or not at all), so that broker goes on making keyrings under
the older version. So the report also lists, in `behind`, each tenant whose
last answer did not apply, with the `seq` of the last answer that did:

```json
"behind": [ { "tenant": "acme", "seq": 40 } ]
```

A tenant whose answer has never applied in this process is listed with
`seq` 0. For a tenant in `behind` the control plane takes that `seq` instead of
`keys_seq`, so the broker's reports cannot clear a rotation of that tenant,
and one tenant whose key never opens holds back only its own retires.
After an import that is no longer so: such a tenant's `seq` stays below
the import's floor, so the control plane refuses the broker's whole
census and the node blocks every retire until that tenant's key opens.

`keys_seq` always comes from answers this process got from the control
plane. A broker that starts from its `tenant_keys` copy, with the control
plane down, has no `keys_seq` and sends no census until an answer arrives:
the copy may come from a restored backup, and the `seq` it would carry
says nothing about this process. A broker with durable storage and no root key
sends no census: its disk may hold keyrings it cannot open, so it blocks every
retire as `never_reported` until it has the root key. So does a broker without
durable storage.

A separate call, rather than a field on the heartbeat, keeps liveness free
of a write that can fail for reasons of its own, and matches how Raft copy
ids and Raft floors are reported. The broker sends the census when it
changed, and again whenever the control plane answers that it holds none
for the broker's current registration. The control plane writes it to the
metadata log only when it differs from the one held, so a steady fleet
writes nothing.

### Which reports count

The control plane keeps one census per node record. It takes a report only
when all of these hold, and answers 409 otherwise:

- the caller holds `node.manage` over the node, as for every broker call;
- `incarnation` and `registered_at_millis` are the node record's, so a late
  report from an earlier process, or from a node deleted and added again,
  is refused;
- `storage_id` is the one the node registered under;
- `keys_seq`, and every `seq` in `behind`, is not above the store's own
  counter, and not below the counter's value at the last import (see "Races"), so a report taken
  against the keys from before an import does not count after it.

A registration clears the node's census. A new process may be running on a
data directory restored from a backup, so what the last process counted
says nothing about it.

## Getting keyrings off an older version

Retiring needs every keyring moved off the version, so the rewrap task
grows to cover everything the census counts. After a pass over the open
shards (`KeyringSource::rewrap_open_shards`) that follows a change in a
tenant's current key, or after a census counted keyrings on an older
version that a walk can rewrap, the broker walks the data roots as the
census does (`KeyringSource::rewrap_at_rest`) and rewraps every keyring
still wrapped to an older version of its tenant. Not every pass walks,
since a pass follows every refresh and the walk reads every keyring; the
census every 10 minutes brings back anything a walk failed on. A census
asks for a walk unless, for every rewrappable version, it counts exactly
the keyrings the last whole walk found it could not reach, so a keyring no
walk can move costs no walk every 10 minutes; `felix_tenant_keys_rewrap_at_rest_skipped`
shows those.

No keyring is made under a new current key, or moved to it, before the
broker's `tenant_keys` copy holds that key. An answer is taken in this order
(`cluster/tenant_keys/answers.rs`):

1. The keys are opened and held. A keyring already on one of them opens from
   here on, and a tenant that gets its first key stops being plaintext. The
   current key does not change yet.
2. The copy is written.
3. The new current keys are used, the answer counts for its tenants, and
   `keys_seq` moves to the answer's `seq`.
4. The versions the answer names retired are noted.

A keyring on a key the copy lacks would not open after a crash and a start
with the control plane down. With a control plane restored from a backup older
than the key, this broker would have the key from nowhere: its copy of the
shard would stay unreadable unless another broker's `tenant_keys` still holds
the key and it is recovered from there.

A broker that cannot write its copy, because its disk is full or read-only,
stops after step 1. A rotated tenant's new shards still get the older key. A
tenant whose first key this is gets no new shard, and its existing plaintext
shards are refused if they open again meanwhile, since an open cannot tell an
old plaintext shard from one that should be sealed. After a start from the
copy no tenant gets a new shard. `keys_seq` stays where it was for every tenant, not only
the ones that changed, because the copy is one file. Its censuses then count as
`report_predates_rotation` for every version superseded since, so one such
broker holds up those retires across the cluster until it can write again.
`felix_tenant_keys_copy_unwritten` is 1 meanwhile, and the broker warns once a
minute at most with the error. Meanwhile the counts of keyrings on older keys
can be 0 after a rotation though none has moved, because the new key is not
current here yet. The copy is written again with the control plane's next
answer, so a broker that cannot reach the control plane does not recover by
itself. A broker that starts and gets an answer that changes its copy does not
start if it cannot write it.

- **A shard directory** is rewrapped under the directory's slot lock in
  `KeyringSource`, the lock every open of that directory takes. If the shard
  is open, it is left to the pass over open shards, whose handle `rewrap`
  runs as today. If not, the keyring is
  loaded, opened with the older version, rewrapped with `Keyring::rewrap`
  and stored through `state_file::store`, while no open can start.
- **A copy under `.kept/`** is rewrapped the same way, under the slot lock
  of the shard directory it belongs to. The start path that reads kept
  copies (`raft_copy/start.rs`) takes the same lock from this step on,
  around `carry_keyring`, and lets it go before `config.keyed_in(dir)`,
  which opens the directory's keyring and takes the slot lock itself. The store replaces the file whole, so any reader
  sees the old keyring or the new one, and both open while the older
  version is held.
- **A copy being built** is skipped. It is renamed into place by the copy
  that is running, and the next pass rewraps it there. The census still
  counts it.
- **A keyring reached through a symbolic link** is skipped too: its path
  is not the one its log locks. It is rewrapped when its shard opens, and
  the census counts it.
- **A keyring of a tenant whose current key the broker does not hold** is
  skipped, never rewritten. The census counts it.

The tenant a keyring belongs to, which its wrapping context needs, comes
from the version it is wrapped to: the broker holds every version by
tenant.

Each rewrap syncs a file, so the pass is paced (64 keyrings a second by
default) and skips a keyring whose rewrap failed until the next pass. A
failure is counted in `felix_tenant_keys_rewrap_at_rest_failed_total` and
logged with the directory.

Offloaded segments are not rewritten by any of this. Today only a
truncation or a reset removes their manifest entries; retention does not
([#3983](https://github.com/GetFelix/felix/issues/3983)), so a version they
name stays pinned, which blocks a retire and loses nothing. `felix-broker reencrypt` refuses a shard with
offloaded segments today, and teaching it to rewrite the objects is a later
change.

## Retiring a version

`DELETE /v1/tenants/{tenant_id}/encryption-keys/{kid}` retires a version,
matching `DELETE /v1/tenants/{t}/signing-keys/{kid}`. It needs
`tenant.manage:cluster:*`, as resealing does: the check depends on every
node in the cluster, and a tenant administrator should not be able to
destroy a key on the strength of a fleet they cannot see.

`GET /v1/tenants/{tenant_id}/encryption-keys/{kid}/retirement` runs the
same check without writing, and answers what blocks the retire:

```json
{
  "kid": "9c1e...",
  "retirable": false,
  "blocking": [
    { "node_id": "broker-2", "reason": "holds_keyrings", "keyrings": 3 },
    { "node_id": "broker-5", "reason": "report_predates_rotation" }
  ]
}
```

It needs `node.view:cluster:*` or `tenant.manage:cluster:*`.

### When a retire is refused

The rules are checked when the retire command is applied, so every
metadata replica decides the same way against the same state, as the
16-version cap is. The proposer checks them too, to answer early. A retire
answers 409 with the blocking list when:

- any metadata member is below level 68, the retire command's own level;
- any node record not declared dead does not report the
  `tenant_key_retire` feature, which a
  broker reports once it handles `retired` versions and the salvage rule
  below (`old_build`). A broker from before that would not keep a retired
  version it still needs;
- the version is the tenant's current one. A current version can never be
  retired;
- there is no registered node at all, since an empty fleet has proven
  nothing;
- any node record, in any lifecycle (`live`, `draining`, `down` or `left`),
  has no census from its current registration (`never_reported`);
- its census has `keys_seq` (or, for a tenant in `behind`, that tenant's
  `seq`) below the sequence at which the version stopped being current
  (`report_predates_rotation`);
- its census is not complete (`incomplete`);
- its census names the version in `older`, with keyrings
  (`holds_keyrings`) or offloaded segments (`holds_offloaded`);
- its census lists the version's tenant in `unsure_tenants`
  (`unsure`).

A `down` or `left` node blocks like any other. Its disk can come back, and
whatever it held is still there. Its last census still counts if it was
taken after the version stopped being current, since a stopped process
writes nothing; a start registers again, which clears it. A node whose disk
is truly gone is declared dead
(`POST /v1/nodes/{node_id}/declare-dead`). Today that refuses a later
registration only under the same node id and storage id
(`dead_registration` in `store/memory/nodes.rs`), so the same disk could
still come back under another `FELIX_NODE_ID`. At level 67 a storage id
declared dead is refused under any node id.

A storage id can also change under the disk. A broker whose data
directory became an older copy of itself rotates its storage id before it
registers (`rotate_storage_id_after` in
`services/felix-broker-service/src/node/storage.rs`), and the registration
body carries only the new id. A dead disk coming back that way would pass
the check. So at level 67 a registration also carries the id it rotated
from (the `replaced-storage` marker the rotation writes), and is refused if
that id was declared dead.

With both, a declared-dead node no longer blocks a retire. The claim is
about the registration paths Felix has: a disk declared dead cannot
register again under its own storage id, a rotated one, or another node
id. A disk whose storage id files an operator deletes or edits by hand is
outside what the control plane can see, and the operator page says not to
bring a declared-dead disk back.

Today `declare_node_dead` also refuses a node that reported no storage id,
which would leave such a node blocking every retire as `never_reported`
for good. At level 67 it is declared dead by node id alone: its record
names no data directory, and a registration under that node id with no
storage id is already refused once the node is declared dead. It can then
be deleted.

A node record can be deleted only once the node is declared dead. At
level 67 any other delete is refused (409). Deleting a down node's record
takes its keyrings out of the check while its disk could still come back,
and no census makes that safe: a census is a snapshot, and a node that
reported none can make a keyring under the current version before it
stops. With its record gone, that version can be rotated and retired, and
the disk registers again holding it. A declare-dead refuses the disk under
any node id and as the id a registration rotated from, so a delete after it
takes nothing out of the check that can come back.

`keys_seq` closes the gap between a rotation and a broker hearing of it.
The add that makes version Y current records, on the version it replaces,
the sequence at which it stopped being current (`superseded_seq`). A census
taken from keys at or above that sequence was taken by a broker that no
longer made keyrings wrapped to the old version, and the creation lock
above makes sure every keyring it made earlier was counted. A version that
stopped being current before level 67 counts as superseded at sequence 1,
the first one any level-67 answer carries.

### What a retire changes

The retire command removes the version's sealed private half from the
store and leaves a tombstone in its place: the id, its creation time and
when it was retired. The store does not keep the sealed form, so a
snapshot or export taken after the retire cannot open it. A retire of a
version already retired answers 200 with the same state, so a retried call
is harmless. An unknown version answers 404.

The command and the tombstone need level 68. A member at 67 refuses an
entry it does not know, so the reports and the rest of step 6 of the plan
can ship and finalize at 67 in one release while retire waits for a later
one.

The 16-version cap counts versions that are not retired, so a retire frees
a slot. Tombstones are a few dozen bytes each; when the tenant is deleted at
metadata level 70 or above, its active and retired key ids move to
`deleted_tenants` in `GET /v1/encryption-keys` so brokers can drop them once
a complete census finds no keyrings or offloaded segments under them (#3956).

`GET /v1/encryption-keys` lists the tombstones per tenant as `retired`,
left out while empty, with `seq` at the top level. A broker that predates
this ignores both fields. `GET /v1/tenants/{t}/encryption-keys` lists the
tombstones too, and the retirement check of a retired version answers
`retired: true` with nothing blocking.

### What a broker does with a retired version

A broker today keeps every version it opened in memory while it runs, but
its `tenant_keys` copy takes a listed tenant's entry from the latest answer
whole, and at start nothing is held yet. So a version that an answer leaves
out is dropped from the copy at the next write, and after a restart it is
not held at all. A control plane restored from an export taken before a
rotation does exactly that, and keyrings under the newer version stop
opening; that is a bug on main today (#3978). A version missing from an
answer is not proof that it was retired, so the copy and the held keys
merge per version: a version the broker ever held stays, in memory and in
the copy, until an answer names it under `retired`. Every answer is merged
this way, so the first write at start never drops a version a
restored copy holds. If the write of the copy fails, what it should hold
stays in memory and is written with the next answer.

On seeing a version retired, the broker keeps it until a complete census
taken by this process, started after it saw the retire, finds nothing
under it; then it drops the opened key from memory and the sealed entry
from its copy. A census from before the retire, or from an earlier process,
does not count: after a restart there is none yet, and a version dropped
before the start's first census could be one a restored disk still needs.
If that census does find keyrings under it, the retire raced with something
(see the next section): the broker keeps the version, both in memory and in
its copy, rewraps those keyrings, and logs an error naming each
directory. `felix_tenant_keys_retired_still_held` counts such versions
until the next census finds none, and then the broker drops it.

## Races

**A node rewraps, reports zero, then gets an old keyring back.** Within one
process the only ways to get a keyring are to make one, copy one or restore
one. Making one reads the live current key under the creation lock, which
is not the retired one once `keys_seq` has passed the rotation and every
tenant in that answer opened. Copying one, from `.kept/` or into a building
directory, copies a file the census counted, or raises the change counter
and makes the census walk again. A restore of a
backup of the data directory needs the broker stopped, so the next start
registers again, which clears the census.

The case that is left is a backup restored while the node is stopped and
the retire lands before it starts again. A whole-directory backup carries
its own `tenant_keys` copy, which still holds the version's sealed form.
At start the broker opens the copy, its census finds keyrings under a
retired version, and the rule above keeps the version long enough to
rewrap them. That recovery needs the root key that sealed the copy. A
backup restored without its copy, or after a root rotation dropped the old
root, loses those shard copies. A Raft shard repairs a lost replica from
its peers, as for a lost disk; a shard with a single copy is lost. The
operator page says to take new broker backups after a retire.

**A new node registers during a retire.** The check runs in apply against
one state. A registration applied before the retire has no census and
blocks it. One applied after it comes from a broker that makes keyrings only
with keys from answers it got after the retire, so it never makes one
under the retired version.
If that broker's disk came from somewhere else and holds one anyway, the
rule for a broker that still holds a retired version applies.

**A shard moves between nodes.** Data keys never leave a node, so a move
makes a new keyring under the current version on the target, and the old
node keeps its directory until it deletes it. Each node's census covers
its own disk, and nothing about the move is counted twice or missed.

**A control plane restored from an older backup.** An import replaces the
store's keys with the backup's, as it does today. It also clears every
census, so every node reports again before any retire. It sets the key
counter above both the backup's and the store's own and records that value
as a floor: a report whose `keys_seq` is below it was taken against keys
from before the import and is refused.

An import today replaces the node records with the backup's
(`store/memory/export.rs`), so a node registered after the backup was
taken has no record afterwards. If it is down at the import, nothing would
make it report, and its disk would drop out of the check. So at level 67 an
import keeps every node record the store holds that the backup lacks, with
its census cleared, and such a node blocks as `never_reported` until it
registers and reports, or is declared dead (a delete needs that first). An import also replaces the
set of declared-dead directories with the backup's today
(`store/memory/export.rs`); at level 67 it keeps the union of both, and the
refusal matches on storage id alone, so declarations made before level 67
still count. A version retired
after the backup was taken comes back with its sealed form; that is
harmless, and it can be retired again. Like an erase, a retire is complete
only once metadata backups from before it are gone or the root that sealed
them is rotated out.

**A rotation during a retire.** A retire only ever removes a version that
is not current, and an add only makes the new version current. The two
commands do not touch the same state, so either order is fine.

## Brokers that encrypt need a node id

A broker without `FELIX_NODE_ID` does not register, so it cannot report a
census, and the control plane cannot know what it holds. A broker that has
a root key (`FELIX_ENCRYPTION_ROOT_KEY_FILE` or
`FELIX_ENCRYPTION_TRANSIT_ADDR`) and durable storage now refuses to start
without one, in `validate_encryption_has_a_control_plane`
(`services/felix-broker-service/src/config/validate.rs`), with:

```text
an encryption root key is set but FELIX_NODE_ID is not: a tenant key can be
retired only once every node reports which keys its keyrings are wrapped to,
and a broker reports as a registered node. Set FELIX_NODE_ID, with
FELIX_NODE_ADVERTISE_ADDR and a node credential (FELIX_NODE_TOKEN or
FELIX_NODE_TOKEN_FILE)
```

Encryption at rest is new in 0.9, so no released broker encrypts without a
node id, and this refuses nothing that worked before. A root key without
durable storage is warned about and ignored, as today, and needs no node
id. The environment variable reference
(`docs-site/src/content/docs/reference/environment-variables.md`) and the
upgrade notes say so.

This check ships in 0.9 even if retirement does not. If 0.9 allowed
encrypting brokers without a node id, adding retirement in 0.10 would need
those brokers reconfigured first.

## Operator flow

1. Rotate: `POST /v1/tenants/{t}/encryption-keys`.
2. Wait. Each broker takes the new version at its next refresh, rewraps its
   open keyrings, then its closed and kept ones, and reports a census.
   `GET /encryption/tenant-keys` on a broker's metrics listener shows its
   last census and whether the control plane took it.
3. Check: `GET /v1/tenants/{t}/encryption-keys/{kid}/retirement`. Each
   blocking node has a reason. A down node comes back or is declared dead.
   Offloaded segments keep a version pinned until their manifest entries
   are removed, which retention does not do yet
   ([#3983](https://github.com/GetFelix/felix/issues/3983)).
4. Retire: `DELETE /v1/tenants/{t}/encryption-keys/{kid}`.
5. Take new backups of broker data directories. A backup from before the
   retire can only be read with the copy of the tenant keys inside it.

The broker exports:

| Metric | What it shows |
| --- | --- |
| `felix_tenant_keys_keyrings_on_older_keys` | open keyrings on an older version, as today |
| `felix_tenant_keys_census_keyrings_on_older_keys` | every keyring the last census counted on an older version |
| `felix_tenant_keys_census_offloaded_on_older_keys` | shards with offloaded segments on an older version |
| `felix_tenant_keys_copy_unwritten` | 1 while the broker cannot write its key copy, so uses no new key and holds up retires; the two counts above say nothing then |
| `felix_tenant_keys_census_age_seconds` | time since the last complete census |
| `felix_tenant_keys_census_refused_total` | census reports the control plane refused |
| `felix_tenant_keys_rewrap_at_rest_failed_total` | closed or kept keyrings a pass could not rewrap |
| `felix_tenant_keys_retired_still_held` | retired versions this broker still needs |
| `felix_tenant_keys_retired_dropped_total` | retired versions this broker dropped |

`felix_tenant_keys_retired_still_held` is worth an alert: a nonzero value
means a retire went through while a keyring still needed the version.
`felix_tenant_keys_retired_dropped_total` counts the retired versions a
broker dropped. On the control plane, `felix_tenant_key_retires_total`
counts retires by `outcome` (`retired`, `already_retired`, `refused`). Its
audit log records every retire request and refusal with the caller and the
status, and its log names the blocking list of each refusal.

## A TLA+ model

The check is a snapshot taken across many processes and compared later,
and every way it can go wrong is an interleaving: a keyring made from a
stale current key, a directory renamed mid-walk, a report from a process
that has since restarted, a node deleted between its report and the retire,
an import. That is the kind of property the existing models in
`docs/formal/` check well, and a retire that is wrong loses data for good.
So a small model, `FelixTenantKeyRetire.tla`, comes before the reports
ship at level 67: a fence it finds missing can then still change what
level 67 records, without a migration.

It models two nodes, two tenants and three versions each, so the key
counter can be moved by the other tenant's rotation and a tenant can be
created after a node's report. Actions: rotate; create a tenant; make a
keyring under a node's view of the current key, as separate steps (read
the key, store the keyring, record the change, publish the handle, drop
it); refresh a node's view; rewrap one keyring; move a keyring into
`.kept/` and copy one back; a same-node frame copy, file by file; a census
as separate steps (read the sequence, walk, take the exclusive lock, read
the registry and the counter);
report; a key that fails to open on one node, and a start before any
answer; restart, optionally
restoring the disk and its key copy from an earlier state, with or
without rotating its storage id; delete a node
record; declare a node dead; import an older control-plane state; retire.

The invariant: every keyring on a disk that can still register is wrapped
to a version that is not retired, or to one its node still holds under the
salvage rule. Each fence gets a configuration with it removed that must
produce a counterexample: no creation lock, no handle registry, no `keys_seq` check, a single `keys_seq` with no `behind`, a version dropped from the copy because an answer left it out, no clear on
registration, no delete refusal, no census clear on import, no import
report floor, node records dropped by an import, a dead storage id allowed
under another node id, the dead set replaced by an import, a pinned current key, a current-version filter in
the report, a salvage drop on a census from before the retire, no change
counter, the counter raised after the creation lock is let go, a
registration that does not send the storage id it rotated from, an
offloaded entry naming no version or any version left uncounted, and a
keyring made from the key copy before any answer. TLC runs on the GCP box or in Actions, not on a laptop.

The model is [`docs/formal/FelixTenantKeyRetire.tla`](formal/FelixTenantKeyRetire.tla),
and [its section of the formal README](formal/README.md#retiring-a-tenant-key-version)
lists each configuration and what it found. It found four holes in
earlier versions of these rules, all fixed above: a change recorded only
after it ended (`FelixTenantKeyRetireRecordAfter`), now named in flight
before it starts; a delete refusal that looked only at versions that are
not current (`FelixTenantKeyRetireDeleteCurrent`); one that looked at every
version (`FelixTenantKeyRetireDeleteCensus`), unsafe because a census is a
snapshot, so a delete now needs a declare-dead; and a broker making a
keyring from its key copy before any answer, under a version retired while
it was down (`FelixTenantKeyRetireKeyFromAnswer`).

Taking out one of four fences alone loses nothing in the model, because
another one covers it. The handle registry and recording the change under
the creation lock cover each other. The counter going above both the
store's and the backup's makes the import's report floor redundant. For a
retire, the `keys_seq` check makes a report that leaves out the broker's
current version harmless: a report that clears a version comes from a
broker that applied the rotation away from it, so its current version is
never the one retired. The census counts the current version anyway, so
the count operators see is whole and nothing else that reads the report
has to know about a filter.

## Plan

Each step is one pull request with its tests. Steps 1 to 4 are safe to
ship alone: none removes anything, and each is useful without the rest.
Step 5 is the model, which comes before anything recorded at a new
metadata level. Step 7 is the only one that can lose data.

1. **Node id for encrypting brokers.** The config check and its error,
   the environment variable reference, the upgrade notes, a changelog
   fragment. Tests: a root key with durable storage and no node id is
   refused; with no durable storage it is not. This one must ship in 0.9.
2. **The census in storage.** `felix_storage::encryption::census`: the
   walk, the change log and counter on keyring writes that can change a
   wrap and on renames, each change named in flight before it starts and
   waited for by the census's last look, the partial re-read and its bound, pinned sources
   that keep only whether a tenant encrypts, the creation lock and handle
   registry in `KeyringSource` with the lock order above, a live read of
   the current key in `open_new` that refuses when the pin and the live
   status disagree, and counts by version with no filter on the current
   one. The broker tracks the last applied `seq` per tenant for `behind`,
   and shows the census on `GET /encryption/tenant-keys` with the census
   gauges. Tests: a closed shard, a kept copy and a building copy are
   counted; `.deleted/` is not; a keyring that does not decode makes the
   census incomplete; a rename or a keyring store during the walk makes it
   re-read that directory; a census whose last look finds a rename in flight
   waits for it; a data key rotation during the walk does not; a
   keyring made during the walk by a source pinned before a rotation is
   counted and is wrapped to the version current at its store; a census
   running while opens run does not deadlock (a test that holds a slot
   lock through a census); a keyring made with a stale key whose handle is
   dropped before the census locks is counted; a frame copy whose source
   is rewrapped mid-copy is counted; `.discarded/` is not walked; a tenant whose new key does not open is listed in `behind`
   and leaves the others' `keys_seq` moving; a broker started from its key
   copy makes no keyring for a tenant until an answer for it applies.
3. **Rewrap at rest.** Closed shards and kept copies, under the slot lock,
   paced, with a same-node copy holding its source's slot lock throughout
   and the start path taking it around `carry_keyring` only. Tests: after a
   rotation and one pass, a closed shard and a kept copy open under the new
   version alone; an open of the shard during its rewrap waits and then
   opens; a failed store leaves a keyring that still opens; a start that
   carries a kept keyring does not deadlock.
4. **Offloaded segments by version.** The manifest version with the tenant
   key per entry, and the census's `offloaded` count and unsure tenants.
   Tests: an upload records the keyring's version, a rewrap does not
   change it, removing the last entry (a truncation or a reset, since retention does
   not remove entries yet, #3983) clears it, and an old manifest reads as
   unsure for a shard with a keyring. A manifest that names no tenant key
   is still written as version 1, so a 0.8 broker can open it.
5. **The TLA+ model** and its configurations, with a pointer from this
   page. Its findings change steps 6 and 7 before either is written.
6. **Reports at level 67.** The key counter and `superseded_seq`, the
   census call with its fencing and `behind`, the census cleared by a
   registration and by an import, the import's report floor, its keeping
   of node records the backup lacks and the union of declared-dead
   directories, a dead storage id refused under any node id and as the
   id a registration rotated from,
   declare-dead for a node with no storage id, the node delete refused
   unless the node is declared dead,
   the read-only retirement check, and the broker sending its census.
   Tests: a report from an earlier incarnation, another storage id or a
   future `keys_seq` is refused; a registration clears the census; a
   registration that rotated from a dead storage id is refused; a delete
   of a node not declared dead is refused, even with an empty census; an
   import keeps a node record and a dead declaration the backup lacks; the
   retirement check names each reason.
7. **Retire at level 68.** It depends on #3978, the broker's per-version
   merge of its copy and held keys, which is being fixed on its own. Then
   the `tenant_key_retire`
   feature brokers report, the retire command with its checks in apply,
   the tombstone, `retired` in the key answers, the broker dropping a
   retired version only after a census by the same process taken after it
   saw the retire, the API page and this page's status. Tests: one per
   refusal rule, including a node without the feature; a retried retire;
   an end-to-end run that rotates, retires and restarts a broker with every
   shard opening; a broker that still holds a keyring under a retired
   version keeps the key and rewraps it; a restart before the first census
   keeps a retired version.

If 0.9 runs short, it ships steps 1 to 6 or fewer, and a later release
adds step 7 at its own level. Every field steps 4 and 6 add has a default
that means "not known yet", and every rule treats "not known" as blocking,
so nothing written by 0.9 needs to be migrated, and a 0.9 member finalized
at level 67 can never be handed a retire it cannot apply.
