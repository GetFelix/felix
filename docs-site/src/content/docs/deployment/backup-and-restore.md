---
title: "Backup and restore"
---

A tar of a running broker's volume is not a backup of the cluster. Each
broker's copy is taken at a different moment, a shard's leader may hold
records a majority never acknowledged, and nothing ties the copies to the
control plane's metadata. A **backup point** is what ties them together: one
committed offset per shard log, read from each shard's leader after a single
barrier instant. Copies of the leaders' shard directories, taken while the
brokers keep running, are cut back to the point on restore.

## What a backup point guarantees

- **Nothing acknowledged before the barrier is missing.** The barrier instant
  is recorded first, and every offset is read after it. A record acknowledged
  before the barrier is below the offset read for its shard.
- **Nothing uncommitted is included.** Each offset is the shard's committed
  offset on its leader: for a `Quorum` stream or cache, the quorum mark (and
  never past what the leader itself has made durable); for everything else,
  what the leader has acknowledged, which under
  `FELIX_DURABLE_FSYNC_MODE=on_commit` stops at the last synced record.
  A Raft shard's offset is one past the last record its leader
  acknowledged. That can be past its commit for a moment: a `Quorum` stream
  under a periodic fsync answers once a majority has written a record, and
  a `Leader` stream answers on the leader's lease. Such a record is in the
  point, since leaving it out would lose an acknowledged write.
- **Every shard is at its leader's copy, at one generation.** The assignments
  are read again after the offsets. If any leader or generation changed while
  offsets were being read, the whole collection starts over; after five tries
  the command fails rather than write a point from leaders that have since been
  replaced. A shard its leader cannot vouch for yet (just taken, lease lapsed)
  is asked about again a few times, and then the command fails naming it. A
  partial point is not a point.
- **A Raft shard is read on its elected leader.** Every broker is asked each
  round, and a shard is read as a Raft one when any broker lists a member
  of it. That is decided again every round, so a shard whose members are
  not listed yet is asked about again rather than read on the broker
  placement names, which need not lead it.
- **A Raft shard needs a majority of its brokers reachable.** Its point is
  taken only when most of the brokers that vote in its group answered in
  the same round, and while a membership change is in progress, most of the
  old set and most of the new one. A broker that has lost its leadership
  without hearing so yet cannot then pass for the leader, because one of
  the brokers that answered has already seen the newer leader. A broker
  that only copies the log and does not vote counts for nothing. Short of
  a majority the shard is asked about again a few times, and then the
  command fails naming it. A single-broker shard needs only that broker.
- **An in-memory stream is left out, by name.** It keeps no log, so there is
  nothing to copy or restore. The control plane's stream catalog says which
  streams are in memory. The command never works it out from a broker that did
  not answer: a durable shard nobody vouches for still fails the point. The
  shards left out are printed and listed in the manifest under `in_memory`.

"Acknowledged" means what the ack promised. A durable `Leader` publish is acknowledged
after the leader's write, so a record acknowledged before the barrier is in
the leader's log. See
[delivery semantics](https://github.com/GetFelix/felix/blob/main/docs/semantics.md).

## What it does not guarantee

- **The point is not one instant across shards.** Offsets are read one
  leader at a time, after the barrier, with no write pause. Every shard is at a
  committed prefix and nothing acknowledged before the barrier is missing, but
  a record written *during* the collection can be in the point on one shard and
  not on another. Felix orders nothing across shards, so no Felix guarantee is
  broken, but a client that published to shard B after an acknowledgement from
  shard A during that window can see B's record without A's after a restore.
  The window is one HTTP request per broker; keep placement quiet while taking
  a point and it stays short.
- **A `Leader` shard is cut at what its leader had.** A `Leader` stream's
  committed offset is its leader's acknowledged tail, which a failover could
  have lost; the point captures what the leader held, not what would have
  survived.
- **A trim just after the point can apply too.** If retention trimmed a shard
  just after its offset was read, the restore can apply that trim. Records that
  could be read at the point are then missing
  ([#4112](https://github.com/GetFelix/felix/issues/4112)).
- **A copy taken too late is refused.** A shard's group snapshots its state
  and drops the log below the snapshot. A copy taken after a snapshot past the
  point cannot be cut back to the point, and the restore refuses it. Caches
  do this most often, so copy them first, right after taking the point. If a
  restore refuses a copy, take a new point and copy again.
- **Brokers with no cluster** have no assignments, so there is nothing to take
  a point of. Stop a single broker and copy its data directory instead, and
  restore it as described under
  [Restoring a standalone broker](#restoring-a-standalone-broker).
- **Cache snapshots wait ten minutes for the copy.** A snapshot past the
  point would leave the copy with nothing to cut back to. So a broker that is
  asked for its offsets stops snapshotting its caches for ten minutes, and
  their logs grow by everything written in that time:
  [leave disk for it](/deployment/production/#disk). A cache shard snapshots
  anyway once its log has gained 1 GiB, or once the broker's held logs have
  gained 5 GiB together and its own the most. The broker logs that and counts
  it in `felix_broker_raft_backup_holds_ended_total`. Asking again starts the
  ten minutes over, but a cache that has put a snapshot off for twenty minutes
  takes it anyway, and a broker that restarts forgets the wait. Copy the caches within
  ten minutes, and check the copy (step 4 below), which finds one that was
  spoiled.

## Taking a backup

1. **Take the point.** It needs `node.view:cluster:*`, the permission that
   lists shard assignments.

   ```bash
   export FELIX_CONTROLPLANE_URL=http://felix-controlplane:8443
   export FELIX_CONTROLPLANE_TOKEN=<a Felix token>
   felixctl backup-point nightly-2026-09-27
   ```

   ```text
   backup point "nightly-2026-09-27" at 1790467200000 ms, metadata version 4182
   SHARD                   LEADER    GENERATION  RECORDS  COUNTERS
   t1/ns/orders/0          broker-1  7           918233   -
   t1/ns/orders/1          broker-2  5           901112   -
   t1/ns/prices/0 (cache)  broker-0  3           44120    -
   left out, in memory only: t1/ns/ticks/0
   wrote nightly-2026-09-27.backup-point.json
   ```

   Each broker's offsets come from `GET /backup/offsets` on its metrics
   listener (see [Broker API](/api/broker-api/#backup-offsets)), at
   `http://<the host of its client address>:8080`. `--metrics-port` changes the
   port for every broker, and `--broker broker-1=http://10.0.4.7:9090` names
   one broker's URL outright. `--out` names the manifest file.

2. **Copy each leader's shard directories and `controlplane_group` while it
   runs.** For every shard in
   the manifest, from the broker the manifest names as `leader`, under that
   broker's `FELIX_DURABLE_STORAGE_DIR`:

   | Shard | Directory |
   |---|---|
   | stream | `<root>/<shard dir>` |
   | cache, counters included | `<root>/caches/<shard dir>` |

   The shard directory is named after the tenant, namespace, name and shard
   (`t1_ns_orders_0-<hash>`; see
   [the storage format](https://github.com/GetFelix/felix/blob/main/docs/storage-format.md#directory-layout)).
   Copy the whole directory with this function, caches first. It takes the
   live shard directory and the directory to write, and runs in `sh`, `bash`
   and `zsh`:

   ```sh
   copy_shard() (
     live=$1 copy=$2.partial
     rm -rf "$copy" && mkdir -p "$copy" || exit 1

     { ls -A "$live" | grep -Ev '\.(frames|fidx)$' || :
       ls -A "$live" | grep -E '^pending-.*\.frames$' || :
     } | while IFS= read -r file; do
       cp -p "$live/$file" "$copy/" && continue
       [ ! -e "$live/$file" ] && [ ! -e "$copy/$file" ] || exit 1
     done || exit 1

     { ls -A "$live" | grep -E '^[0-9]+\.frames$' || :; } | LC_ALL=C sort |
       while IFS= read -r file; do
         cp -p "$live/$file" "$copy/" || exit 1
       done || exit 1

     for file in engine raft-copy ballot frames.mark; do
       [ -s "$copy/$file" ] && continue
       echo "$live: no $file in the copy" >&2
       exit 1
     done
     if ! ls "$copy" | grep -E '^[0-9]+\.frames$' >/dev/null; then
       echo "$live: no .frames segment in the copy" >&2
       exit 1
     fi
     for file in raft-purged keyring; do
       [ ! -e "$live/$file" ] && continue
       cmp -s "$live/$file" "$copy/$file" && continue
       echo "$live: $file changed during the copy" >&2
       exit 1
     done
     rm -rf "$2" && mv "$copy" "$2"
   )

   root=/var/lib/felix backup=/backups/nightly-2026-09-27/broker-1
   copy_shard "$root/caches/t1_ns_prices_0-<hash>" "$backup/caches/t1_ns_prices_0-<hash>"
   copy_shard "$root/t1_ns_orders_0-<hash>" "$backup/t1_ns_orders_0-<hash>"
   cp -p "$root/controlplane_group" "$backup/controlplane_group"
   [ ! -e "$root/tenant_keys" ] || cp -p "$root/tenant_keys" "$backup/tenant_keys"
   ```

   The last two lines copy files at the top of the data directory:
   `controlplane_group`, which names the control plane's metadata group the
   broker's data was written under, and (on an encrypted cluster)
   `tenant_keys`, which holds the broker's sealed copy of the tenant keys
   opened by its root key. Run them once for each broker you copy from. A
   broker restored with shard directories and without `controlplane_group`
   refuses to start, and an encrypted shard cannot be checked or restored
   without `tenant_keys` and `controlplane_group`.

   If it fails, run it again for that shard: the broker dropped or renamed a
   file while it was being copied. If it fails every time, the message says
   why, for example a path that is not a shard directory or a full disk. A
   failed copy stays in `<backup directory>.partial` and is not a backup.

   A shard's records are in its `.frames` files. The small files say what the
   group may assume about them. Every shard that has had a leader has these
   four, and the function refuses a copy without them: `engine` (which says
   Raft wrote the log), `raft-copy` (which copy this is), `ballot` (its vote)
   and `frames.mark` (how much of the log was synced).

   The rest exist only once something wrote them: `raft-committed`,
   `raft-epoch`, `raft-floor`, `raft-purged`, `raft-reform-alone`,
   `raft-reserved`, `raft-reserved-carried`, `raft-snapshot`,
   `raft-stopped`, `producers.forgotten` and `keyring`.

   Copy the whole directory, never a selection of it. The check in step 4
   cannot notice every file that is missing. Without `producers.forgotten` a
   record that a producer sends again can be taken as new, and without
   `raft-floor` records that retention trimmed can come back.

   The function copies the small files first, so that none of them claims more
   than the segments copied after them hold, then a segment the broker has
   prepared but not started, then the segments oldest first. It lists the
   segments once. A small or prepared file may be renamed away before it is
   read, and only that is skipped; any other failed `cp` fails the copy. A
   changed `raft-purged` means the broker dropped the start of the log during
   the copy, and a changed `keyring` that an encrypted shard's data keys
   changed. The `.fidx` indexes are left out because the broker rebuilds them.

   The copy may run past the point: records are never rewritten in place, so
   the bytes below the point are final, and whatever lands after them is cut
   on restore. A torn last record is repaired when the copy is opened.

3. **Store the manifest with the copies.** A copy without its manifest cannot
   be cut back to a committed point.

4. **Check the copy, right after making it.** Put
   the copied directories under one directory per broker, laid out as in the
   broker's data directory, and run this for each leader in the manifest:

   ```bash
   felixctl data restore-point --check /backups/nightly-2026-09-27/broker-1 \
     --point nightly-2026-09-27.backup-point.json --node broker-1
   ```

   It reads the copy, changes nothing, and decides as the restore does: a
   copy it passes is one the restore cuts. It verifies the checksum of every
   record, and that the snapshot and the log of each shard leave no entry out
   between them. Run it with the broker's `FELIX_DURABLE_*` settings if you
   changed them. When every shard can be restored it says so and exits 0:

   ```text
   all 3 logs in /backups/nightly-2026-09-27/broker-1 can be restored to point "nightly-2026-09-27"
   ```

   Otherwise it names each shard that cannot, with the reason, and exits 1. If
   the reason is that a snapshot covers the point, or that the log was purged,
   take a new point and copy again. For a copy that is short, damaged or
   missing entries, copying that shard again is enough. A copy that a disk
   error poisoned is refused too: copy it again once the broker has replaced
   its own.

   For an encrypted cluster, pass the broker's root key settings
   ([`FELIX_ENCRYPTION_ROOT_KEY_FILE`](/reference/environment-variables/#felix_encryption_root_key_file),
   plus `FELIX_ENCRYPTION_PREVIOUS_ROOT_KEY_FILES` during a root rotation, or
   `FELIX_ENCRYPTION_TRANSIT_*` for a transit KMS) and keep `tenant_keys` and
   `controlplane_group` in `DIR`. `--check` opens each shard's `keyring`
   read-only and changes nothing in `DIR`.

5. **Back up the control plane's metadata** from a state taken at or after the
   point, so every stream and assignment the point names exists in it. That is
   a storage-layer snapshot of the members' volumes (see
   [Metadata Raft](/architecture/metadata-raft/) and the Kubernetes
   [Backups](/deployment/kubernetes/#backups) notes). The manifest's
   `metadata_version` is the assignment change sequence the point was read
   against. Restoring the metadata from these snapshots is untested
   ([issue #4034](https://github.com/GetFelix/felix/issues/4034)).

Stop every broker before you restore the control plane's metadata. Older
metadata can make placement replace a leader that is still serving.

## Restoring

A cluster, even one with a single broker, takes the steps under
[Restoring a Raft cluster](#restoring-a-raft-cluster). `felixctl data
restore-point` cuts the copied logs back to the point, but no shard serves
until you re-form it with `felixctl raft reform`.

A standalone broker, one with no `FELIX_NODE_ID`, has no backup point. You put
its whole data directory back, run one tool and start it, and it re-forms its
own shards. See
[Restoring a standalone broker](#restoring-a-standalone-broker).

A backup taken on 0.7 cannot be restored on 0.8 or later. `restore-point` and
`rotate-storage-id` refuse it before they change anything, and name each shard
directory that is not a Raft copy.
Restore that backup on 0.7.

:::note[Offsets past the point]
The re-form a cluster restore runs, `felixctl raft reform plan --restore-point
FILE`, starts each shard's next epoch at the larger of the point's end and 2^14
offsets for every millisecond of the control plane's clock at plan time plus
an offset gap (2^40 by default and at most, `--offset-gap N` to choose
another, below 2^32 only with `--accept-short-gap`). The point's own clock is
not used. Records acknowledged after the point are lost with the restore, but
their offsets are not given out again, also when you restore from the same or
an older point a second time, as long as a shard has acknowledged at most
2^13 offsets per millisecond on average since the last restore and the
control-plane clocks agree within about four minutes. A shard restored again
within about four and a half minutes of its last restore is blocked until
the line has moved far enough past it; with a smaller gap than that restore
used, the wait is longer. A plan whose clock puts that line below the point's
end is refused unless you pass `--accept-short-gap`. A reader that kept an
offset past the point can tell from it that the record is gone, and new
records never take it. The gap is a header in the next segment, not disk
space.
:::

### Restoring a Raft cluster

A Raft shard has no leader to copy back into. The restore cuts the leader's
copy at the point, wipes every other copy, and re-forms each group from the
cut copy, with `felixctl raft reform` and the point. Anything acknowledged
after the point is gone, and its offsets are not given out again (see the
offset gap above). Every control-plane member must run 0.8.0 or later for the whole
restore. Do not roll one back while it is under way. Run these in order.

1. **Stop every broker, and restore the control plane's metadata** from the
   backup taken at or after the point. Skip the metadata restore if the control
   plane still has its own. Felix 0.8 has no tested procedure for it: read
   [Restoring beyond quorum loss](/architecture/metadata-raft/#restoring-beyond-quorum-loss)
   first, and keep the current volumes. The control plane must come back as
   the same metadata group. Brokers refuse data written under another one
   (see [A recreated control plane](/deployment/upgrades/#a-recreated-control-plane)).

2. **Put back only the leaders' copies.** On each broker, start from an empty
   `FELIX_DURABLE_STORAGE_DIR`. Keep the old directory until the restore is
   verified. Copy in the shard directories the
   manifest names that broker as `leader` of, from the backup in step 2 of
   [Taking a backup](#taking-a-backup), that broker's `controlplane_group`
   file, and its `tenant_keys` file if any tenant uses encryption at rest, at
   the top of the data directory. If the backup lacks `controlplane_group` or
   `tenant_keys`, take it from the broker's old data directory. Without
   `controlplane_group` the broker refuses to
   start in step 4. Its error says the data directory "holds data but records
   no control-plane metadata group" and goes on to suggest wiping the
   directory. Do not wipe it here: copy the file in and start the broker
   again. A broker that led nothing in the point stays empty. These empty
   copies come back as learners of the re-formed group. A cache shard's learner catches up from the leader's
   snapshot and becomes a voter again. A stream shard's learner first pulls
   the records below the re-form's gap from the leader's copy, then takes the
   snapshot and becomes a voter. Until then the shard serves and takes
   writes on its one cut copy and shows as under-replicated.

3. **Cut each leader's copy to the point**, on the broker that holds it, with
   the broker stopped. `--node` takes the broker's own id from the manifest.
   If any copy is encrypted at rest, set the broker's encryption root key
   configuration (`FELIX_ENCRYPTION_ROOT_KEY_FILE`, plus
   `FELIX_ENCRYPTION_PREVIOUS_ROOT_KEY_FILES` during a rotation, or
   `FELIX_ENCRYPTION_TRANSIT_*`) and keep `tenant_keys` and
   `controlplane_group` at the top of `FELIX_DURABLE_STORAGE_DIR`.

   ```bash
   felixctl data restore-point --point nightly-2026-09-27.backup-point.json --node broker-1
   ```

   The output looks like this (illustrative, not captured from a run; the
   numbers are made up):

   ```text
   new storage id 7d1c0e5a...
   t1/ns/orders/0 Stream (raft): -> 918233
   restored 1 logs to point "nightly-2026-09-27"; start this broker, ...
   ```

   The line marked `(raft)` is a Raft copy cut at the point, at the entry
   whose first record is at that offset. The command
   first checks that every stream, cache and counter log in the data directory
   is a Raft copy, and verifies that it can open every sealed copy with the
   configured root key and `tenant_keys`. If one is not a Raft copy, a log the
   point needs is missing, a required key or `tenant_keys` file is missing or
   wrong, or a sealed record fails authentication, it changes nothing at all
   and leaves the storage id untouched. Run `restore-point --check` on the
   copies first to find a damaged or unreadable copy before stopping to
   restore. It also
   refuses, and writes nothing to that copy, when the point falls inside an
   entry, when the copy holds a snapshot,
   a purge or a floor at or past the point: a copy taken after the point
   moved on cannot be cut back. It also refuses when the record below the
   point was written in another term than the point records: the leader
   lost a `Leader` write and a newer leader wrote over it before the copy.
   Take a new point and copy again. The restore makes every check that
   `--check` makes, so it reads each copy in full before it cuts it.

4. **Start every broker.** The Raft shards stay "not ready" and wait for a
   re-form; nothing is lost by waiting.

5. **Plan the re-form from the point.** This reads each broker and changes
   nothing. It needs `node.manage:cluster:*`. The `node.view` that the backup
   used is not enough.

   ```bash
   felixctl raft reform plan --restore-point nightly-2026-09-27.backup-point.json
   ```

   Illustrative output, not captured from a run:

   ```text
   plan 3f2a9c (cluster): done; 1 to re-form, 0 blocked, 0 left alone
   restore from backup point nightly-2026-09-27: no offset below the point plus 1099511627776 is given out
   SHARD           EPOCH  STATE   SOURCE    VOTERS    NOTE
   t1/ns/orders/0  0      reform  broker-1  broker-1  MAY LOSE ACKNOWLEDGED RECORDS: ...
   1 of these could lose acknowledged records; applying them will need --accept-loss
   ```

   The cut copy is the only voter: the wiped copies hold nothing the plan can
   vouch for, so they start as learners.

   A shard is `blocked`, with the reason, if the point does not name it, names
   another incarnation of it, or no restored copy ends at the point. Fix the
   cause (usually a missing or uncut leader copy) and plan again.
   A reason that names brokers that did not answer means the plan waited
   30 s for them. Check that they run and reach the control plane, look for
   a warning about refused re-form reports in their logs, and plan again.
   The new epoch starts at 2^14 offsets per millisecond of the control
   plane's clock at plan time, plus a gap (`--offset-gap N`, 2^40 by
   default). That keeps a later restore, from this backup or an older one,
   past every offset an earlier restore gave out, as long as a shard stays
   under 8 offsets per microsecond and the control-plane clocks agree within
   about four minutes. A shard whose last epoch began less than about four
   and a half minutes before the plan is `blocked` until the line clears it;
   plan again then. The point's own time comes from the
   machine that took it and is only shown. A plan made before another plan
   that already restored the shard is refused as `stale`; use the plan that
   won, or plan again once the control plane's clock is past its time.

6. **Apply it.** The plan says it may lose records, because the wiped copies'
   votes are unknown, and what it loses is what was acknowledged after the
   point. Name each shard to accept that.

   ```bash
   felixctl raft reform apply 3f2a9c --accept-loss t1/ns/orders/0
   felixctl raft reform apply 3f2a9c --accept-loss cache:t1/ns/sessions/0
   ```

   It prints each shard as `started` once its group has formed.

   A shard can also end as `failed` with `no copy was asked to stop` and the
   reason. Fix the cause and apply the same plan again. If the control
   plane no longer holds the plan, plan again.

   - *A broker has not acknowledged the placement incarnation.* After a
     metadata restore every registered broker has to hear from the control
     plane first, including one that holds none of these shards. Start it, or
     check that it reaches the control plane. If it is gone for good, declare
     its data directory dead and delete its node. The declaration cannot be
     undone:

     ```bash
     felixctl node declare-dead broker-4
     curl -X DELETE -H "Authorization: Bearer $OPERATOR_TOKEN" \
       http://controlplane:8443/v1/nodes/broker-4
     ```

     `felixctl node deregister` is not enough, because it keeps the node's
     record. The delete is also refused while a stream or cache delete fence
     waits on the node unless it is declared dead, and while a shard still
     names the broker. When a shard still names it, declare the old directory
     dead first (`felixctl node declare-dead broker-4`) and then start a new
     broker with the same `FELIX_NODE_ID` and an empty data directory, then
     plan again.
   - *The control plane is at an older metadata version.* Finish upgrading
     every control-plane member, then plan again.

   If the whole command fails because a control-plane member has not answered
   with its metadata version, start that member, or remove it from the
   control plane if it is gone, and apply the plan again.

7. **Verify.**

   ```bash
   felixctl raft reform plan
   ```

   Every shard reads `left_alone`: each has a leader again. Then read a shard
   back:

   ```bash
   felixctl sub orders --shard 0 --from earliest --format offsets --count 5
   felixctl cache get sessions some-key
   ```

   A stream returns the records the point held, and the first record
   published after the restore arrives at an offset at least the point plus
   the gap. A cache returns its restored values.

:::caution[Never touch one shard directory]
Do not delete, empty, move or restore a single shard directory under a broker's
data directory. To recover a broker's storage, stop the broker and replace or
wipe its whole data directory. Raft detects a
shard directory put back to an older state, except one put back to a state
from the last second with no election since. That window is longer while the
mark writer is backed up, up to about six seconds. A whole data directory put
back in the same run to such a state is not detected either, so restore whole
data directories only while the broker is stopped.
:::

## Restoring a standalone broker

A broker with no `FELIX_NODE_ID` keeps everything in its one data directory,
so its backup is a copy of that directory, taken with the broker stopped. A
copy taken while it runs is not a consistent point: its files are copied at
different moments, and copying takes no lock, so nothing refuses it.

1. Stop the broker.
2. Replace its whole `FELIX_DURABLE_STORAGE_DIR` with the copy.
3. Run the restore tool on it, with the broker still stopped. This step is
   required: a copy put back without it is not detected, and the broker can
   hand out again offsets it already handed out. `felix-broker restore-point`
   counts too, but a standalone broker has no backup point to give it.

   ```bash
   felix-broker rotate-storage-id --dir /var/lib/felix
   ```

   Both tools lock the data directory, as a running broker does, so either
   one refuses to run while a broker still holds it, with an error naming
   the directory.

4. Start the broker. It re-forms each shard by itself, so there is no
   `felixctl raft reform` to run.

Each stream and cache shard starts again from the records in the copy.
Anything acknowledged after the copy was taken is gone, and so are its
offsets: the first record published after the restore gets an offset of at
least 2^14 per millisecond of the broker's clock plus 2^40. A consumer that
kept an offset from after the copy finds no record there, and no new record
ever takes it. This holds under every fsync mode, as long as a shard
averaged at most 2^13 offsets per millisecond since its last restore and the
broker's clock has not gone back between the two restores.

A shard whose copy holds an epoch that began less than about 4.4 minutes of
clock before the restore waits until that time has passed, then starts by
itself; the log says how long. A much longer wait means the clock is behind
the one that started that epoch. The broker sees only epochs in the restored
copy: a backup taken before the last restore knows nothing of that restore's
epoch, so nothing checks it. If the clock was set back, fix it, or wait
until it is past the time of the last restore, before starting the broker.

:::caution[Always run the tool]
Step 3 is what tells the broker the directory was put back. Nothing inside
the directory can show that on its own, so a copy started without it, a
rolled-back volume snapshot or a restored VM included, hands out again the
offsets it handed out after the copy was taken. A reader that stored one of
them then reads a different record there.

If the tool stops part way, it leaves `restore-pending` in the directory and
the broker refuses to start until you run the tool again. Deleting
`storage-id` by hand is not the same: it records no restore, and the
broker's shards stay closed.
:::

## Rebuilding one broker's copy

This works today, as long as every shard the broker holds has other healthy
copies.

1. Stop the broker.
2. Replace its whole data directory (`FELIX_DURABLE_STORAGE_DIR`) with an empty
   one, or with a copy from a backup. If you put a copy back, delete
   `<FELIX_DURABLE_STORAGE_DIR>/storage-id` first, or run
   `felix-broker rotate-storage-id --dir /var/lib/felix` with the broker
   stopped, so the directory gets a new storage id.
3. Start the broker.

Each shard's copy on that broker comes back with a new copy id. A member with
a new id has never voted, so it joins its group as a learner and catches up
from the leader, and the group's membership change then removes the old
member. See "Group and member identity" in
[per-shard Raft](https://github.com/GetFelix/felix/blob/main/docs/per-shard-raft.md#group-and-member-identity).
This costs one full copy of each shard the broker holds.

It does not recover a shard that lost its majority, and it does not work if
every copy of a shard is rebuilt this way: for that, restore from a backup point as described above.

## What to keep

Keep taking backup points and copying the leaders' shard directories and
`controlplane_group` as described above, and keep the metadata backups.
`felixctl backup-point` and the
live copies change no data on the cluster, and the Raft restore above is the
way back from them.

## See also

- [Durable storage](https://github.com/GetFelix/felix/blob/main/docs/durable-storage.md#restoring-to-a-backup-point)
  for why a live copy is safe to take and what the cut does to a log.
- [Moving shards by hand](/deployment/moving-shards/) for
  `felixctl placement pause`, which keeps placement quiet while a point
  is taken.
