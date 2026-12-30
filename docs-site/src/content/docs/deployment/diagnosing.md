---
title: "Diagnosing a Cluster"
description: "What to look at, in order, when a shard will not serve, a follower falls behind, a subscriber misses records or lags, a client is refused, a broker's disk fills, or a broker will not start."
---

This page is for a live cluster that is misbehaving. [Troubleshooting](/reference/troubleshooting/) covers the failures people hit getting a broker or client running. Sections are organised by what you see. Each one says what to run, in
order, how to read the answer, what usually causes it and what to do. Errors
and log lines are quoted as Felix prints them. For problems getting a broker
or a client set up in the first place, see the
[troubleshooting guide](/reference/troubleshooting/).

## The tools

Three places answer most questions.

`felixctl inspect shard` asks the brokers that hold a shard for their own view
of it: whether the leader serves and why not, its lease, the tail and commit
mark, and each follower's position. On a Raft shard the leader reports each follower as `shipping` once it has answered
lately, else `stalled`, and leaves `NEXT OFFSET` and `LAG` empty: its group
counts log entries, not stream offsets. Each follower's own tail is still shown.
`felixctl inspect subs` asks each broker for the subscriptions it serves: each
one's queue, the records it has dropped, and how far behind the tail it is.
Both go over the authenticated client listener and need a broker token allowed
`node.view` on `cluster:*`. See [felixctl](/getting-started/felixctl/#inspecting-a-cluster).

The broker's metrics listener (`FELIX_BROKER_METRICS_BIND`, port `8080` in the
chart) serves `/metrics` and `/backup/offsets`. It has no
authentication, so it carries counts and listings and nothing that changes
anything. Keep it on an internal network.

The control plane says what placement intends: `felixctl shard ls` for the
stored assignments, and `felixctl placement plan` for what the next
placement pass would do with each shard and why it is waiting.

`felixctl data inspect segments` reads a broker's data directory from disk,
without starting a broker: every shard's segments, whether their records and indexes
verify, and what startup would do with each shard. It is the tool for a broker
that will not start. `felixctl data inspect records` then decodes the records
around one offset of one shard (for both Raft `.frames` logs and older `.log`
segments), so you can see what sits at the position `inspect segments` named.
Both are read-only.

More `felixctl inspect` commands are coming
([#1077](https://github.com/GetFelix/felix/issues/1077)): `inspect conns` for
connections, `inspect decisions` for the control plane's placement decisions,
and `inspect record` for which replicas hold one offset.

## A shard is not serving, or refuses writes

**What you see.** Publishes to one shard fail with `shard_unavailable`, while
other shards of the same stream work. The error's `detail.reason` is one of:

| `reason` | Message |
| --- | --- |
| `not_assigned` | `shard is not assigned to any broker` |
| `owner_unavailable` | `shard owner is unavailable: ...` |
| `not_ready` | `this broker is still opening the shard` |
| `moving` | `shard is moving to another broker` |
| `stale` | `routing view is behind: have generation N, caller has M` |
| `fenced` | `lease lapsed: this broker may no longer lead the shard, so it commits no writes until the lease is renewed` |

`shard_unavailable` is retryable: nothing was applied. A client that retries
rides out a move or a short failover. Look further when it does not clear.

**What to run.** Inspect the shard, naming the shard the errors are for:

```bash
felixctl inspect shard orders --shard 3
```

**How to read it.** The `leader` line is the leader's own answer. On a durable
shard that is its Raft group's account: the member that leads serves, and any
other member answers `not_assigned_here` with `<broker> leads it at term N`, or
`no leader is known at term N` when the group has none (see
[A shard has no leader](#a-shard-has-no-leader)).

An in-memory stream shard has one owner that the control plane places, and
serves only while the owner's lease holds. When it does not serve, the line
gives one of these reasons:

| Reason | What it means | What to do |
| --- | --- | --- |
| `opening` | The routes name this broker the leader and no group runs the shard here yet. Clients get `not_ready`. | Wait. A large active segment takes a while to scan. If it does not finish, read the broker's log for the shard. |
| `not_assigned_here` | This broker does not lead the shard. | The detail names the leader. Inspect that broker. |

If the leader line reads `unreachable`, felixctl could not reach the leader at
the address the cluster advertises for it. Each replica's own phase and tail is
still shown. A durable shard's group elects another leader once the old one
stops answering. An in-memory shard answers `owner_unavailable` until the
control plane marks its owner down and places the shard again.

## A shard has no leader

**What you see.** Writes to one durable shard fail for longer than an
election, and `felixctl inspect shard` reports `no leader is known` on every
member it reaches.

**How to read it.** A Raft group elects only with a majority of its voters.
A copy whose disk was lost, that was restored from a backup, or whose machine
lost power under `periodic` or `none` fsync comes back under a new copy id,
with no vote, and rejoins as a new member. One such copy at a time is safe.
Two of three at once leave the group with one voter, and it cannot elect.
Some acknowledged records may be gone with them
([`docs/per-shard-raft.md`](https://github.com/GetFelix/felix/blob/main/docs/per-shard-raft.md),
"Re-forming a group").

A replication factor 1 shard whose copy a power loss rotated re-forms itself
once the cluster has finalized
[`raft_alone_reform`](/deployment/upgrades/#raft_alone_reform), as a new
cluster does. Any other shard waits for an operator.

**What to do.** Bring the lost brokers back with their disks if you can. If
they are gone for good, plan a re-form from the copies that survive, read the
plan, and apply it:

```bash
felixctl raft reform plan
felixctl raft reform apply <plan-id>
```

A shard whose plan may lose acknowledged records is skipped unless you accept
the loss for it. When every copy of a shard is gone,
[`felixctl placement abandon`](/deployment/moving-shards/#abandoning-a-shards-log)
gives up its log. It is refused until every broker placed in the group is
declared dead, and every record the group held is lost. See
[`felixctl raft`](/reference/felixctl/#felixctl-raft).

## A shard has lost its majority

**What you see.** `felix_shards_without_majority` is above zero on the control
plane (the `FelixShardsWithoutMajority` alert), and the control-plane log says
`durable shards have no majority of their voters on serving brokers`. Writes to
those shards fail. `felix_shards_unplaceable` stays at zero, because placement
keeps the shards on the brokers that hold their records.

**What to run.**

```bash
felixctl node ls
felixctl placement replication
```

**How to read it.** The log line names the shards. `placement replication`
lists, under `UNAVAILABLE`, the brokers each one is missing. More than half of
a shard's voters must be on serving brokers. A voter that came back on an empty
disk does not count: it has a new copy id and no vote.

The control plane goes by which brokers are serving, so it does not see a
group whose brokers are all up and cannot elect, for example because they
cannot reach each other.

**What to do.** Bring the brokers back with their disks. The shards serve again
once a majority is up. If the brokers are gone for good, re-form the groups
from the copies that survive, as under
[A shard has no leader](#a-shard-has-no-leader).

## A shard cannot be placed

**What you see.** The control plane's `felix_shards_unplaceable` gauge is above
zero (the `FelixShardsUnplaceable` alert).

**What to run.**

```bash
felixctl placement plan
```

**How to read it.** `plan` lists each such shard as `unplaceable` with the
reason:

- `no live node is available to lead this shard`
- `every live node is at its max_shards capacity`
- `no live node is in region <region> or in a region bridged from it`
- `every live node this shard may use has no durable storage and holds only in-memory stream shards`

**What to do.** Start or add brokers, raise `max_shards`, add a broker in the
stream's region, or give brokers durable storage, as the reason says. The
shard is placed on the next pass after that.

## A follower is lagging or stopped

**What you see.** On a broker, `felix_broker_raft_shards_stopped_on_storage_error`
is above zero (the `FelixRaftShardStopped` alert), or `felix_shards_under_replicated`
is on the control plane.

**What to run.**

```bash
curl -s http://broker-a:8080/metrics | grep felix_broker_raft_shards_stopped
felixctl inspect shard orders --shard 3
```

```
REPLICA   ROLE      NEXT OFFSET  LAG  FENCE  STATE
broker-a  leader    -            -    -      active
broker-b  follower  -            -    -      shipping
broker-c  learner   -            -    -      stalled
```

**How to read it.** The leader lists each other member of the group. `NEXT OFFSET`
and `LAG` stay empty: a Raft group counts log entries, not stream offsets.
`STATE` is the leader's view of the member:

| State | Meaning |
| --- | --- |
| `shipping` | The member answered the leader and is moving. |
| `stalled` | The leader has not heard from it, or has not seen it match yet. A new member starts here until its first answer. |

`ROLE` is `follower` for a voter and `learner` for a member still being added,
as in a move. A member that falls behind a log the leader has trimmed is sent
the leader's snapshot, so it is not left out and needs no rebuild.

Run `felixctl inspect shard` on the member's own broker to see a copy that
stopped. Its role is `none`, and the detail carries the term and the storage
error. `felix_broker_raft_shards_stopped_on_storage_error` counts those copies
and clears once the copy has heard a leader again. `felix_broker_raft_membership_stuck`
counts groups whose leader cannot get a membership step through.

**What to do.** For a `stalled` member, check that its broker is up and the
peer port is reachable. For a stopped copy, check the disk: the broker reopens
the copy under a new copy id once it takes writes. If it stays stopped with no
other copy to catch up from, the shard needs a re-form. See
[Replication has stopped for a replica](/reference/troubleshooting/#replication-has-stopped-for-a-replica).
Placement replaces a copy that stays missing past `FELIX_SHARD_RESTORE_AFTER_MS`.

## Quorum writes time out

**What you see.** Publishes to a `Quorum` stream fail with `quorum_timeout`:

```
the batch did not reach a majority within 5s
```

Felix does not refuse a `Quorum` publish up front when it cannot reach a
majority. The leader writes it, ships it, and waits up to
`FELIX_PUBLISH_QUORUM_TIMEOUT_MS` (default `5000`) for a majority to hold it.
The retry class is `outcome_unknown`: the record may be on the leader and may yet
reach a majority, so a retry can write it twice unless the producer is
idempotent. `leadership_lost` is the same outcome when the leader changed
during the wait.

**What to run.**

```bash
felixctl inspect shard orders --shard 0
```

**How to read it.** With three replicas a majority is the leader and one
follower. If both followers are `stalled`, or listed as
`unreachable`, no majority can form, and every `Quorum` write to the shard
times out. A `committed` mark well below `tail` that does not move is the same
thing seen from the mark.

**What to do.** Restore a majority: start the followers' brokers or fix the
peer network between them. Placement restores a follower whose broker has been
gone for `FELIX_SHARD_RESTORE_AFTER_MS` by copying the shard to another broker.

## A subscriber misses records

**What you see.** A subscriber on a durable stream sees offsets jump, or ends
with `subscription fell behind; records from offset N were dropped`. On an
in-memory stream there are no offsets, so records are simply missing.

**What to run.** Find the subscriptions that have dropped records:

```bash
felixctl inspect subs orders --dropping
```

```
NODE      STREAM/SHARD           SUB  CONNECTION          PRINCIPAL  POLICY    QUEUE    DROPPED  POSITION  TAIL     BEHIND
broker-a  acme/default/orders/0  4    17 10.0.4.12:50122  p:billing  drop_new  512/512  3812     1040000   1048576  8576
```

Then confirm the gap from the subscriber's side, reading the shard from just
before where it went missing:

```bash
felixctl sub orders --shard 0 --from 1039000 --format offsets
```

Each line is `shard`, `offset` and payload, tab-separated. A gap in the offsets
your application saw is records this subscriber did not get.

**How to read it.** Each subscriber has its own bounded queue on the broker
that serves its shard, and the stream's overflow policy decides what a full one
costs. `QUEUE` is the queue's depth and capacity, counted in batches, and
`DROPPED` is the records lost from it since the subscription started. With
`drop_new`, the default, a publish that finds the queue full drops that batch
for this subscriber only, so a slow subscriber never slows a publisher.
`drop_old` is accepted and behaves as `drop_new`. `CONNECTION` and `PRINCIPAL`
say which client it is: the broker's connection id, the client's address and
the token's `sub`.

`DROPPED` matches the gap: a subscriber that has dropped 3812 records is
missing exactly 3812 offsets. A client that offered
`FEATURE_SUBSCRIPTION_LAGGED` has its subscription ended at the first drop, with
`subscription_lagged` naming where to resume; any other client sees only the
jump. `felix_sub_queue_dropped_total` on the broker's `/metrics` counts the same
drops across every subscriber, without saying whose they were.

**Likely causes.**

- The application handles records more slowly than they arrive. The queue
  stays full (`512/512`) and `DROPPED` keeps climbing.
- A burst is larger than the queue. The queue is empty again now and `DROPPED`
  no longer moves.
- The client is on a slow or lossy network: QUIC flow control holds the writes
  back and the queue fills behind them.
- The records are large. The queue drops once its batches hold
  `FELIX_SUB_QUEUE_MAX_BYTES` (128 MiB by default), however few of them there
  are, so `QUEUE` can show room, even `0`, while `DROPPED` climbs.
  `felix_sub_queue_byte_dropped_total` says so. A subscription whose frames
  are not being written also stops taking from its queue once its share of
  `FELIX_SUB_EGRESS_MAX_BYTES` is full; `felix_sub_egress_bytes` shows what
  the writer lanes hold.

**What to do.** Make the subscriber keep up, or give it a larger queue with
`queue_capacity` on `subscribe` (up to `FELIX_SUBSCRIBER_QUEUE_CAPACITY_MAX`),
then resubscribe from the offset the gap starts at. A subscriber that must not
miss anything should read through a consumer group or `stream_read` instead.
`FELIX_SUB_QUEUE_POLICY=block` makes the broker wait for room instead of
dropping, but then every publisher of the shard waits for the slowest
subscriber.

## A subscriber falls behind

**What you see.** Records arrive late, and the delay grows. Nothing is
reported as dropped yet.

**What to run.**

```bash
felixctl inspect subs orders --shard 0
```

```
NODE      STREAM/SHARD           SUB  CONNECTION          PRINCIPAL  POLICY    QUEUE    DROPPED  POSITION  TAIL     BEHIND
broker-a  acme/default/orders/0  4    17 10.0.4.12:50122  p:billing  drop_new  498/512  0        1040000   1048576  8576
broker-a  acme/default/orders/0  5    18 10.0.4.31:41870  p:audit    drop_new  0/512    0        1048576   1048576  0
```

Run it a few times and watch `QUEUE` and `BEHIND`.

**How to read it.** `POSITION` is one past the last offset the broker has taken
from the subscriber's queue to write to the client. `TAIL` is the shard's next
offset, and `BEHIND` the difference. A subscriber that keeps up has a queue
near `0` and `BEHIND` near `0`, like subscriber 5 above. Subscriber 4's queue is
almost full: unless it catches up, the next batches are dropped and it moves
to [the section above](#a-subscriber-misses-records).

`POSITION` is `-` on an in-memory stream, which has no offsets, and for a new
subscription until its first live batch. A subscription that started from an
offset is caught up from disk first, and that history does not count here.

With `--json` each broker prints one line with `node_id`, `subscriptions` and
`next_cursor`, and every subscription carries `behind` when it has a position:

```bash
felixctl inspect subs --json | jq -c '.subscriptions[] | select(.behind > 10000)'
```

**Likely causes.** The same as for drops, earlier: a slow consumer, a burst,
or a slow network. One subscriber behind while others on the same shard keep
up points at that client. Every subscriber of the shard behind together points
at the broker or its network.

**What to do.** Speed up or scale out the consumer, for instance by splitting
the work over a consumer group. If every subscriber of a broker falls behind
together, look at that broker's CPU and network before the clients.

## A client is refused with `forbidden`

**What you see.** An `error` with code `forbidden` and the message `forbidden`
or `tenant mismatch`. The retry class is `fatal`: the same token will be
refused again.

**How to read it.** `tenant mismatch` means the request names a tenant other
than the one the token was minted for. `forbidden` means the token lacks the
action on that object. What each request needs:

| Request | Grant |
| --- | --- |
| Publish | `stream.publish` on `stream:{tenant}/{ns}/{stream}` |
| Subscribe, read, `offset_for_time` | `stream.subscribe` on the stream |
| Cache get, watch | `cache.read` on the cache or the key |
| Cache put, delete, counters | `cache.write` on the cache or the key |
| Consumer group poll, ack, nack | `group.consume`, or `stream.subscribe` |
| Group seek, delete, redrive, discard | `group.manage`, or `stream.manage` |
| `shard_inspect`, `subscriptions_list` (`felixctl inspect`) | `node.view` on `cluster:*` |

`felixctl inspect` refused with `shard_inspect needs node.view:cluster:*` (or
`subscriptions_list needs ...`) needs
a token with exactly that grant. A wildcard such as `node.view:*` does not
count, and no tenant admin can grant it.

**What to do.** Mint a token with the grant, or fix the tenant the client
authenticates under. See [Authentication and RBAC](/security/authentication/).

## A tenant's shards do not open and the log names the root key

**What you see.** Publishes and reads of one tenant are refused with
`shard_unavailable`, or its shards run one replica short. A broker's log says
`a tenant has an encryption key and this broker has no encryption root key`, and
`felix_tenant_keys_tenants_without_root_key` is above 0 there. Or a new shard is
not placed, or its group does not form, and the reason the control plane gives
names the encryption root key. Other tenants work.

**Why.** The tenant is marked for encryption and this broker cannot encrypt. It
refuses the tenant's shards rather than write them in the clear, and the control
plane gives it no new ones. New shards wait if too few other brokers have the
key. A shard placed before the tenant's first key can still have this broker as
a member; its group runs without that copy. The data on the broker's disk is not
changed.

A broker without the root key also keeps refusing a tenant that was deleted
while the broker was down and made again without a key. The control plane does
place that tenant's shards on it, and their groups do not form.

**What to do.** Set `FELIX_ENCRYPTION_ROOT_KEY_FILE` or
`FELIX_ENCRYPTION_TRANSIT_ADDR` to the cluster's root key, as on the other
brokers, and restart the broker. See
[Environment variables](/reference/environment-variables/#felix_encryption_root_key_file).
For the tenant made again without a key, you can instead delete it and make it
once more while the broker runs.

## A tenant key version will not retire

**What you see.** `DELETE /v1/tenants/{tenant}/encryption-keys/{kid}` answers
`409` with `"retirable": false` and a `blocking` list. Nothing was retired.

**How to read it.** A retire removes the version's sealed private half for
good, so the control plane refuses it until every node not declared dead has
reported, since the version stopped being current, that nothing on its disk
needs it. Read the same list without retiring:

```bash
curl -H "Authorization: Bearer $OPERATOR_TOKEN" \
  http://controlplane:8443/v1/tenants/acme/encryption-keys/$KID/retirement
```

Each entry names a reason, and per node the node id:

| Reason | What it means | What clears it |
| --- | --- | --- |
| `metadata_level` | a control-plane member runs a build before metadata level 68 | upgrade every member |
| `current` | the version is the tenant's current one | rotate first: `POST /v1/tenants/{tenant}/encryption-keys` |
| `no_nodes` | no node is registered, so nothing has been proven | start the brokers |
| `old_build` | the node runs a build that would not keep a retired version it still needs | upgrade the broker |
| `never_reported` | no census from the node's current registration: it has not sent one yet, it is down, it has no encryption root key, or it has no durable storage | set the root key if it has none; if it has no durable storage, give it storage and the root key, or stop it and declare it dead; otherwise wait for the broker to report (it counts at start and every 10 minutes), bring it back, or declare it dead if its disk is gone for good |
| `report_predates_rotation` | the node's census was counted against keys from before the rotation, the tenant's new key does not open there, or the node cannot write its copy of the tenant keys | wait for its next census; if it stays, see `behind` in the broker's `GET /encryption/tenant-keys`, and free disk space if `felix_tenant_keys_copy_unwritten` is 1 there |
| `incomplete` | the node's census could not read every keyring | read `census.incomplete` on the broker's `GET /encryption/tenant-keys` |
| `holds_keyrings` | keyrings on the node are still wrapped to the version | wait for the rewrap pass, which runs after each rotation at 64 keyrings a second; `felix_tenant_keys_rewrap_at_rest_failed_total` and `felix_tenant_keys_rewrap_at_rest_skipped` show what it cannot move |
| `holds_offloaded` | offloaded segments were uploaded under the version | they keep it pinned until their manifest entries go; retention does not remove them yet ([#3983](https://github.com/GetFelix/felix/issues/3983)) |
| `unsure` | offloaded segments of the tenant from before manifests named a version | as for `holds_offloaded` |

A `down` or `left` node blocks like a live one: its disk can come back with
what it held. Declare it dead only once that disk is gone or wiped
(`felixctl node declare-dead`); see [Scaling](/deployment/scaling/).

**What to do.** Clear each reason, check again, then retire. After a retire,
take new backups of broker data directories: a backup from before it holds
keyrings only its own copy of the tenant keys can open. On each broker,
`felix_tenant_keys_retired_still_held` above 0 means a keyring there still
needed the version when it was retired; the broker keeps the version, rewraps
those keyrings and logs each directory, then drops it.

## A broker's disk is filling

**What you see.** A broker's data disk keeps growing (the
`FelixStorageDiskLow` alert), clients get `overloaded` with reason `disk_low`,
writes are refused on a full disk (the `FelixStorageFull` alert), or retention passes fail (the
`FelixRetentionFailing` alert).

**What to run.** On each broker's `/metrics`, and in its data directory:

```bash
curl -s http://broker-a:8080/metrics |
  grep -E 'felix_broker_raft_retention_trims_refused_total|felix_storage_(full|disk)'
du -sh /var/lib/felix/* | sort -h | tail
```

**How to read it.** The biggest directories name the shards that hold the
space. Each stream shard's leader hides what retention drops, and every
member then deletes the segments below it.
`felix_broker_raft_retention_trims_refused_total` counts the leader's passes
that could not do that, and the broker log names the shard and the reason.
`felix_storage_disk_low` is 1 below 5% of the volume or 5 GiB, whichever is
smaller, and below `FELIX_DISK_RESERVE_BYTES` if you set it.
`felix_storage_full_total` counts writes refused on a full disk. Nothing of
them was written.

`disk_low` refusals come only from a reserve you set. Reads, trims and acks
still work, so a tenant can trim its streams to free space. The broker logs the
free space, the reserve and the figure at which it takes new data again.

**Likely causes.**

- The stream has no retention bound, and the broker sets none. Nothing is
  deleted until one of them does.
- The cluster has not finalized
  [`raft_stream_purge`](/deployment/upgrades/#raft_stream_purge). Until then
  retention hides records and frees no disk.
- The stream holds atomic commits, which refuse trims.
- A copy is behind but still answers. The shard's leader keeps its own log
  until that copy has the records. The other members do not wait, and neither
  does the leader for a copy that has stopped answering.

- With a reserve set, free space never gets back to 1.25 times the reserve,
  because retention leaves less than that. Lower the reserve or the retention
  bound, or enlarge the volume.

**What to do.** Set a bound or fix the cause above, and the next pass frees the
space. If the disk is already full, add space first: a member needs room to
write before it can move on. See
[Disk](/deployment/production/#disk) for sizing.

## A broker will not start, or will not open a shard

**What you see.** One of:

- The broker exits at startup with `corruption detected: ...` and, under
  Kubernetes, the pod goes into `CrashLoopBackOff`.
- The broker runs, but `felixctl inspect shard` says the shard is `failed` with
  the open error, and `felix_broker_shard_open_failures_total` rises.
- The broker started and logged `repaired a torn tail in the active segment`,
  and you want to know what was dropped.

For example:

```
corruption detected: record checksum mismatch (expected 0x1c2b9e04, found 0x9d0e71aa) (shard=acme/default/orders/3, segment=1, position=50331712)
```

**What to run.** `felixctl data inspect segments` on the data directory,
wherever it is mounted. It is a subcommand of the broker binary that does not
start a broker: it binds nothing, reads no configuration, and only reads the
directory, so it is safe on the live volume. The verdict depends on three broker
settings, so pass the ones the broker runs with
(`--repair-checksum-tail`, `--index-spacing`, `--verify-all-on-open`).

On Kubernetes, with the chart's layout (the volume at `/var/lib/felix/data`,
the claim `data-<pod>`):

- If the broker container is up (a shard failed, the broker did not), exec
  into it and run the broker binary's subcommand:

  ```bash
  kubectl exec felix-broker-0 -c broker -- felix-broker inspect segments /var/lib/felix/data
  ```

- If it is crash-looping there is nothing to exec into. Run a one-off pod that
  mounts the same claim read-only. A `ReadWriteOnce` claim can be mounted by
  two pods only on the same node, so pin it to the broker's node:

  ```bash
  node=$(kubectl get pod felix-broker-0 -o jsonpath='{.spec.nodeName}')
  kubectl run felix-inspect --rm -it --restart=Never \
    --image=ghcr.io/getfelix/felix-broker:<tag> --overrides='{
      "spec": {
        "nodeName": "'"$node"'",
        "securityContext": {"runAsUser": 65532, "runAsGroup": 65532, "runAsNonRoot": true},
        "containers": [{
          "name": "felix-inspect",
          "image": "ghcr.io/getfelix/felix-broker:<tag>",
          "command": ["felix-broker", "inspect", "segments", "/data"],
          "volumeMounts": [{"name": "data", "mountPath": "/data", "readOnly": true}]
        }],
        "volumes": [{"name": "data", "persistentVolumeClaim": {"claimName": "data-felix-broker-0", "readOnly": true}}]
      }}'
  ```

  `kubectl debug felix-broker-0 --copy-to=felix-broker-0-debug --same-node
  --container=broker -- felix-broker inspect segments /var/lib/felix/data` is
  shorter: it copies the pod with its volumes and runs the inspection in place
  of the broker. The copy mounts the volume read-write, though the inspection
  itself only reads. Delete the copy afterwards.

- Safest in production: take a `VolumeSnapshot` of the claim, restore it to a
  new claim and inspect that, as above, so nothing touches the broker's volume
  at all.

With Docker Compose, stop the restart loop first (`docker compose stop
felix-broker`), find the volume (`docker volume ls`; Compose prefixes it with
the project name, as in `felix_felix-data`) and run the broker image against
it, mounted read-only. The image's entrypoint goes through `tini`, so name the
binary with `--entrypoint`:

```bash
docker run --rm --entrypoint felix-broker -v felix_felix-data:/data:ro \
  ghcr.io/getfelix/felix-broker:<tag> inspect segments /data
```

With Podman it is the same command:

```bash
podman run --rm --entrypoint felix-broker -v felix_felix-data:/data:ro \
  ghcr.io/getfelix/felix-broker:<tag> inspect segments /data
```

A named volume needs no SELinux option. A host directory bind-mounted on an
SELinux host needs one to be readable: use `:ro,z`. `z` relabels the files
(their labels, not their contents) so containers can share them; `Z` would
label them for this one container and lock the broker out of its own data.

On any machine, a copy works as well as the volume: a backup, or a snapshot's
files copied off the node. Run `felixctl data inspect segments ./copy` with the
Linux `felix-broker` binary attached to each release (see
[Installation](/getting-started/installation/)), or the image as above with
the copy mounted. This is the safest of all, and the copy is what you keep for
diagnosis anyway.

**How to read it.**

```
STORE   SHARD                                   SEGMENTS  RECORDS  BYTES      STARTUP
stream  acme_default_orders_0-0d3aed4b998d2798  5         1048576  268697912  clean
stream  acme_default_orders_3-5c1f0e2a9b7d4410  3         271041   136501248  refuse: segment 1 at byte 50331712: record checksum mismatch (expected 0x1c2b9e04, found 0x9d0e71aa)

acme_default_orders_3-5c1f0e2a9b7d4410 (stream)  /data/acme_default_orders_3-5c1f0e2a9b7d4410
  SEGMENT  BASE    NEXT    RECORDS  BYTES      INDEX    RECORDS CHECK
  0        0       262144  262144   67108864   matches  ok
  1        262144  -       -        67108864   matches  damaged at byte 50331712: record checksum mismatch (expected 0x1c2b9e04, found 0x9d0e71aa)
  2        393216  402113  8897     2283520    behind   ok
  startup refuses: segment 1 at byte 50331712: record checksum mismatch (expected 0x1c2b9e04, found 0x9d0e71aa)
```

One line per shard, for every store: streams directly under the data
directory, then `caches/`, `groups/`, `dead-letters/` and `counters/`. The
broker writes nothing to `groups/` or `dead-letters/`; they are listed so a
data directory an earlier release wrote can be inspected. A shard
directory is named from its key plus a hash, so `SHARD` is that name; give
`TENANT/NAMESPACE/NAME/SHARD` (and `--kind` for a store other than streams) to
look at one. Shards with findings, a shard you name, and with `--segments`
every shard, also get their segments listed. `RECORDS CHECK` comes from reading
every record, which startup does not do for sealed segments: `torn tail` is
damage in the shape an unfinished write leaves at the end of a file, `damaged`
is anything else, and the segment's `NEXT` and `RECORDS` are then unknown.
On a shard this release wrote, which is a Raft log in `.frames` files,
`SEGMENT` is the index of the segment's first Raft entry, and an entry can
hold many records or none.
`INDEX` compares the index file with one rebuilt from the segment: `matches`,
`behind` (normal for the active segment), `missing` or `stale`. `--json` prints
one line per shard with `startup`, `actions` (the writes startup would make)
and `segments`.

`STARTUP` is the verdict the broker's startup recovery reaches, from the same
code: it plans what it will do before it writes anything, and `inspect` runs
only the plan. The exit status says the same for scripts: 0 clean, 6 repair,
7 refuse or damaged records, and 1 when a shard's directory could not be read or
its files are sealed.

- `clean`: the shard opens as it is. A missing or stale index does not change
  this; startup rebuilds indexes from their segments.
- `repair: ...`: startup cuts or removes something no client was ever told was
  stored, and starts. The usual case is a torn tail: a crash in the middle of
  an append leaves a partial record at the end of the newest segment, and
  startup cuts it. Others are a segment left by a rollover that was interrupted,
  or a retired segment whose seal a power loss interrupted. A broker that does
  this logs it, and the shard's data up to the cut is intact.
- `refuse: segment S at byte P: ...`: damage in bytes that may hold
  acknowledged records. Startup will not cut them, because that would silently
  drop records a client was told are stored.
- `refuse: segment S at byte 0: entries M to N are missing...`: every record
  there is sound, but the snapshot and the log do not meet, so the shard cannot rebuild its
  state. A segment file was lost, or the directory is a copy made while the
  broker was purging its log. Copy it again.
- `(records fail their checksum, see below)`: startup would open the shard, but
  a record in a sealed segment does not verify. Startup only checks a sealed
  segment from its last index entry on; reads of the damaged records fail
  instead. `--verify-all-on-open` shows what the broker would do with
  `FELIX_DURABLE_VERIFY_ALL_ON_OPEN=true`, which checks everything at startup.

- `not checked: ...`: a file could not be read, or the directory holds no log
  this build knows. Nothing is known of the shard, so do not read it as clean.
  A broker refuses a Raft copy whose small files, such as `raft-purged`, do not
  decode.
- `(sealed: contents not checked without the key)`: the shard is encrypted, and
  this tool takes no key. It checks the order of the entries and the checksum
  over the stored bytes of each one, so rot in the log shows as damage. It
  cannot check that the contents open, or look inside a sealed `raft-snapshot`
  or `raft-floor`; the listing names each such file. A shard with no other
  finding reads `stored bytes ok`, not `clean`.
- `repair: move the copy aside, which a storage error poisoned...`: the copy
  failed a write or a flush earlier. The broker opens empty under a new copy id
  and catches up from the group.

A checksum failure on the very last record of the newest segment counts as
damage, not a torn tail, unless `FELIX_DURABLE_REPAIR_CHECKSUM_TAIL` is `true`.
The header verified, so the record is complete and may have been acknowledged.
That setting is defensible with `FsyncMode::None` and not with `OnCommit`.

**Looking at the records around the damage.**
`felixctl data inspect records` reads both Raft `.frames` segments and older
`.log` segments. `inspect segments` says where a segment stops verifying, as a
segment and a byte. `felixctl data inspect records` decodes the records near an
offset of one shard, so you can see which records are readable, what they hold,
and where the first bad one sits (for sealed `.frames` segments without the
tenant key, it verifies frame headers and ciphertext checksums and marks the
sealed offsets explicitly). Reach the data directory the same ways as above, and
give it the directory, the shard as `TENANT/NAMESPACE/NAME/SHARD`, and either an
offset to look at or `--damage`,
which reads the shard from its start and centres the window on the first record
that fails:

```bash
felixctl data inspect records /var/lib/felix/data acme/default/orders/3 --damage --around 3
```

```
   OFFSET  TIME                         KIND   PAYLOAD BYTES  SEGMENT  BYTE  CHECKSUM
   57      2026-11-02T10:40:10.303560Z  plain  64             1        1228  ok
   58      2026-11-02T10:40:10.303567Z  plain  64             1        1320  ok
   59      2026-11-02T10:40:10.303576Z  plain  64             1        1412  ok
*  60      -                            -      -              1        1504  FAIL: record checksum mismatch (expected 0x327fca07, found 0xae7bc095)
```

The failing row is in the segment and at the byte `inspect segments` printed
(`segment 1 at byte 1504`), and it names the offset the record should have. The
notes below the table (on stderr) say that startup would refuse the shard and
repeat where the read stopped. Once you know the offset, `--offset 60` looks
at the same place without reading the whole shard first. On a shard where every
record verifies, `--damage` prints nothing on stdout, says "every record in the
shard verifies" on stderr, and exits 0.

The command seeks with the segment's sparse index and then decodes forward, up
to `--around` records on each side (10 by default, at most 1000, or at most 100
with `--payload`). Each row is one record: its offset, the time the record
carries, its kind, its payload size in bytes, and where it sits on disk. The
kind is `plain` for an ordinary record, or `producer-batch-start`,
`producer-batch-continue`, `generation-start`, `commit` or `trim (floor N)`. The
row for the offset you asked for is starred. The payload is not shown unless
you add `--payload`, which prints each as a hex dump with text beside it, cut at
64 KiB. `--json` prints one line per record, with `payload_hex` and
`payload_utf8` fields under `--payload`. It also has `headers_bytes`, the size
of the record's key and headers block, or `null` when it has none; the table
does not show it. Add `--kind` and `--incarnation` for a shard that is not a
stream, or not at incarnation 0, as for `inspect segments`.

A record that fails to verify ends the read, with the rows before it kept.
Whether it is a torn tail or damage is startup's verdict, so it agrees with
`inspect segments`: pass the same `--repair-checksum-tail`, `--index-spacing`
and `--verify-all-on-open`. Segments startup would remove, such as the empty
leftovers of an interrupted rollover, are not read. Records before the window
are only walked by their headers. A read that starts after a record whose
payload failed its checksum therefore gets past it, but a record whose header
is damaged stops any read that has to cross it, because the header says how far
to step to the next record.

The exit status is 0 when the offset was read, 7 when a record in the range is
damaged or an offset inside the log has no record, 6 when the read ended at a
torn tail startup would cut, 5 when the offset is below the oldest segment on
disk or past the end of the log (the message says where the log starts and
ends) or the shard is not there, 2 for bad arguments and 1 for an I/O error.
The status describes the range you asked for. When startup would refuse or
repair the shard somewhere else, a note says so, and the status stays 0 if the
range itself reads cleanly; `inspect segments` has the whole verdict.

`inspect records` never writes. It opens every file read-only, creates no
directory, and does not rebuild an index on disk or cut a torn tail. It does not
trust an index file either: the record an index entry points at is checked
before it is used, so a missing or stale one only makes the read slower (the
active segment's index is often short, and a seek into it walks from the last
entry it has). It is safe to run on the live volume. Next to a running broker,
the last record of the active segment can be an append that has not finished.
It shows as a torn tail, which is why the message says so, and retention can
delete a segment while the command reads. It reads again once, and if the file
is still gone it says so and asks you to run it again. Run it again, or on a copy, before reading much into it.

**Likely causes.**

- `repair`, a torn tail: the broker or its node stopped in the middle of an
  append: a crash, an OOM kill, a power loss. Expected; nothing to do.
- `refuse` or damaged records: the storage under the volume returned different
  bytes than were written (a failing disk, a volume restored from an
  inconsistent snapshot), or something other than the broker wrote into the
  data directory.
- `refuse` with `offset out of order` at byte 0: a segment file is missing
  from the middle of the chain, usually deleted by hand or lost in a partial
  copy.

**What to do.** For `repair`, start the broker; it makes exactly the repair
shown. For `refuse` or damaged records, keep the directory as it is for
diagnosis. Do not delete or cut segments by hand. Restore the shard from a
replica or a backup point; see
[Backup and restore](/deployment/backup-and-restore/).
[Durable storage](/architecture/durable-storage/) has the recovery rules in
full.
