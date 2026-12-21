---
title: "Metadata Raft"
description: "Control-plane metadata made highly available without an external database, by embedding a Raft group in the control-plane instances."
---

## What it is

Every control-plane instance embeds a Raft node; three instances form a
group. Metadata (tenants, streams, shard assignments, membership, auth
configuration) becomes a Raft-replicated state machine, persisted as a log
and snapshots on each instance's own volume. No external database is needed.
[Control-plane HA](/deployment/control-plane-ha/) covers running it.

The group also records its own identity once, when it forms: a random group
id and the shard engine (always `raft`; `FELIX_SHARD_ENGINE` is retired). The first
record wins and it never changes, so a broker that kept data from one group can
tell when it reaches another. `GET /v1/cluster/identity` returns it.

The failure handling is covered by tests. Three instances under continuous
broker traffic come through rolling restarts, a leader killed with SIGKILL, a
leader frozen past several elections and then thawed, and a member whose
volume is wiped, with zero failed calls, and every acknowledged write
present on every member afterwards. The faults injected are the ones a single
machine can produce; multi-machine fault injection is not covered. The design
record, with the alternatives considered and the problems found while building
it, is
[`docs/metadata-raft-design.md`](https://github.com/GetFelix/felix/blob/main/docs/metadata-raft-design.md).

```mermaid
flowchart LR
    B1[broker] -->|reads: served locally| F1[follower]
    B2[broker] -->|reads: served locally| F2[follower]
    B3[broker] -->|writes: forwarded| L[leader]
    F1 <-->|replication| L
    F2 <-->|replication| L
    L --- D1[(log + snapshots)]
    F1 --- D2[(log + snapshots)]
    F2 --- D3[(log + snapshots)]
```

## Design choices

- The broker contract is frozen. Snapshots, change feeds, heartbeats and
  leases keep their shape. The design lives entirely behind the store
  where the memory/Raft split already lives (its write port), and the same
  contract test suites run against both backends.
- The state machine is the in-memory store. `InMemoryStore` already
  holds all metadata state; Raft puts a command log in front of it.
  Commands are API-shaped (`CreateStream`, `RegisterNode`,
  `BootstrapTenantAuth`), so the log's total ordering closes every check-then-act race.
- Apply is deterministic. Timestamps are stamped at propose time and
  generated values are carried in the command, so three instances applying
  the same log reach byte-identical state. A test asserts exactly that.
- Reads stay local; writes go through the leader. Broker watches are
  pull-based and eventually consistent by contract, so followers serve them.
  The expiry sweep and shard placement run only on the leader, so only one sweep ever runs.
- Leases keep their arithmetic. The Raft leader is the lease grantor; a
  new leader learns every outstanding grant from the log and waits out the
  same safety margin before granting again. Data-plane fencing is
  unchanged: it still rests on the assignment generation.
- Raft is fine here even though stream replication rejected it. The
  [replication design](https://github.com/GetFelix/felix/blob/main/docs/replication-design.md)
  rejected Raft for stream payloads because Raft truncates divergent log
  suffixes and the segment store never rewrote records. It now cuts a log
  back to a given offset, which is what a Raft follower needs, and the
  metadata Raft log runs on it.

## What operators would see

| Event | Behaviour |
| --- | --- |
| One instance of three dies | Writes pause for one election timeout; reads keep serving; no broker call fails |
| An instance loses its volume | Rejoins empty and does not vote or stand for election until it has caught up with the group, so an empty log cannot elect a member missing acknowledged writes. It also forgot which terms it promised, so it answers no leader until every other member has reported its term, and then only a leader at or above the highest: a leader the group has replaced cannot commit with it. Until then it counts toward nothing, so with one of three wiped, writes need both others. A member wiped at the same time says so and counts as answered, so two wiped members do not wait on each other. Caught up by snapshot install; no data surgery. Its new data directory has a new incarnation, and before it catches up it has the leader record that incarnation in its slot, so if the old process is still running somewhere every member refuses it |
| Quorum lost | Survivors fail readiness rather than serve writes that cannot commit; brokers keep serving on their catalogs and leases, as during any control-plane outage |

Library: [openraft](https://github.com/databendlabs/openraft), pinned to one
upstream commit past 0.10.1, wrapped behind a seam so its pre-1.0 API churn stays
contained. What members send each other and store is Felix's own format,
not the library's, so an openraft upgrade does not change it. 0.8 changed
it once, with the move off redb: a 0.7 group does not upgrade member by
member ([Upgrades](/deployment/upgrades/#control-plane-metadata-in-08)).

## Configuring it

Three environment variables select the backend, and three more are required
with them: the peer listener,
the cluster id and the peer token. `FELIX_RAFT_INITIAL_CLUSTER_STATE` is
optional and defaults to `existing`.

```
FELIX_RAFT_NODE_ID=1
FELIX_RAFT_DATA_DIR=/var/lib/felix/raft
FELIX_RAFT_PEERS=1=cp-0:8444,2=cp-1:8444,3=cp-2:8444
FELIX_RAFT_BIND_ADDR=0.0.0.0:8444
FELIX_RAFT_CLUSTER_ID=prod-metadata
FELIX_RAFT_TLS_CERT=/etc/felix/raft/tls.crt   # URI SAN felix:principal:raft-member:prod-metadata:1
FELIX_RAFT_TLS_KEY=/etc/felix/raft/tls.key
FELIX_RAFT_TLS_CA=/etc/felix/raft/ca.crt
# Without the three TLS variables, a shared token instead (weaker, see below):
# FELIX_RAFT_PEER_TOKEN=<at least 32 random characters, from a Secret>
FELIX_RAFT_INITIAL_CLUSTER_STATE=new   # first start of the cluster only
```

Every member must carry the same peers map, because initializing two disjoint
member sets creates a split brain. The data directory must also survive
restarts, because that is what makes a restart a rejoin.

The Raft RPCs are served on their own peer listener
(`FELIX_RAFT_BIND_ADDR`), and `FELIX_RAFT_PEERS` names each member's peer
listener, not its API port. Every peer request must name the cluster, or it
is refused before any route runs. Expose the peer port to the other members
only.

Under peer mTLS the certificate is the member's identity. Each member's leaf
certificate carries one URI SAN, `felix:principal:raft-member:<cluster_id>:<member_id>`,
and a vote, append, snapshot or forming record that speaks for another member
is refused with 403. A member exits at startup under a certificate that names
another member or is listed in `FELIX_RAFT_TLS_REVOKED`, and refuses to
connect to a peer serving a revoked certificate or one that names a member
other than the one it dialled. See
[Security](/security/hardening/#raft-member-certificates) for revocation and the
upgrade order.

Without TLS, a member authenticates with the shared `FELIX_RAFT_PEER_TOKEN`
(at least 32 characters, from a Secret). That is an insecure fallback: the
token proves only that the caller is some member, and the member logs a
warning at startup. A member refuses to start with neither TLS nor a token
unless `FELIX_RAFT_INSECURE_PEERS=true`, which is for a throwaway local
group. The `propose` route refuses an `ImportState` command either way, so no
peer can replace the store.

`FELIX_RAFT_CLUSTER_ID` is recorded in the data dir on first start; a member
refuses to start on a data dir from another cluster. Empty members form a
new group only under `FELIX_RAFT_INITIAL_CLUSTER_STATE=new`, and only once
every configured member has answered that it is empty, so start all of them
for the cluster's first start. A member that is down blocks the first start:
it may be the one holding the data. With the default, `existing`, members
that lost their volumes wait for the group instead of quietly starting an
empty control plane, so set `new` for the cluster's first start and nothing
else.

Before a member casts its first vote it has every other member write down
that it set out to form the group. A member that loses its volume in the
cluster's first moments, before any leader has written an entry, is then
recognised by its peers and does not form a second time: it waits for a
leader, catches up and votes again. A member also records, before it
votes, that it has voted; one that finds that record and an empty log lost
its log, and catches up the same way. For that, a first start needs every
member on a release that can take the record. A member on an older release
blocks the first start, and the others log which one it is. A group that
already runs is not affected. The steps are in
[the design doc](https://github.com/GetFelix/felix/blob/main/docs/metadata-raft-design.md#forming-the-group).

Each address in `FELIX_RAFT_PEERS` must reach its own member. A member says
which one it is when it answers, so two addresses that reach the same
member, such as an IP and a DNS name for one pod, block the first start
instead of letting that member answer twice. The members log which id
answered at which address. Once the group runs, every Raft request names
the member it is for, and a member answers only its own.

If a member's machine is lost for good before the group has ever formed,
stop the others and run this on each, naming the absent member's
`FELIX_RAFT_NODE_ID`:

```bash
felix-controlplane raft form-without --data-dir /var/lib/felix/raft \
  --cluster-id prod-metadata --slot 3
```

The next start of each forms the group without that member's answer, once.
The absent member stays in the group, so it runs two of three until a
machine with an empty volume takes its place. Use this only under a cluster
id that no volume has held: it cannot tell whether the absent machine holds
data.

A member that loses its volume catches up before it votes again, and first
asks every other member for its term. If more members lost their volumes
than the group survives (two of three, three of five), the members that
still have a term cannot prove which leaders are safe to follow, and the
wiped member blocks rather than risk losing acknowledged writes. A second
wipe while the first member is still catching up is the usual cause, and it
clears on its own once that member has caught up. If it does not clear in
`FELIX_RAFT_FLOOR_REPORT_AFTER_MS` (default 60 s), the member logs an error,
sets `felix_meta_raft_floor_blocked` to 1, and its readiness check reports
the block and the members it waits on. If those members are lost for good
and a member that kept its volume still leads, accept the loss on each
blocked member, naming every member it waits on (even one that is only
catching up):

```bash
curl --fail-with-body -X POST \
  "http://cp-0:9095/internal/bootstrap/raft/waive-lost" \
  -H "X-Felix-Operator-Token: $OPERATOR_TOKEN" \
  -H "content-type: application/json" \
  -d '{"members": [2], "reason": "cp-1 volume destroyed"}'
```

This is the bootstrap listener (`FELIX_BOOTSTRAP_ENABLED`,
`FELIX_BOOTSTRAP_BIND_ADDR`, `FELIX_OPERATOR_TOKEN_SHA256`), not the peer port. Send
it to each blocked member, and use `https://` with the client certificate
if you set `FELIX_BOOTSTRAP_TLS_*`. The member logs the waiver with its
reason and goes on. Writes that only the lost members held may be gone. If
snapshots of the lost volumes hold them, [restore the group from
snapshots](#restoring-beyond-quorum-loss) instead of sending the waiver.
The waiver is refused (409, with the reason) before the block is reported or if it misses a
member, and a restart of the blocked member drops it. A waiver does not
let a member vote, so if no member that kept its volume leads (the leader
was one of the lost ones), no waiver helps: restore the group from snapshots. The steps are in
[the design doc](https://github.com/GetFelix/felix/blob/main/docs/metadata-raft-design.md#past-the-failure-tolerance).

Upgrading an existing Raft group to a release with the peer listener is not
a rolling change: old members send unauthenticated RPCs to the API port, and
new ones only answer authenticated ones on the peer port. Restart every
member together (set `FELIX_RAFT_CLUSTER_ID` to any stable name; existing
data dirs adopt it). Metadata writes pause for the restart; brokers keep
serving. A release that adds a Raft command has its own rule, in
[the design doc](https://github.com/GetFelix/felix/blob/main/docs/metadata-raft-design.md#upgrading). Writes that reach
a follower are forwarded to the leader invisibly; the expiry sweep and shard
placement run only on the leader, confirmed by a linearizable check each
tick. A proposal that cannot commit (no leader, quorum lost) fails after a
bounded deadline (default 10s) instead of hanging, and the API answers it
`503` with code `unavailable`. The write
may still have committed after the deadline, so a retried create can answer
`409`.

Timings are tunable when the defaults (150ms heartbeat, 600 to 1200ms election
window, snapshot every 500 entries) don't fit: `FELIX_RAFT_HEARTBEAT_MS`,
`FELIX_RAFT_ELECTION_TIMEOUT_MIN_MS` / `_MAX_MS`,
`FELIX_RAFT_SNAPSHOT_LOGS_SINCE_LAST`, `FELIX_RAFT_LOGS_KEPT_BEHIND_SNAPSHOT`,
`FELIX_RAFT_WRITE_TIMEOUT_MS`. An election window at or below the heartbeat
is refused at startup, because it would elect against healthy leaders.

### Probes under raft

`/v1/system/ready` answers from consensus state, all read locally (a probe
never costs a consensus round trip): the member knows a leader, its applied
state trails its own log by no more than a bound, and, when it *is* the
leader, a quorum has acknowledged it within the last 5s. That last check
takes a partitioned, quorumless leader out of rotation before it serves
stale reads, and a test covers it. A member restarted after a crash also
stays out of rotation, and answers reads with 503, until a leader has
committed the entries at the end of its log. It saves its committed index at
most once a second, so it may have applied and served past what it saved.
Waiting means its reads never show an older state than before the crash.
A member removed from the group while it was down never gets that commit,
so it stays unready until it is added back or wiped. `/v1/system/live` stays
process-local, exactly as before: losing quorum is not fixed by a restart.
The probe settings on [Control-plane HA](/deployment/control-plane-ha/)
(intervals, thresholds) carry over unchanged.

Consensus position ships as metrics: `felix_meta_raft_term`,
`_is_leader`, `_leader_known`, `_last_log_index`, `_last_applied_index`,
`_snapshot_index` (gauges), plus `felix_meta_raft_forwarded_proposals_total`
(informational: the LB is handing writes to followers) and
`felix_meta_raft_write_timeouts_total`, the counter to alert on, because it
means no leader or no quorum. `felix_meta_raft_peer_rejected_total{reason}`
counts peer requests refused for the wrong cluster id or token, or because
they were meant for another member (`reason="target"`), which means two
addresses in `FELIX_RAFT_PEERS` reach the same member.
`felix_meta_raft_peer_token_accepted_total{token}` says which token accepted
requests carried, which tells you when a [peer token
rotation](/security/hardening/#rotating-the-raft-peer-token) can drop the old one.
`felix_meta_raft_deduplicated_proposals_total` counts retried writes answered
from the first attempt's result. `felix_meta_raft_unsupported_commands_total`
counts committed commands this build could not apply, which in a mixed-version
group means this member has fallen behind the leader; the upgrade runbook
watches it. `felix_meta_raft_member_below_floor{member}`, on the leader, is 1
while it holds a member back because that member reported a build below the
metadata version the group already uses, or lost its log and has not
reported since; upgrade that member. The leader holds only on that
evidence, read from levels it refreshes in the background, so a member it
cannot reach or has not asked yet is fed as usual. One exception is short:
a member that conflicts before accepting anything after a leader or
membership change is held until a probe of it alone settles it, at most
200 ms, or about a second more if it is slow to answer, released if it
answers at the group's version or does not answer. A held member that is
behind gets no heartbeats either, so it may call elections; the others refuse
them while they hear from the leader, but after a long hold the member's
first answer can cost one extra election. The gauge returns to 0 when the member leaves
the group or this member stops leading.

### Leader deploys pause writes for one election

The control plane does not hand leadership over before a member stops, so a
rolling deploy that restarts the current leader pauses metadata writes
for one election timeout (~1.2s at defaults) while a successor elects
itself. Reads keep
serving, followers restart with no pause, and brokers are unaffected: they
retry heartbeats and keep their catalogs through far longer outages than
this. openraft 0.10, which the control plane now runs, can transfer
leadership, and the seam owns the shutdown path, so adopting it is a
contained change still to come
([#2237](https://github.com/GetFelix/felix/issues/2237)). Until then the
pause is expected behaviour.

### Deploying on Kubernetes

The design needs a StatefulSet with one PVC per member and a headless
service for stable peer names:

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: felix-controlplane
spec:
  serviceName: felix-controlplane      # headless: stable per-pod DNS
  replicas: 3
  template:
    spec:
      containers:
        - name: controlplane
          env:
            - name: POD_NAME
              valueFrom: { fieldRef: { fieldPath: metadata.name } }
            # Ordinal → node id (an initContainer or entrypoint derives
            # FELIX_RAFT_NODE_ID = ordinal + 1 from POD_NAME).
            - name: FELIX_RAFT_DATA_DIR
              value: /var/lib/felix/raft
            - name: FELIX_RAFT_PEERS
              value: "1=felix-controlplane-0.felix-controlplane:8444,2=felix-controlplane-1.felix-controlplane:8444,3=felix-controlplane-2.felix-controlplane:8444"
            - name: FELIX_RAFT_BIND_ADDR
              value: "0.0.0.0:8444"
            - name: FELIX_RAFT_CLUSTER_ID
              value: felix-controlplane
            - name: FELIX_RAFT_PEER_TOKEN
              valueFrom: { secretKeyRef: { name: felix-raft-peer, key: token } }
            # `new` on the cluster's first start only.
            - name: FELIX_RAFT_INITIAL_CLUSTER_STATE
              value: existing
          volumeMounts:
            - name: raft
              mountPath: /var/lib/felix/raft
          readinessProbe:
            httpGet: { path: /v1/system/ready, port: 8443 }
            periodSeconds: 2
          livenessProbe:
            httpGet: { path: /v1/system/live, port: 8443 }
            periodSeconds: 10
  volumeClaimTemplates:
    - metadata: { name: raft }
      spec:
        accessModes: ["ReadWriteOnce"]
        resources: { requests: { storage: 1Gi } }
```

The PVC is what makes a pod restart a rejoin; a member whose volume is lost
rejoins empty and is rebuilt by snapshot install. Keep the
`raft-incarnation` file with the rest of the data directory: it names which
incarnation of the member this volume is, and a member that keeps its Raft
state but loses the file is refused by the others until its volume is wiped.
Nothing else is needed after a wipe: no new certificate, no revocation.
Members start recording incarnations only once every voter runs a release
that has them, so upgrade every member first, and do not downgrade one
after: once an incarnation is recorded, members refuse Raft requests from an
older build. The
[Helm chart](/deployment/kubernetes/) renders exactly this with
`controlplane.storage.backend=raft`, deriving each member's id from its pod
ordinal and the peers map from the replica count. It lets empty members
start with `new` only until a post-install hook has seen the group form and
recorded that in a ConfigMap; every start after that is `existing`.

## Restoring beyond quorum loss

Try these in order.

1. **Bring the members back with their volumes.** The group runs again once a
   majority of them is up. Nothing is lost.
2. **Replace the lost volumes, if a member that kept its volume still leads.**
   Start the others empty. They catch up from the leader, and if they block, the
   `waive-lost` call [above](#configuring-it) lets them go on.
3. **Restore the members from snapshots of their volumes**, taken at the
   storage layer before the loss:
   1. Stop every broker and every control-plane member.
   2. Give each member the snapshot of its own volume, the whole of
      `FELIX_RAFT_DATA_DIR`. You need snapshots for a majority of the members.
      A member without one starts on an empty volume. Do not give one member
      another's snapshot, and do not start one on a volume that survived the
      loss beside restored ones: the group may drop what only that volume holds.
   3. Start every member with `FELIX_RAFT_INITIAL_CLUSTER_STATE=existing`.
      Empty members catch up from the restored ones.
   4. Restore the brokers to a backup point taken no later than the oldest of
      these snapshots, then start them. See
      [Restoring a Raft cluster](/deployment/backup-and-restore/#restoring-a-raft-cluster).

   Whatever was written after the oldest of the snapshots may be gone.
4. **Start over.** With no majority of volumes or snapshots, the metadata is
   gone. Empty every member's volume and start them all with
   `FELIX_RAFT_INITIAL_CLUSTER_STATE=new` and a new `FELIX_RAFT_CLUSTER_ID`, so
   that no old volume can join later. That is a new group on an empty
   catalog, so create the tenants, streams and credentials again. Brokers
   [refuse to start](/deployment/upgrades/#a-recreated-control-plane) on data
   directories from the old group, so give them empty ones.

`felix-controlplane raft form-without` is only for a group that has never
formed: it lets a first start, in step 4 for example, go ahead without a
machine that is not coming back. It restores nothing, and it refuses a volume
that holds Raft state.

There is no way back through an export. `POST /internal/bootstrap/import-state`
takes a state, but no command or route writes one.

A restore rewinds node incarnations and replica reports together, which lets
placement replace a running leader on an old report while it still serves on
its lease. That is why every broker is stopped first. A broker kept running
across a restore to an earlier point also refuses a stream whose restored
incarnation is below the one it holds, since it never moves a name back; run
`felixctl data restore-point` with the matching backup point, or delete and
recreate the stream (see `docs/durable-storage.md`, "Deleting a stream").

## How it is built

`MetadataStateMachine` wraps the same in-memory store the control plane has
always had, fed by a versioned command set with one API-shaped command per
mutation. Heartbeat and expiry carry their timestamps and bootstrap carries
its candidate signing keys, so nothing inside apply reads a clock or
generates a value. The determinism harness applies a
full-coverage command script to two machines and requires byte-identical
snapshots, so change events published in HashMap order, or anything else
that differs between members, fails the test. On a real three-node group, eight
concurrent tenant bootstraps come out with exactly one winner and three
byte-identical replicas, settled by nothing but the order the log assigned.

### The consensus core underneath

`services/felix-controlplane-service/src/raft/` is the whole openraft surface;
no consensus type escapes it. Outside the seam there are exactly two things: a
`RaftHandle` (start, initialize, write, add-learner, promote, snapshot,
status, shutdown) and an `AppStateMachine` trait whose contract is the
determinism rule above.

Consensus state lives in `store/` under `FELIX_RAFT_DATA_DIR`, on the same
storage engine the brokers use, so a Felix node has one set of durability
rules. The Raft log is a segment log that fsyncs before an entry counts as
written; the vote and the committed index sit beside it; the current
snapshot is one file, replaced by a rename; a member file names the cluster
and whether this member's vote is withheld. Votes and entries that are
acknowledged and then lost are how one term elects two leaders, so the store
passes openraft's own storage conformance suite and crash tests at every
write on every test run, just as the node/shard contract suites run against
every metadata backend.

Releases up to 0.7 kept the same state in one [redb](https://github.com/cberner/redb)
file, `raft.redb`. 0.8 cannot read it and refuses to start beside it, so an
existing group does not upgrade in place: see
[Upgrades](/deployment/upgrades/#control-plane-metadata-in-08). Members of
the two kinds serve their peer routes under different prefixes and never
exchange Raft messages. The design is in
[the design document](https://github.com/GetFelix/felix/blob/main/docs/metadata-raft-design.md#moving-to-the-segment-store).

## Why not SWIM gossip

Replacing heartbeat-to-control-plane liveness with SWIM-style gossip
membership was evaluated alongside this design and rejected for now. The
heartbeat is also the lease renewal, so liveness and serving authority
deliberately travel one channel to one authority. The 15 s liveness timeout is the
lease, and a `Leader` shard has to wait it out (plus a 3.75 s margin) before
another broker may lead, so faster detection buys nothing safety uses. The
Raft group elects its leader on its members' word, and the control plane only
routes to the one it reports. And SWIM's constant-load advantage only pays off at
hundreds of nodes, not tens. The full decision, including the asymmetric
reachability gap that peer-reachability reports would cover more cheaply and
the triggers for reopening, is in
[`docs/control-plane.md`](https://github.com/GetFelix/felix/blob/main/docs/control-plane.md#why-liveness-stays-centralized-swim-considered).
