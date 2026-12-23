---
title: "Adding, draining and removing brokers"
---

How shards move between brokers, what to do to make them move, and what to
watch while they do. Applies to any deployment; the Kubernetes page has the
chart-specific commands.

:::note[Shards on Raft]
Each durable shard is one Raft group. A balance pass names another member of
the set as leader, and the group's leader hands its leadership over. A drain,
an operator move to a broker outside the set, and a broker gone for
`restore_after_millis` swap one member at a time: the leader adds the new copy
as a learner, waits for it to catch up, and changes the voters.

When a shard's leader goes down, the group elects a new one, and placement
names the member it elected once that member reports. While a broker of the
set is down the leader does not hand over, so this keeps the assignment
pointing at the broker that actually serves the shard.

A drain moves a replication factor 1 shard the same way: the new copy votes
before the old one leaves. A lost broker that held the only copy cannot be
replaced, and a removed copy keeps its directory
([#2235](https://github.com/GetFelix/felix/issues/2235)). The gauge
`felix_broker_raft_shards_off_placement` is above zero on a broker while a
group it is in has not reached the set placement names, and drops back to
zero once the swap finishes.
:::

## What moves a shard

Three things, and an operator (see
[Moving shards by hand](/deployment/moving-shards/)):

- **A broker over its share.** Placement counts the shards each live broker
  leads, per stream and in total. The broker leading the most of a stream's
  shards, when that is two or more more than another broker, hands one to the
  broker leading fewest of that stream. Once every stream is even, the same
  rule applies to a broker whose total is more than one off its share,
  picking a shard of a stream the destination leads fewer of. For the
  totals it prefers a stream shard and moves a cache only when no stream
  shard can go, because every client of a cache waits while it moves.
  Moves go one at a time by default, until every stream's leaders are
  within one of even and every total is within one of its share. A broker
  gives leaders only down to its share and takes them only up to it, so
  balance never moves a leader back: each move is a short outage on the
  shard, and a count one off is not. A new
  broker registering is the usual cause: it starts with nothing and takes
  shards from whoever has the most. Balancing waits while the cluster
  recovers: see [Balancing waits during a failover](#balancing-waits-during-a-failover).
- **A draining broker.** `POST /v1/nodes/{id}/drain` marks a broker as
  leaving. Placement moves every shard it leads to brokers that are staying,
  and replaces it as a follower wherever it holds a copy for someone else.
  The broker keeps serving throughout; nothing stops until each shard's
  handoff completes.
- **A lost follower, or a replica set short of its factor.** A follower
  whose broker has been down or gone for `FELIX_SHARD_RESTORE_AFTER_MS` (five
  minutes by default) is replaced by a copy on a live broker. A set that a
  failover left smaller than the replication factor, because too few brokers
  were live, is topped up once a broker is free. Leadership does not move.
  New shards in a cluster that started moments ago wait up to
  `FELIX_PLACEMENT_SETTLE_MS` for enough brokers to register, so a cluster
  started all at once is not left short to begin with.
  See [Restoring the replication factor](/deployment/moving-shards/#restoring-the-replication-factor).
- **A follower sharing a zone.** When brokers register zones
  (`FELIX_NODE_ZONE`), a follower in the same zone as another copy of its
  shard is replaced by one in a zone the shard lacks, once a broker there has
  room. This is what spreads shards placed before a zone had brokers.

Moves respect zones. A drain goes where the shard keeps the most zones, a
rebalance only where it loses none, and the copies kept when a member is
swapped are the ones in zones the shard would otherwise lose. With no zones registered
none of this changes anything. An operator's move is never refused on zone
grounds; it reports the zones before and after instead (see
[Moving shards](/deployment/moving-shards/)).

A durable shard is never reassigned outright, because a broker that has not
seen the log would serve it empty. Each one is a Raft group, and placement
changes it in one of two ways:

- **Another member leads.** Placement names another member of the group, and
  the leader hands its leadership over once that member is caught up and every
  voter answers. Publishes during the hand-over are refused as retryable and
  nothing of them is written, so clients send them again.
- **A copy moves to a broker outside the group.** Placement swaps one member
  for that broker. The leader adds the new copy as a learner, waits for it to
  catch up, and only then changes the voters, so the group never has fewer
  voters than before. When the leader's own seat moves, it hands its
  leadership on first.

Every step is written to the control plane's store, so a control-plane restart
or leader change carries on where it was. A leader that dies mid-move is an
ordinary failover: the group elects another member. See
[Moving shards](/deployment/moving-shards/) and, for the details,
[`docs/control-plane.md`](https://github.com/GetFelix/felix/blob/main/docs/control-plane.md),
"Raft shards".

An in-memory stream shard has no log to copy. Its owner releases it, and the
control plane names the new owner once the old one reports on a heartbeat that
it closed the shard.

### Balancing waits during a failover

While a broker is down or has left, and was last heard from within
`FELIX_SHARD_RESTORE_AFTER_MS` (five minutes when that is `0`), placement
starts no moves for balance. Everything that repairs the cluster goes on:
the dead broker's shards elect new leaders, lost copies are replaced, and
drains and an operator's moves proceed. Moving leaders for balance while the
brokers left are busy taking over the dead broker's shards would only add
hand-overs to a cluster that is already slow. `GET /v1/placement/plan` and
`placement plan` show the held shards as waiting for the recovery. A broker that
never comes back holds balancing for at most that window.

## Adding a broker

Start it with a new `FELIX_NODE_ID` and the same control-plane URL and
credential the others use, and `FELIX_NODE_ZONE` if the cluster uses zones. Once it registers it is a placement target, and
the rebalance above starts on the next placement pass
(`FELIX_SHARD_RECONCILE_INTERVAL_MS`, 5 s by default).

Nothing else is required. A cluster that came up unevenly, say with every
shard on the first broker to register, corrects itself the same way. If
another broker went down or left within the last `FELIX_SHARD_RESTORE_AFTER_MS`,
the new one waits for that window to pass before it is given shards; see
[Balancing waits during a failover](#balancing-waits-during-a-failover).

## Draining a broker

With an operator token carrying `node.manage` on `cluster:*`:

```bash
curl -X POST -H "Authorization: Bearer $OPERATOR_TOKEN" \
  http://controlplane:8443/v1/nodes/broker-2/drain
```

Then wait until placement names it as no shard's leader:

```bash
curl -s -H "Authorization: Bearer $OPERATOR_TOKEN" \
  "http://controlplane:8443/v1/shard-assignments?leader=broker-2"
# {"items":[]} when it is done
```

That is enough before a restart. Before you remove the broker for good, wait
for the checks under [Removing a broker](#removing-a-broker): placement can
stop naming a broker before the copy that replaces its own can vote.

A broker also drains itself when it is told to stop: on SIGTERM it asks for
this drain and keeps serving until it leads nothing, for up to
`FELIX_SHUTDOWN_HANDOFF_TIMEOUT_MS` (see
[Handing shards off](/deployment/graceful-shutdown/#handing-shards-off)).
That is what makes a rolling restart a series of moves. Whatever it still
leads when that runs out fails over to caught-up replicas, and a shard with
no replica waits for the broker to come back. A `Leader` stream can lose
records in that failover; see
[Handing shards off](/deployment/graceful-shutdown/#handing-shards-off).

Cancel a drain by putting the broker back into placement:

```bash
curl -X PATCH -H "Authorization: Bearer $OPERATOR_TOKEN" \
  -H "Content-Type: application/json" -d '{"lifecycle":"live"}' \
  http://controlplane:8443/v1/nodes/broker-2
```

Moves already started run to completion; nothing further starts, and the
broker may then take shards back if it is under its share.

A broker registers every time it starts, and registering makes it `live`, so
**any restart of a draining broker also cancels its drain**. A rolling restart
in the middle of a drain has to be followed by draining it again. The same
rule is why a broker that drained itself on the way down takes shards again
once it is back.

## Removing a broker

Drain it, then wait for two things: no assignment names it, as leader or as
follower, and every group has finished changing its voters. Leading nothing
is not enough: the drain also replaces the broker wherever it holds a copy for
another leader, and does it while the broker still serves. Once it has left, a follower slot still naming
it runs one replica short until the restore delay
(`FELIX_SHARD_RESTORE_AFTER_MS`) passes and placement copies the shard
elsewhere. Draining first avoids that window. The handoff a
broker does on SIGTERM waits only for its leaderships, since a broker being
restarted is coming back to its copies, so removing one still starts with a
drain by hand.

First, the assignments:

```bash
curl -s -H "Authorization: Bearer $OPERATOR_TOKEN" \
  http://controlplane:8443/v1/shard-assignments |
  jq '[.items[] | select(.leader == "broker-2" or (.replicas | index("broker-2")))] | length'
# 0 when placement no longer names it
```

That alone does not make it safe to stop. Placement names the new copy as soon
as it decides on one, and the group's voters change only after that copy has
caught up. Until then the old broker still votes and the new one does not, so
stopping it at replication factor 2 leaves one voter of two, and the shard
takes no writes until the broker is back.

So then check the voters, on **every** broker of the cluster, the drained one
included:

```bash
for broker in broker-0 broker-1 broker-2 broker-3; do
  printf '%s ' "$broker"
  curl -sf "http://$broker:8080/metrics" |
    grep '^felix_broker_raft_shards_off_placement ' || echo 'no answer'
done
# done when every broker prints 0, twice, 10 seconds apart
```

`felix_broker_raft_shards_off_placement` counts the shards on a broker whose
voters are not the brokers placement names. Each broker refreshes it about
every two seconds, so a single reading right after a change can be old. If a
broker does not answer, find out why before you go on, because it may be the
one still waiting. If the number stays above zero,
[the metric's alert](/features/observability/#alert-rules) and
`felixctl inspect shard` on the leader say which copy is behind.

Then stop the process. Its shutdown marks it `left` with
`POST /v1/nodes/{id}/deregister`, which is what tells the control plane this
was intentional rather than a crash. The record is kept, so the identity and
its incarnation survive if a broker with that `FELIX_NODE_ID` is started again.

Deregistering a broker that still leads shards, by hand or from a shutdown
that did not finish its handoff, does not move them at once. The broker may
still serve on the lease it holds, so the control plane treats it as draining
until its last heartbeat is older than the expiry timeout plus the regrant
margin (about 19 s by default), and fails its shards over to caught-up
replicas only then. There is no flag to skip the wait; it is what keeps two
brokers from leading one shard.
To remove it for good once the broker has stopped, declare its data
directory dead, then delete the record:

```bash
felixctl node declare-dead broker-2 --yes
curl -X DELETE -H "Authorization: Bearer $OPERATOR_TOKEN" \
  http://controlplane:8443/v1/nodes/broker-2
```

Declaring it dead cannot be undone: that directory never registers again,
under any node id. Do it only once the disk is gone or wiped. From metadata
level 67 the delete needs it, because a disk that could come back may still
hold keyrings under a tenant key version that is being retired.

The delete is refused while the broker is `live` or `draining`, before it is
declared dead, and while any shard names it: the assignment is the only
record of where that shard's data is. Placement replaces a follower on a stopped broker once the restore delay
has passed, and the delete succeeds after that.

## Watching a move

`GET /v1/shard-assignments` shows each shard's `leader` and replica set, so
a durable shard's move shows as a change of either. An in-memory shard being
released from an owner that is still up shows `state` `draining` with its
`successor` set, until the old owner reports that it closed the shard and the
successor is named owner.

Metrics on the control plane:

| Metric | Meaning |
| --- | --- |
| `felix_shard_move_steps_total{step}` | steps written: `raft_leader`, `raft_leader_landed`, `raft_leader_timed_out`, `raft_replace`, `raft_top_up`, `raft_fill`, `raft_move_dropped`, `raft_move_undone`, `discard`, `owner_released`, `owner_replaced` |
| `felix_shards_under_replicated` | shards with fewer copies on serving brokers than their replication factor |
| `felix_shard_replicas_missing` | the copies those shards are missing between them |
| `felix_shard_moves_timed_out_total` | operator moves of a Raft shard's leader given up after two minutes |
| `felix_shard_moves_waiting` | moves that could not advance in the last pass, including balance moves held while the cluster recovers |
| `felix_shard_assignment_write_conflicts_total` | steps not written because another control-plane instance changed the shard after this pass read it |
| `felix_placement_writes_fenced_total` | passes and operator requests stopped because another placement write landed after they read the store, which is how the move limits hold across control-plane instances |
| `felix_placement_lease_held` | 1 on the control-plane instance running placement's timed passes |

Every step is written only if the shard is still at the generation the pass
planned from, so two control-plane instances running placement at once
cannot undo each other's steps. A conflict is skipped and re-planned on the
next pass; an occasional one is normal with several instances.

`felix_shard_moves_waiting` sitting above zero for longer than a couple of
placement intervals means a member is down, a set has not settled, a new copy
is not voting yet (run `felixctl inspect shard` on the leader), or a drain is
queued behind a move limit.

## What clients see

When a durable shard's leader hands over, publishes in the hand-over are
refused as retryable and nothing of them is written, so a client sends them
again. A write already in flight is answered at its commit, or in a rare race
with `leadership_lost` (outcome unknown). Publishers writing through a move see
only those, and every acknowledged record is in the log exactly once. A new
copy joins as a learner and counts toward no majority until it votes, so a
`Quorum` publish waits for a majority of the voters, not for the copy.

An in-memory shard has a gap while it changes owner, between its release and
the successor taking over. A publish that arrives in that window, at the old
owner or at any other broker, is refused as `shard_unavailable` with reason
`moving`. It was not written, and the client retries; once the routes name the
successor the retry goes there. The old owner ends its subscriptions once the writes
it already admitted are answered, and each is told where to resume. Its last
frame, `shard_moved`, names the broker taking the shard; a client too old to
ask for it sees the stream close instead.

A `Client` subscription follows the shard: it resubscribes on the new
owner at the larger of that offset and the last one it delivered, so on a
durable stream nothing is repeated or skipped. An in-memory stream resumes at
the new owner's tail. Its new owner opens only after the old one has closed
the shard and said so on a heartbeat, so the two never take writes at once. A sharded subscription does the same per shard and
reports `ShardMoved`. A `Client` cache watch, sharded or not, follows
the same way, from the offset after the last change it delivered or the old
owner's resume point, whichever is further. A `Connection` subscription or cache
watch ends with the same information and leaves reopening to the caller. The subscription
on the new owner is a new one, started at that offset: the frame goes out
before the new owner serves the shard, so the first attempts may be refused
and are retried.

Every publish acknowledged before or during a move is on the new owner. The
tests behind these claims are in `crates/testing/felix-cluster/tests/routing/rebalance.rs`,
`crates/testing/felix-cluster/tests/routing/moved_readers.rs`,
`crates/testing/felix-cluster/tests/routing/subscriptions_follow.rs` and
`crates/testing/felix-cluster/tests/routing/operator_moves.rs`; the write
fence and its tests are in `services/felix-broker-service/src/shards/lifecycle/fence.rs`.

## Tuning

The move limits, move timeouts and fence settings of 0.7 are retired; see [Retired settings](/release-notes/upgrading-to-0-8/#retired-settings).

| Setting | Default | Effect |
| --- | --- | --- |
| `FELIX_SHARD_RESTORE_AFTER_MS` | `300000` | How long a follower's broker may be down or gone before placement copies the shard to another broker. Set it above your longest broker restart, or a rolling restart copies every shard once per broker. `0` never replaces a lost follower; a replica set short of its factor is still topped up. Also how long a down or departed broker holds balancing (five minutes when `0`). |
| `FELIX_PLACEMENT_SETTLE_MS` | `10000` | How long after a cluster's first broker registered a new shard waits for as many live brokers as its replication factor before it is placed on fewer. Placement runs when a broker registers, so the shards go out as soon as enough brokers are live. Only a cluster younger than this waits. `0` places new shards on whatever is live. |
| `FELIX_SHARD_RECONCILE_INTERVAL_MS` | `5000` | How often placement runs on its own. A leader's report a move is waiting for (the new copy voting) runs a pass straight away when the control-plane instance that receives it is the one running placement. |
| `FELIX_CONTROLPLANE_SYNC_INTERVAL_MS` (broker) | `2000` | How often a broker refreshes its node catalog and runs its background passes. The catalog is also refreshed on every assignment change. Assignment changes are long-polled and reach the broker as they are written, so this does not bound a move's switch-over, except against a control plane too old to long-poll. |

A drain of `n` shards at the default policy takes up to one placement
interval per shard to start its move, plus the time for each new copy to catch
up. The voter change follows the leader's report rather than the interval.

## Troubleshooting

| Symptom | Likely cause |
| --- | --- |
| A drain never finishes; `felix_shard_moves_waiting` is `1` | The new copy is not catching up. Run `felixctl inspect shard` on the leader and look at its members' states. |
| `felix_shard_moves_timed_out_total` keeps rising | An operator's leader moves are not landing: the group's leader does not hand over while a majority is not caught up. Check the shard's members with `felixctl inspect shard`. |
| A drain never finishes; no replacement ever starts | No live broker outside the shard's set may hold it, for example because of its region, or placement is paused. `felixctl placement plan` gives the reason. |
| A broker holds more shards than its `max_shards` | `max_shards` is checked when a shard is first placed, for balance and for an operator's move. A copy added to replace a lost or draining broker, or to fill a short set, goes on a broker even past its cap. Raise the cap or add a broker. |
| Shards moved, then moved back | The drained broker was put back to `live`, or restarted (which registers it `live`), while under its share. Drain it again. |
| A removed broker is still listed in a shard's `replicas` | It was stopped before the drain reseated that follower. Placement replaces it once `FELIX_SHARD_RESTORE_AFTER_MS` has passed; to do it sooner, start it again, drain it, and wait for both checks under [Removing a broker](#removing-a-broker). |
| A durable shard stopped taking writes when a drained broker was stopped | The broker was stopped before the copy that replaces it could vote. Start it again, and wait for both checks under [Removing a broker](#removing-a-broker). |
| `felix_shards_under_replicated` stays above 0 | A broker is down but not yet past the restore delay, no live broker outside the set may hold the shard (region), placement is paused, or the restore is waiting for a move slot. `felixctl placement replication` shows each short shard and any copy being added. |
| `POST /v1/nodes/{id}/drain` returns 409 | The broker is `down` or `left`, so there is nothing to drain. |
| `DELETE /v1/nodes/{id}` returns 409 | The broker is still running, it is not declared dead, or a shard still names it. The message says which. |
