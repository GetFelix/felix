# Raft appends in flight to a follower

How a Raft leader's client keeps several appends out to each follower, and
why a follower that gets them out of order cannot take them wrong. This is
part of [per-shard Raft](per-shard-raft.md); the commit hold that shares the
same client is described there under "A commit goes on the next append".

openraft's own client sends a follower one append and waits for its answer
before it sends the next. Under load, a write that came while an append was
out waited for that whole round trip, the follower's fsync included, before
its own append left: about two round trips and two fsyncs to commit.

Felix's client (`raft/network/client.rs`) keeps up to three appends in
flight to each follower. It sends the next append ahead of an answer only
once that answer is late, meaning out twice as long as the last round trip
to that follower; round trips vary that much under load. While answers come
on time it sends one at a time, as openraft does, so each append carries
every entry that came meanwhile. Sent ahead, each would carry one, and under
steady load the extra round trips and fsyncs cost more than they save
(batch-1 latency was about 5% worse in a paired RF 3 run). A follower that
slows down, in an fsync stall say, opens the window. Answers go back to
openraft in the order the appends went out, with an early one held until the
ones before it are in. With all three places taken the client stops taking
appends, and openraft puts what comes meanwhile into the next one.

```mermaid
sequenceDiagram
    participant L as Leader
    participant F as Follower
    L->>F: append entry 6
    L->>F: append entry 7
    F-->>L: ok through 6
    L->>F: append entry 8
    F-->>L: ok through 7
    F-->>L: ok through 8
```

Each append starts where the one before it ended, and the follower takes
one only when it holds the entry just before it. So the appends have to
reach the follower's openraft in the order they were sent:

- The leader's broker sends every append of one group to one member on the
  same stream of the peer connection, picked from the group and member.
- The follower's broker handles each message in a task of its own, and a
  later task can start first. So the listener numbers the appends of each
  group and member as it reads them off the stream (`peer/order.rs`), and
  the member hands each to openraft only once the ones numbered before it
  have been answered (`raft/group.rs`, `dispatch`). An append that is
  refused or times out before its turn gives the turn up, so the next is not
  held.
- openraft answers an append once its entries are flushed, so a slow
  follower's flushes run one after another, and for that follower the window
  saves network time only. Handing appends to openraft's pipelined
  `stream_append` would overlap the flushes, but its extra task hops cost
  about 2% of batch-1 latency in a paired RF 3 run.
- An append that carries no entries goes on the control stream, and could
  pass the appends before it. The client keeps it back while appends are
  out; the next append usually replaces it, since it carries the same
  commit or a later one.

If an append still arrives early, after a lost message or a reconnect, it is
refused, never taken out of place, and nothing is cut: openraft cuts a
follower's log only where an entry's term differs, and a missing entry has
none.

How an answer ends the stream:

- The first answer of a stream goes to openraft whatever it is, as with
  openraft's own client: a refusal starts its search for where the logs
  agree, and an error its backoff.
- After that, a whole acknowledgement lets the stream go on, and a partial
  one ends it.
- A refusal or an error after an acknowledgement ends the stream without
  reaching openraft. The append before it was acknowledged, so the follower
  held the entry the refusal says it lacks. openraft would read that as the
  follower's log going back, which it does not allow. openraft starts a new
  stream from what was acknowledged and sends the rest again, without a
  backoff, since the stream made progress.
- An answer naming a newer vote always goes to openraft.

`felix_broker_raft_append_ended_behind_ack_total` counts the streams that
ended this way. Late answers to a stream that has ended are dropped with it.
A follower that takes an append a second time, or an old one after a newer
one, finds its entries already there under the same term and keeps them.

[`FelixRaftPipeline.tla`](formal/FelixRaftPipeline.tla) checks this with a
network that loses, duplicates and reorders every message, and a crash that
keeps only what a broker had synced: logs agree, every acknowledged entry is
on a majority and in every later leader, a leader never counts a follower as
holding more than it does, and openraft is never given a refusal at an entry
it counts as held. A follower answers an append only once its entries are
synced, so a crash loses nothing it acknowledged, even with later appends of
the window still on their way to it. Each of these breaks one of those
checks: a follower that takes an append it cannot place
(`FelixRaftPipelineAcceptGap`), a client that passes every refusal on
(`FelixRaftPipelineEveryConflict`), and a follower that answers before its
sync (`FelixRaftPipelineCrashAckUnsynced`).

The window changes only when an append is sent. Each append is answered at
the point it would be alone: after its fsync under
`OnCommit`, or at the write on a written-commit log under `Periodic`, whose
loss on a power cut that mode already accepts (see per-shard Raft,
"Proposal: commit on a written majority on relaxed brokers"). So pipelining
adds no loss under any ack level or fsync mode.

A leader change mid-window ends the stream. The new leader's appends carry a
newer vote, and openraft refuses the old leader's appends still on their way
for their older vote.

What it costs: each append in flight takes a request slot on the peer link.
The leader's budget for appends that carry entries, and the follower's for
Raft messages on one stream, are three times the usual one, so a busy group's
window is not shed for its size. A slow follower can still fill them when
many groups lead toward it. Then an append waits on the leader's broker for
a free slot, as it would have waited for the answer before it. If the slot
never comes the append is not sent, which says nothing about the follower:
it neither counts as an answer nor marks the follower down, so a follower
that has stopped answering still goes down on its timeouts. A full budget at
the follower's listener counts as an answer. Neither backs the leader off. A follower learns
a commit carried by a held-back append up to one round trip later.
