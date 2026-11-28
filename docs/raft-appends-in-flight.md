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
flight to each follower. It takes openraft's next append as soon as one of
the three places is free, and hands the answers back to openraft in the
order the appends went out, holding an early answer until the ones before
it are in. With all three places taken it stops taking appends, and
openraft puts what comes meanwhile into the next one.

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
one only when it holds the entry just before it. The follower's broker hands
each message to a task of its own, so two appends sent in order can reach
openraft in the other order. Then the later one is refused, never taken
out of place, and nothing is cut: openraft cuts a follower's log only where
an entry's term differs, and a missing entry has none.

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

Late answers to a stream that has ended are dropped with it. A follower that
takes an append a second time, or an old one after a newer one, finds its
entries already there under the same term and keeps them.

[`FelixRaftPipeline.tla`](formal/FelixRaftPipeline.tla) checks this with a network that loses,
duplicates and reorders every message: logs agree, a leader holds every
acknowledged entry, a leader never counts a follower as holding more than it
does, and openraft is never given a refusal at an entry it counts as held. A
follower that takes an append it cannot place (`FelixRaftPipelineAcceptGap`),
or a client that passes every refusal on (`FelixRaftPipelineEveryConflict`),
each breaks one of those.

What it costs: each append in flight takes one of the peer link's request
slots, so a busy group uses up to three times as many; and an append that
arrives out of order costs a resend, one round trip, rather than nothing.
