# State synchronization and in-memory drops: design

Status: decided. Built on the branch that adds `subscription_dropped`
(`FEATURE_SUBSCRIPTION_DROPPED`, extended bit `0x400`). Targets 0.9; it is not
part of the 0.8 baseline.

"What Felix Is For" used to end its workload section with an open question:
the state-synchronization thesis and the current delivery semantics were in
tension. A consumer that keeps a local copy of state cannot tolerate a dropped
update it is not told about, and a plain subscription is at-most-once with
`DropNew` as the default queue policy. This document records how that is
settled.

## Where things stood

Log-backed caches and durable streams already had what state synchronization
needs. A retained `cache_watch` delivers current values and then every change
with no gap, and a watch that falls behind ends with `cache_watch_lagged` and
the offset to re-watch from. A durable stream subscription starts at an
offset, joins history to live delivery with no gap, and ends at its first drop
with `subscription_lagged` and the offset to resume from.

In-memory streams had neither. Their records carry no offsets on the wire
(memory groups keep indexes, but they are never sent, see
`docs/memory-groups-design.md`), and a drop was silent at all three places it
can happen:

- The broker's queue for the subscriber recorded a lag only for a batch with a
  base offset.
- The connection writer shed a slow subscriber only when the dropped frame had
  a base offset.
- The Rust client's own queue skipped an event with no offset and carried on.

`docs/protocol.md` said every subscription ends with `subscription_lagged` at
its first dropped batch, which was true only of durable streams. In-memory
caches cannot be watched at all, so they never had a change feed to diverge
from.

## The decision

State synchronization runs on a log: log-backed caches for keyed state and
durable streams for change feeds. Both already resume without a gap and end
loudly when they fall behind. In-memory streams stay a loss-tolerant feed with
no offsets.

What changes is that a drop on an in-memory subscription is never silent. The
subscription ends at its first drop, after delivering what was queued before
it, with a new last frame:

```json
{"type": "subscription_dropped", "subscription_id": 7}
```

It carries no resume point, because there is none. A consumer that keeps
state from the stream rebuilds it from its source of record and subscribes
again; one that only wants recent values subscribes again.

The broker sends it only to a client that offered
`FEATURE_SUBSCRIPTION_DROPPED`. Any other client, such as one built before
the bit existed, keeps today's behavior and is not handed a frame it would
treat as unknown. The Rust client offers the bit and returns the
`SubscriptionDropped` error. It also ends an in-memory subscription when its
own queue drops an event, the same way it already ended a durable one. The
Python, TypeScript, C and C# clients are built on the Rust client, so they
behave the same way and raise their generic error with that error's message;
none of them has a dedicated error class for it yet.

## How it works

Each in-memory batch is tagged in the broker with its position in the
stream's replay ring. The tag is internal and never sent. When the
subscriber's queue drops a batch, the broker records the lowest dropped
position, and the receiver stops at the first queued batch at or past it,
so a batch that found room again after the drop is not delivered on top of
the hole. A drop by the connection writer happens after the queue, so every
batch still queued comes after it and none is delivered. In both cases the
subscription's last frame is `subscription_dropped`, which outranks a shard
move as `subscription_lagged` does: following the move would carry on at the
new owner's tail as if nothing were missing.

`ClusterSubscription` returns the error rather than resubscribing at the tail,
for the same reason it already returns `SubscriptionLost` on an in-memory
stream. `ShardedSubscription` reports the shard as lost and resubscribes at
the tail, as it does for any other loss on an in-memory shard.

## Alternatives set aside

### Offsets on in-memory streams

Memory groups keep Raft indexes, so these
could be sent as offsets and a subscriber could resume within the replay
ring. Set aside because the indexes start again when a shard's owner changes,
so a resume would need the group's identity as well, and because the ring is
the only history there is: a subscriber further behind than the ring still
loses records. That is the separate feature `docs/memory-groups-design.md`
leaves open, with its own bit, and nothing here rules it out.

### Opt in per subscription

A flag on `subscribe` asking to end at a drop
would leave the default silent, and a silent default is the failure this
document is about. A consumer that wants a feed which carries on past drops
can resubscribe when it ends.

### A gap marker that keeps the subscription going

The broker could send a
marker in place of the dropped batch and carry on. That needs per-subscriber
state on the publish path to remember a pending marker, and it contradicts
the settled rule that a subscription falling behind is ended, not patched.

### Documentation only

Writing down that in-memory drops are silent would
make the docs true but leave a consumer that keeps state with no way to know
it is wrong.

## Compatibility

The frame and the bit are new, and the bit is not in either baseline. A broker
without it never sends the frame. A client without it never receives the
frame and sees the old behavior. A Rust client with it, and every client
built on it, still ends on drops in its own queue against a broker without it. The client's own-queue
change applies to every in-memory subscription with a dropping queue policy,
which is the default `DropNew`; an application that wants the old behavior
uses `Block` or resubscribes when the subscription ends.
