# Running a client against a cluster

For application developers. What to configure, what the client does on its own,
and what it will not do for you.

`docs/client-config.md` covers the tuning knobs: pool sizes, windows, queue
policies. This page is about the cluster: how a client finds brokers, what
happens when one dies, and which failures it retries.

Every guarantee named here is defined in [`semantics.md`](semantics.md), which
is the contract; this page is how to reach it from an application.

## Use `Client`, not `Connection`

`Connection` holds connection pools to **one** broker. It is the single-connection
building block underneath `Client`, for tools and special cases, and the
wrong thing for an application on a cluster: the broker it was given is exactly
the one that may fail over, and when it does, that client stops working while
every other broker sits there able to serve. Its publishes to shards that
broker does not lead are forwarded, which in the v0.6.0 three-node run cost
2.4× in-memory and 4.4× durable throughput against sending straight to the
owner ([v0.6.0 performance](https://docs.getfelix.dev/features/v060-performance/)).

Use `Client` on a single broker too. With one seed and no cluster behind
it, discovery finds nothing to add and that broker owns every shard. The
broker needs no cluster mode, and the client asks nothing of the control plane.

`Client` holds a `Connection` for each broker it reaches and rebuilds the
one in use from the other endpoints when it fails.

```rust,no_run
use std::time::Duration;
use felix_client::{ClientConfig, Client, ReconnectPolicy};
use felix_client::AckMode;

# async fn example(quinn: quinn::ClientConfig) -> anyhow::Result<()> {
let mut config = ClientConfig::from_env_or_yaml(quinn, None)?;
config.auth_tenant_id = Some("acme".to_string());
config.auth_token = Some(std::env::var("FELIX_TOKEN")?);
// For a long-running client, set `config.token_provider` so reconnects get a
// fresh token. See docs/auth.md.

// A name, or every broker you know of. One is enough; see "Discovery" below.
let seeds = ["felix.prod.svc.cluster.local:5000".parse()?];

let client = Client::connect_seeds(
    &seeds,
    "broker.internal",
    config,
    ReconnectPolicy {
        // Off by default. See "Retries" for why there is no useful default.
        deadline: Some(Duration::from_secs(10)),
        ..ReconnectPolicy::default()
    },
)
.await?;

client
    .publish_at_least_once("acme", "default", "orders", b"payload".to_vec(), AckMode::PerMessage)
    .await?;
# Ok(())
# }
```

A seed is a `Seed`: an address, or a `host:port` name, which `"...".parse()`
tells apart. `Client::connect` and `connect_with_policy` take plain
`SocketAddr`s and the default policy, which is the same thing without the
`deadline`. Prefer names: see "When every broker moves" below.

## Connections

A `Client` holds **one** connection to each broker it talks to, and
every stream to that broker is multiplexed on it: publish and cache workers,
subscriptions, cache watches, group requests and discovery. It does not matter
how many roles the broker plays. The entry broker, a shard owner learned from a
publish ack, the target of a `NotLeader` redirect and an idempotent producer's
leader all share the same client when they are the same broker.

A second connection opens only when the first is saturated: when it carries
`cluster_streams_per_conn` streams, or when the broker's QUIC stream credit
(`MAX_STREAMS`) runs out before that. The count grows that way up to
`cluster_conn_pool` (default 8) and stops. At the ceiling, a new stream waits
for credit on whichever connection frees one first, which is what QUIC would do
on a single connection. `Client::connections_per_node` reports the
current count per broker.

A broker can also bind several listeners (`FELIX_QUIC_LISTENERS`), and names
their ports when a stream authenticates. Each listener is read by one task, so
publishes that all arrive on one are held to what one core can read. When the
broker names more than one:

- Each publish stream goes to the listener with the fewest of this client's
  publish streams of its kind. The client connects to a listener when the first
  publish stream goes there. Four busy shards on a broker with four listeners
  use four connections, still under `cluster_conn_pool`.
- The first four shards get a stream each, one per listener. The rest of a
  stream's shards take turns over one pooled stream per listener, so a client
  publishing to 48 shards has 12 on each of four listeners. It opens no more
  than that, because every extra stream costs throughput. How many it uses is
  fixed when it connects. If a listener cannot be reached, its share goes to
  the others and stays there.
- Subscriptions, cache requests, group requests and discovery stay on the first
  connection, so a client that does not publish holds one.
- A shard stays on the stream its first publish opened, so its order holds. It
  does not move when another listener becomes available.
- Publishes wait for the dial to a new listener for its first 250 ms. If it takes
  longer, no publish of this client waits for a listener again: dials run in the
  background and publishes take a connection that is up. So a client far from
  the broker, or one that starts with a burst of shards, can have its first
  shards all on the first connection, and they stay there.
- A port that failed is left alone for a minute. After that it is tried when the
  client next opens a publish stream. A client whose streams are all open does
  not try it again.
- The extra connections are not closed when idle. They last as long as the
  client's connection to that broker.
- A listener has to present the same certificate as the first connection. A
  remapped port can lead to another broker, and publishes must not go there.
  Brokers that share a certificate cannot be told apart this way, so a broker
  whose ports are remapped still needs `FELIX_QUIC_LISTENERS=1`.
- If a listener's connection is lost, the publishes on it fail and the next one
  opens another. The client first checks that the broker still answers on the
  first connection, which takes one round trip. A broker that does not answer
  within 500 ms (or three round trips, if longer) is treated as gone.
- If the first connection is lost, the client closes the others before it
  replaces them, so a publish still in flight cannot land after a newer one to
  the same shard.

A connection that dies fails only the streams on it. The next stream that needs
the room opens a replacement. If the dead connection carried the broker's
publish and cache workers, the broker's client is rebuilt the next time any
role asks for that broker. Other brokers' clients are not touched.

`Connection::connect` is different: it keeps one pool per kind of traffic, each
with its own transport tuning. The publish pool (`publish_conn_pool`) opens at
connect, the event pool one connection per subscription up to `event_conn_pool`,
and the cache pool (`cache_conn_pool`) on the first cache request. A cluster
client's shared connection takes the largest of those windows instead. See
"How many connections a `Connection` holds" in `docs/client-config.md`.

## Discovery

**One seed address is enough.** On connect, and after every reconnect, the
client asks the broker it reached which other brokers a client may use, and adds
them to what it will try.

- The addresses you configured are **never removed**. A wrong or stale answer
  therefore cannot leave the client with fewer ways in than you gave it, which
  is what makes it safe to take the answer at all.
- A broker is offered only when the cluster considers it able to serve *and* it
  has been told where clients reach it (`FELIX_CLIENT_ADVERTISE_ADDR` on the
  broker). One that has not is left out rather than handed over at an address
  that would refuse the connection.
- An empty answer is normal on a single-node deployment. It is not an error.
- A broker may advertise a DNS name. The client resolves it when it is
  handed it, at discovery, in a redirect, or as a shard or cache owner, so a
  broker that moved to a new IP is found at its new one the next time any
  broker that still answers names it. It checks that broker's certificate
  against the name rather than the seeds' server name. A name that does not
  resolve is logged and left out.

`Client::endpoints()` returns everywhere the client would try, seeds
included. `refresh_topology()` asks again on demand; you do not normally need
it, because reconnecting already does.

Still configure more than one seed if you can. Discovery needs *some* broker to
answer before it can tell you about the others.

### When every broker moves

Discovery only helps while some broker the client knows still answers. A
rollout that restarts every pod at once gives every broker a new IP, and then
no address the client holds will answer again.

So when a reconnect has tried every address in hand and none answered, the
client resolves names again and dials whatever is new:

- every seed given as a `host:port` name, keeping every address it resolves to,
  so a headless service name stands for all of its pods;
- every name brokers advertised in the last discovery answer.

The addresses that just failed are dropped and the new ones kept, beside any
seed given as an IP. Discovery then runs against the broker that answered, as
after any reconnect.

Resolution runs at most once a second for a client and every identity derived
from it with `with_identity`. A reconnect that needs one while another is
running waits for that answer, and a caller that gives up waiting does not
cancel it. So a client whose cluster is down asks DNS at most once a second
however many operations are failing or being cancelled. The reconnect
policy's backoff paces each operation as usual.

Every name is looked up at the same time, and each gets 2 s before it counts
as not resolving. The lookups run without holding the lock every operation
takes to read the client in use, so other operations are not stalled
meanwhile. A resolver that has stopped answering costs a reconnect at most 2 s
for this resolution and 2 s more for resolving the names in the discovery
answer that follows, which are also looked up at the same time. A system
lookup that has timed out keeps its thread until the resolver answers. Each
name has at most one system lookup running: a later caller for the same name
waits on it instead of starting another, and a name whose lookup hangs never
stops another name resolving.

A seed name that stops resolving keeps the addresses it last resolved to, as
seeds, while the other names move on.

A reconnect replaces the client only if it is still the one the failing
operation used. When several operations fail on the same broker at once, the
first replaces it and the rest find the replacement and use it.

The addresses are tried in order, one after another, with the broker that just
failed last. A refusal moves on at once; an address that drops packets costs
the QUIC idle timeout (6 s by default) before the next is tried.

A client given only IP seeds, against brokers that advertise only IPs, has
nothing to resolve and stays stranded until it is rebuilt. Give it a name.

## Failover

When the broker in use goes away:

- **`publish` reconnects and does not resend what may have landed.** It
  returns that error with the connection already replaced, so your next call
  goes somewhere live. Use it when a duplicate is worse than a gap, and handle
  the error. A refusal that says nothing was applied (the shard has no leader
  yet, is moving, or the broker is draining) is retried under the reconnect
  policy, so a publish made during an election or right after a stream is
  created is not failed by it.
- **`publish_at_least_once` reconnects and resends.** It can therefore deliver
  the record twice. The broker cannot tell, because only your application holds
  an identity that would make deduplication possible. The name is the contract.

**`idempotent_producer` reconnects, resends, and does not duplicate.** The
producer takes an id from the broker and numbers its batches; a batch re-sent
under the same number is answered from what the shard already holds rather than
appended again, so the ambiguous publish above stops being ambiguous. A batch
for a shard led elsewhere is refused with the leader's address and the
producer follows it. On a durable stream that holds across a leader change:
the sequences are stored in the log and replicated with it, so the broker
leading next answers the batch in flight, whether it got there by failover or
by a planned move, and the producer carries on. What it does not cover is a
producer the shard has forgotten (retention removed all its batches) or an
in-memory stream's new leader: the broker says `unknown_producer`, and the
producer ends on that stream with a typed refusal rather than guessing. The
producer holds an `Arc` of its client and sends from a task of its own, so a
caller that stops waiting does not cancel a publish or leave its sequence in
doubt. See `docs/protocol.md`, "Idempotent producers".

**A read moves to a broker that answers.** `read`, `subscribe_range`,
`offset_for_time`, group describe and dead-letter listing start from the broker in use;
when it does not answer at all, the call replaces the connection once, as
`publish` does, and asks again from the new one. A read applies nothing, so
asking again is safe.

**A single-shard subscription does not survive a failover.** It is bound to the
connection it was created on. Record `Event.offset` as you go and resubscribe
from `offset + 1`; that is what offsets are for, and it is the only way to
resume without a gap.

**A sharded subscription reconnects each shard on its own**; see below.

## When a shard moves

A rebalance or a drain moves a shard from one broker to another while both stay
up. That is not a failover: the old owner ends the shard's subscriptions and
cache watches itself, after delivering everything it committed, and its last
frame on each says where the shard went and where to resume (`shard_moved`, see
`docs/protocol.md`, "Shard moves").

**A `Client` subscription follows the shard.** `Client::subscribe`,
`subscribe_from` and `subscribe_shard` return a `ClusterSubscription`, and its `next_event`
resubscribes on the new owner by itself, so a move looks like a short pause:

```rust,no_run
# async fn example(cluster: std::sync::Arc<felix_client::Client>) -> anyhow::Result<()> {
let mut subscription = cluster.subscribe("t1", "default", "orders").await?;
while let Some(event) = subscription.next_event().await? {
    // Carries on across a move. `subscription.moves()` counts them.
}
# Ok(())
# }
```

- **On a durable stream the resume is exact.** It resumes at
  `max(last delivered offset + 1, resume_from)`, so nothing is repeated and
  nothing is skipped that the subscriber's own queue did not drop.
- **An in-memory stream resumes at the new owner's tail**, as any resubscribe
  would. Its offsets mean nothing on another broker.
- **It asks the broker the old owner named first**, and the entry broker (which
  redirects) if none was named or that one is unreachable. An entry broker that
  answers `draining` or not at all is replaced by another broker the client
  knows, the one it was using tried last: the old owner is often the entry
  broker, on its way down. The old owner sends `shard_moved`
  before the new owner has taken over, so the first attempts may be refused;
  it retries with the reconnect policy's backoff until its `deadline`, or 30
  seconds without one, and then returns the error from `next_event`.

`subscribe_sharded` does the same per shard and reports it as
`ShardEvent::ShardMoved`.

**A `Client` cache watch follows too.** `watch_cache` and
`watch_cache_retained` return a `ClusterCacheWatch`. Its `recv` hands out
`CacheWatchItem::ShardMoved` as a notice and then reopens the watch on the new
owner from the larger of the old owner's `resume_from` and the offset after the
last change handed out. The cache log moves with the shard and keeps its
offsets, so no change is repeated or skipped; the one exception is a resume
point the new owner has already compacted past, where the watch resnapshots as
any resume from that offset would. A lost connection is followed the same way,
without a notice. A retained watch that moves or loses its connection inside
its state phase is reopened retained and its state phase starts over, so values
already handed out may arrive again until `in_state_phase()` turns false. A
`Lagged` still ends the watch, and so does not reaching the new owner by the
deadline; `error()` says why and `resume_from()` is where to start a new one. A
sharded cache watch follows each shard the same way and reports
`ShardedCacheWatchItem::ShardMoved`, or `ShardClosed` with the `error` if that
shard could not be followed.

**With `Connection`, you resume.** The subscription ends: `next_event` returns
`None` with `Subscription::shard_moved()` set to the `ShardMoved` it received.
Resubscribe at the larger of `resume_from` and your last offset plus one. A
cache watch delivers `CacheWatchItem::ShardMoved` last; re-watch from its
`resume_from` when set, and otherwise from the offset after the last change you
saw.

## Consuming a whole multi-shard stream

A subscription reads **one shard**. A stream's shards can have different owners
and a subscription is bound to one connection, so reading a four-shard stream
means four subscriptions, each following its own redirect.

`Client::subscribe_sharded` does that for you:

```rust
let client = Arc::new(Client::connect(&seeds, "localhost", config).await?);
let mut subscription = client
    .subscribe_sharded("t1", "default", "orders", Some(StartPosition::Earliest))
    .await?;

while let Some(item) = subscription.next().await {
    match item {
        ShardEvent::Record { shard, event } => handle(shard, event),
        // Not an error and not silence: this shard is down and being
        // re-established, and the others are still delivering.
        ShardEvent::ShardLost { shard, error } => warn!(shard, %error, "shard down"),
        ShardEvent::ShardRecovered { shard } => info!(shard, "shard back"),
        // Being followed to its new owner; records carry on from there.
        ShardEvent::ShardMoved { shard, moved } => info!(shard, ?moved, "shard moved"),
        // `ShardEvent` is non-exhaustive.
        _ => {}
    }
}
```

Five things about it are deliberate, and each is a choice you would otherwise
have to make yourself:

- **The merge happens in the client, and stays there.** The broker serves
  shards, not merged streams. A stream's shards live on different brokers, so a
  broker-side merge would pull every other shard's records to one broker, send
  each record twice, and put a stream's whole read load on one broker. Spreading
  that load is the reason for sharding. The merged order it could offer would be
  invented, since no order exists across shards, and resuming would still need
  the per-shard offsets below. Each shard's fanout is already shared by every
  subscriber to it, so merging in the client costs the broker nothing. The
  Python and TypeScript clients, and the C ABI under C#, wrap this same implementation
  (`subscribe_sharded` / `subscribeSharded`). A client without a Felix library
  does the same thing on the wire: `StreamShards` for the count, then one
  `Subscribe` per shard.

- **Ordering is per shard, and nothing more.** Two records from one shard arrive
  in the order they were written. Two records from different shards arrive in an
  arbitrary order. Merging cannot restore an order that never existed. Felix
  orders per key, and a key always resolves to one shard. Do not infer
  stream-wide ordering from the fact that these arrive on one channel.

- **Resumption is a vector, not a number.** `Event.offset` is per shard, so one
  number cannot say where a sharded consumer got to.
  `ShardedSubscription::positions` hands back one offset per shard; pass it to
  `resubscribe_sharded` to carry on. Each listed shard resumes at `offset + 1`.
  A shard that has delivered nothing is not listed. `resume_offsets()` lists it
  too, with the first offset not handed out yet, and `subscribe_sharded_from`
  takes that.

- **An unreachable shard refuses the whole subscription.** Opening covers every
  shard or it fails, naming the shards it could not reach. A subscription
  quietly covering three shards of four looks exactly like a complete one to
  everything downstream, which makes it the worst available answer. A shard
  that is only briefly unservable does not count: an owner still opening it
  (`not_ready`, which includes a promoted leader fencing a majority) or moving
  it is asked again with the `ReconnectPolicy` backoff, and the call fails
  only if it is still refused when the attempts run out.

- **Losing one shard's owner does not tear down the others.** That shard is
  re-established on its own, resuming after the last offset it delivered, and
  you are told with `ShardLost` and `ShardRecovered` rather than left to infer
  it from a gap. When the broker lost is the entry broker, which can be serving
  every shard's feed, the client first moves to another broker it knows and
  each shard is re-established from there, following redirects to its owner.

It needs a broker advertising `FEATURE_STREAM_SHARDS`, because the shard count
comes from asking one. A broker that has never heard of the stream reports zero
shards and the call fails rather than reading shard 0 and calling it the stream.

## A prefix watch across every shard of a cache

Keys sharing a prefix hash to different shards, and a cache watch reads one.
`Client::watch_cache_sharded` opens one prefix watch per shard, follows
each shard's redirect to its owner, and merges them:

```rust,no_run
# use felix_client::ShardedCacheWatchItem;
# async fn example(cluster: std::sync::Arc<felix_client::Client>) -> anyhow::Result<()> {
let mut watch = cluster
    .watch_cache_sharded_retained("t1", "default", "sessions", "user:")
    .await?;
while let Some(item) = watch.recv().await {
    match item {
        ShardedCacheWatchItem::Change { shard, change } => { /* apply */ }
        ShardedCacheWatchItem::StateComplete => { /* every shard's state is in */ }
        ShardedCacheWatchItem::Lagged { shard, .. } => { /* that shard ended */ }
        ShardedCacheWatchItem::ShardMoved { shard, .. } => { /* followed to its new owner */ }
        ShardedCacheWatchItem::ShardClosed { shard, error } => { /* that shard ended; error says why */ }
    }
}
# Ok(())
# }
```

- **Ordering is per key.** A key's changes arrive in write order. Changes to
  keys on different shards can arrive in any order, and each `offset` belongs
  to its own shard's log.
- **`StateComplete` arrives once**, after every shard has sent its retained
  values. Shards finish at different times, so you can't work this out by
  counting. If a shard ends partway through, it never arrives.
- **Resume per shard.** `resume_offsets()` has one offset per shard; pass it
  back to `watch_cache_sharded`. A shard that hadn't finished its retained
  values resumes at 0.
- **A shard that moves or loses its broker is followed.** A move is reported
  as `ShardMoved`; a lost connection is followed silently. Either one inside
  the state phase restarts that shard's state phase, so `StateComplete` waits
  for its new state. A shard that ends is reported as `Lagged` or
  `ShardClosed` (with the `error` when it could not be followed) and the other
  shards carry on. After `Lagged` or `ShardMoved`, `resume_offsets()` already
  says where that shard resumes.
- **If any shard can't be reached, the call fails**, as with
  `subscribe_sharded`.

It needs a broker advertising `FEATURE_CACHE_SHARDS` to learn the shard count.

## A consumer group across every shard

A group is bound to one shard, and only that shard's leader can serve it: the
group's cursor and its claims live there. `Client::group_sharded` keeps
one group per shard and follows each shard's redirect to its leader:

```rust,no_run
# async fn example(cluster: std::sync::Arc<felix_client::Client>) -> anyhow::Result<()> {
let group = cluster.group_sharded("t1", "default", "jobs", "workers").await?;
loop {
    for claimed in group.poll(32).await? {
        // `claimed.shard` travels with the record, so the ack goes to the
        // broker that holds that shard's group.
        group.ack(&claimed).await?;
    }
}
# }
```

- **Each poll takes one shard's batch, visiting shards in turn.** Every shard
  is reached and none can starve the rest; an empty answer means no shard had
  anything.
- **Ordering is per shard.** As with `subscribe_sharded`, records from
  different shards arrive in no particular order relative to each other.
- **A shard that cannot be polled fails the poll** rather than being skipped,
  because a skipped shard looks exactly like an empty one.

It needs brokers that answer a group request for a shard they do not lead with
a redirect, which is any broker from this release on.

## Redirects

A subscribe or a consumer-group request sent to a broker that does not own the
shard is answered with a redirect naming the one that does. `Client::subscribe`
and the single-shard group calls (`Client::group_poll`, `group_poll_wait`,
`group_ack`, `group_nack`, `group_dead_letters`, `group_discard`,
`group_redrive`, `group_seek`, `group_create`, `group_describe`,
`group_delete`, `group_configure`, `group_poll_with`, `group_extend`, `group_nack_after`,
`group_dead_letter`) follow it, up to three hops, never revisiting a broker within
one attempt, because a cluster mid-rebalance can otherwise bounce a client
between two brokers that disagree. The group calls remember which broker served
each shard and go straight there next time, until a call against it fails. This
is what keeps a consumer working after its shard moves: once the move cuts
over, the old leader answers group requests with a redirect to the new one.

If you use `Connection` directly, the redirect surfaces as a typed
`NotLeaderError` carrying the owner's node id and address. It is an
instruction, not a failure. `Connection` is one broker's connections and does not
follow it; connecting to the owner is `Client`'s job.

A **publish** to the wrong broker is *forwarded* rather than redirected, so it
needs nothing from you.

## Retries

Bounded by an attempt count and a jittered exponential backoff, and optionally
by a deadline.

- **The backoff is full jitter**: a delay uniform in `[0, ceiling]`, with the
  ceiling doubling to `max_backoff`. Every client of a cluster notices a
  failover at the same instant, and an unjittered backoff would send all of them
  at the freshly promoted broker together.
- **`max_backoff` caps the broker's waits too.** A `retry_after_ms` above it
  (a tenant far over its publish quota is told how long until it has room) is
  not slept on: the refusal is returned at once, `retry_after_ms` and all, and
  the caller decides. Sleeping less than the broker asked would only be refused
  again.
- **With `attempts` unset, a call outlasts a failover.** Unset means five, but
  five attempts with full jitter can be over in under a second, and a new leader
  can take longer than that to open its shard. So `shard_unavailable`,
  `not_leader` and `draining` are then retried for 30 s, or until `deadline` if
  that comes first, however many attempts that takes. A Raft shard elects a
  leader in 3 to 4 s; an in-memory one waits about 19 s for the old owner's
  lease. The broker applied nothing, so no write is repeated. Everything else
  keeps the five attempts. `Some(n)` is exactly `n` attempts for every failure,
  `Some(5)` included.
- **The reason decides what counts as a failover.** `shard_unavailable` does with
  the reason `not_ready`, `owner_unavailable`, `stale`, `fenced` or `moving`: the
  shard has an assignment, which outlives its leader. `not_assigned` does not.
  That is the answer for a stream that does not exist as well as for one not
  placed yet, and a misspelled name must fail in seconds. Neither does
  `region_not_routable`, nor an answer with no reason or one this client does not
  know.
- **A call that gives up says so.** `publish` returns the last refusal with
  "gave up after N attempt(s) over T" around it; the code is still a
  `BrokerError` underneath. `Client::publish_resends` counts the plain
  publishes sent again.
- **A publish ends by its deadline.** `Client::publish` and its keyed, batch and
  at-least-once forms count everything against one deadline: asking for the
  stream's width, finding and connecting to the owner, every attempt, every wait,
  and sending again after a `stale_width`. A batch sent and not answered by then
  fails with an error `outcome_unknown` accepts. A call that had sent nothing says
  so, and that includes one still waiting for a publish stream to open or for
  room in the in-flight budget. A width request, a stream open, a connect or a
  reconnect the deadline interrupts goes on in the background, so the next call
  does not start it again. A broker that is only slow keeps its connection. One
  that gives no answer for 30 s, to a publish or to the `Auth` that opens its
  stream, is replaced, as it is without a deadline. An idempotent producer and
  the other calls check the deadline between attempts, so they can last one
  attempt longer.
- **`deadline` is `None` by default, deliberately.** A deadline shorter than one
  attempt's own timeout prevents any retry at all: the first attempt spends the
  budget and the loop exits having tried once. Set it from your own latency
  budget, above the client's publish timeout, or leave it off.

What happens after a failure is decided by the retry class the broker sent with
it (see "Error codes" in `docs/protocol.md`):

| Class | Codes (usually) | `publish_at_least_once`, idempotent producer | `publish` |
| --- | --- | --- | --- |
| `fatal` | `unauthenticated`, `forbidden`, `invalid_request`, `limit_exceeded`, `stale_claim` | Returned at once, marked "not retried" | Returned |
| `retry`, `redirect` | `shard_unavailable`, `draining`, `not_leader`, `stale_width` (never reroutes; the client and the `Client` drop the stream's width, so the retry asks for it again) | From a cached owner or leader: forget it and go again at once through the entry broker. From the entry broker: back off and retry | The same, within the policy's attempts and deadline. `stale_width` is returned |
| `retry_after` | `overloaded`, `not_found` | Back off, at least `retry_after_ms` when the broker gave one; one above `max_backoff` is returned instead. `not_found` only for 5 s from the first one | The same |
| `outcome_unknown` | `quorum_timeout`, `leadership_lost`, `unacknowledged`, `internal`, `storage` | Sent again: that is what at-least-once means, and the idempotent producer's sequence makes it safe | **Returned, never sent again** |

- **A cached route is dropped as soon as it answers "nothing applied".** An
  owner that was fenced mid-move, or is draining, will not start serving the
  shard again, so backing off and asking it again only delays the publish. The
  entry broker routes by the current assignment.
- **`not_found` is retried, but only for 5 s.** A broker learns its streams from
  the control plane (every 2 s by default), so one promoted a moment ago
  reports the stream it is about to serve as missing. Past a couple of syncs the
  stream really is missing, and a large attempt budget should not hide that.
- **`publish` reconnects only when the broker is going away.** A coded answer
  means the broker is up; only `draining`, or no answer at all, replaces the
  client.
- A subscribe, cache watch or group request whose redirect target answers
  `shard_unavailable` or `draining` goes back to the entry broker once.
- A cache request (`cache_put`, `cache_get`, `cache_delete`, `counter_add`,
  `counter_get`) goes to the key's owner, learned once per cache from
  `shard_owners`, or through the entry broker, which forwards. An owner that
  fails is forgotten. A write is then sent through the entry broker only if the
  owner said it applied nothing, as a publish is; a read is asked again. Both
  follow the policy's attempts, backoff and deadline, re-routes included.
- A cache stream that ends is opened again by the client, with a backoff between
  tries (up to 5 s, or 30 s after an authentication failure), for as long as its
  connection lives. Meanwhile its requests go to the client's other cache streams.
  With none open, a request waits up to 1 s for the first one to open again and
  then fails, saying nothing was sent. A write that had gone out when the stream ended is not
  sent again: it fails with an error `outcome_unknown` accepts.
- Opening a subscription (`subscribe`, `subscribe_from`, `subscribe_shard`,
  `subscribe_sharded`)
  retries a `retry` or `retry_after` refusal with the policy's attempts and
  backoff, as a publish does. A `fatal` one is returned at once.

A broker that predates error codes sends prose, and the client falls back to
what it did before codes: only a credential failure (and a subscribe offset
retention has passed) is terminal, and everything else is retried, **including
"not found"** and errors it has never seen, because a wasted attempt is a
cheaper mistake than a lost operation. Such a peer never triggers the immediate
reroute.

One imprecision: a publish that the entry broker forwarded to an owner that was
fenced comes back as `shard_unavailable` with reason `not_ready`, not `fenced`,
because the broker-to-broker answer does not say which. The class, `retry`, is
right either way.

## Consistency, from the client's side

Set per stream on the control plane, not on the client.

- **`Leader`**: acknowledged once the owning broker has it durably. Fast, and
  loses whatever it had not yet replicated if that broker's storage is lost.
- **`Quorum`**: acknowledged once a majority of the replica set holds it. A
  publish that cannot reach a majority comes back as `quorum_timeout`, retry
  class `outcome_unknown`. That is not the same as "it failed": the record may
  be on disk and may yet reach a majority. `publish` returns it; let
  `publish_at_least_once` resend if duplicates are acceptable, or use an
  idempotent producer, which resends without the duplicate.

**`DeliveryGuarantee` (`AtMostOnce` / `AtLeastOnce`) is declared on a stream and
not enforced by any broker.** Do not rely on it. What you get is what this page
and `semantics.md` describe.

## Errors you should expect

| What you see | What it means | What to do |
| --- | --- | --- |
| `BrokerError` with `forbidden` | The token lacks the permission | Fix the credential. Not retried |
| `AuthError` | The token provider failed or timed out, or the broker refused the credential | Fix the provider or credential. Not retried; the next operation asks the provider again |
| `BrokerError` with `not_found` | This broker does not know it *yet*, or at all | Retried for you for 5 s |
| `BrokerError` with `quorum_timeout` (`outcome_unknown`) | `Quorum` could not reach a majority in time | Unknown, not failed. Resend only if duplicates are acceptable, or use an idempotent producer |
| `BrokerError` with `shard_unavailable` | The shard is between owners, or its owner is not ready | Retried for you; a cached owner is dropped at once |
| `no eligible leader` / owner unavailable | No replica holds the log, so the shard is unavailable rather than served empty | Wait for the broker to return; only an operator can abandon the log |
| `shard is owned by …` (`NotLeaderError`) | You used `Connection`, not `Client` | Follow it, or use `Client::subscribe` |
| `gave up after … attempt(s)` | The attempts or the deadline ran out. The cause is in the same error | No broker answered: check the network. `shard_unavailable`: the shard has had no leader for that long |
| `no cache stream to the broker is open` | The client's cache streams ended and could not be opened again yet | Nothing was sent, so send it again. The reason is in the message |

## Trying it on three brokers

The cluster harness runs a real three-broker cluster with a control plane:

```bash
task cluster:failover
```

It starts three brokers, configures a `Quorum` stream, connects a client with
**one** address, shows it discovering the other two, kills the broker that
acknowledged the writes, and reads every record back from the broker that took
over. `crates/testing/felix-cluster/tests/` uses the same harness, and those tests are
the worked examples for everything on this page.
