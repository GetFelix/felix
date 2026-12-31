---
title: "Python Client"
description: "Installing and using the Felix Python client: both surfaces, streams, queues, cache watches, multi-shard consumption, and the failure modes worth writing code for."
---

`felix` is a binding over the Rust client. Reconnection,
redirect-following, retry classification and offset bookkeeping live in
`felix-client` and are shared, so Python gets the same failover behaviour as
Rust. See
[Choosing a Client](/clients/overview/) for why that choice was made and
what the conformance suite does about it.

## Installing

```bash
pip install felix-client==0.8.1
```

This page describes the 0.8 API. A 0.8 broker refuses a 0.7 client, so install
0.8.0 or later.

Wheels ship compiled, one per platform, for every Python from 3.9 up, so
installing needs no Rust toolchain. Linux (x86-64 and arm64), macOS (Intel and
Apple silicon) and Windows x86-64 are covered; anything else builds from the
sdist and does need one.

Building from the repository needs a Rust toolchain either way:

```bash
pip install ./crates/sdk/felix-python
```

## Two surfaces

Both wrap the same Rust client and fail over identically. Pick by how your
application is already written; performance is the same.

| | `Client` | `AsyncClient` |
| --- | --- | --- |
| Calls | block, GIL released | awaitable |
| Subscriptions | `for event in events` | `async for event in events` |
| Suits | threads, `asyncio.to_thread`, scripts | an existing event loop |

```python
import felix

with felix.Client("127.0.0.1:5000", tenant_id="t1", token=tok) as client:
    client.publish("t1", "default", "events", b"hello")
```

```python
import felix


async def main(tok):
    async with await felix.AsyncClient.connect(
        "127.0.0.1:5000", tenant_id="t1", token=tok
    ) as client:
        await client.publish("t1", "default", "events", b"hello")
```

`tok` is a Felix token; [Getting and refreshing a
token](#getting-and-refreshing-a-token) covers where it comes from and how a
client that outlives it gets the next one. These examples pass one and no
`token_provider`, so the client holds it until it expires: streams opened after
expiry, including the ones a reconnect opens, are refused.

### Getting and refreshing a token

A token lasts 15 minutes by default, and the broker checks it each time a stream
authenticates, including the streams a reconnect opens. [Getting a
token](/clients/overview/#getting-a-token) covers where one comes from. A
process that outlives one gives `Client`, `AsyncClient.connect` and
`with_identity` a `token_provider`, and the client asks it for a token when it
needs one. It asks lazily: when no token is held, when the held one has passed
two thirds of its life, or when a broker has just refused it (one refetch per refused stream, retried only if the provider returns a different token, then the operation fails with the auth error). If a fetch fails
while the held token is still valid, the client keeps using that one and
asks again about five seconds later.

The provider is a callable that takes no arguments and returns the token as a
`str`, passed as `token_provider=`; `token=` is then optional, so leave it out
to have the first connect call the provider (`None` or `""` counts as none), or
pass a token you already hold to have it used first.

**When it is called.** The client calls it when a stream is about to
authenticate and it holds no token, the held one is due for replacement, or a
broker just refused it. An idle client makes no calls, and there is no timer. The client never runs
two calls at once: streams that open together wait on one and share its token.
That is also what makes it safe to rotate a refresh token inside the provider.
`with_identity` authenticates its streams before it returns, so it calls the
provider when no valid token is held.

**Threading.** On `Client`, a plain function runs on a Felix worker thread, with
the GIL, and never on a thread that is waiting on the broker. Blocking in it is
fine, though it delays the streams waiting for the token. An `async def` runs on
that same worker thread with `asyncio.run`, on a fresh event loop of its own, so
do not use an object bound to another loop in it (an `aiohttp` session, say).
The provider can be called while your own event loop is blocked in a synchronous
call, because it does not depend on that loop.

**Failure.** The provider fails when it raises, returns something that is not a
non-empty string, or does not answer within 30 seconds. While the held token is
still valid the client keeps it and asks again about five seconds
later. Otherwise the operation that needed the token fails with
`AuthError` carrying the provider's message unchanged. A provider failure is
final for that operation: it is not retried, because each call can rotate a
refresh token. The next operation asks again. The 30 second timeout fails the
operations waiting on the call, but the call itself keeps running: the client
never starts a second one while it is outstanding, the next refresh joins it,
and a late answer is used. The message is the exception's `str()`, or its type
name when that is empty. A `str` that is not valid UTF-8 counts as not a string.

**Cancellation.** On `AsyncClient` the provider's task is cancelled at the 30
second timeout and when the client, its `with_identity` handles and its open
subscriptions and in-flight calls are all gone; closing a client while a
subscription or call still uses the token source does not cancel it. A provider
that ignores it still works: it is not called again while pending, and its late
answer is used. The provider sees an `asyncio.CancelledError` at its current
`await`, so a `finally` block can release a connection. Let it propagate: the
cancelled call counts as a failed fetch, and the next fetch calls the provider
again. If the loop is already closed there is nothing to cancel. On `Client`
the provider is your Python code running on a thread and cannot be cancelled,
so it is joined, and an `async def` run there with `asyncio.run` is joined the
same way. Give a blocking provider its own timeout
(`urllib.request.urlopen(..., timeout=20)`) so it returns before the client
gives up on it.

**Async variant.** `AsyncClient` takes an `async def`, or any callable that
returns an awaitable (a lambda or decorator around one). Whatever the provider
returns is awaited; a `str` returned directly is a failure (`AuthError`), since
a plain function belongs on `Client`. A non-callable raises `TypeError` at
`connect` or `with_identity`. The coroutine is awaited on the event loop that
was running at `connect` or `with_identity`, so a session bound to that loop
works. That loop is captured once and must outlive the client, every
`with_identity` handle and their subscriptions; after it closes, calls that need
a token fail with "the event loop the token provider was bound to is closed".
While that loop is blocked, for instance in a synchronous call, the provider
cannot run and the stream waits for it, up to the 30 seconds.

The example below does the control plane calls with `urllib` and keeps the
rotating refresh token. The refresh token works once: every refresh returns a
replacement, so the provider stores it before it returns. A 401 or 403 means the
chain ended or was revoked, so the provider exchanges a current IdP token from
`get_oidc_token` instead. It does the same when the last answer carried no
refresh token, which happens when the issuer turned refresh off for its tokens
(see [Getting a token](/clients/overview/#getting-a-token)). If that exchange
fails too, the client keeps the last token until it expires.
`urllib` raises `HTTPError` with the status in its message, so that is what the
provider's failure says.

```python
import json
import urllib.error
import urllib.request

import felix

CONTROLPLANE = "https://controlplane:8443/v1/tenants/t1"


def post_json(path, body, bearer=None):
    headers = {"Content-Type": "application/json"}
    if bearer:
        headers["Authorization"] = f"Bearer {bearer}"
    request = urllib.request.Request(
        CONTROLPLANE + path, data=json.dumps(body).encode(), headers=headers
    )
    # Under the client's 30 s, so a hung request fails as itself.
    with urllib.request.urlopen(request, timeout=20) as response:
        return json.load(response)


def connect(get_oidc_token):
    def exchange():
        return post_json(
            "/token/exchange",
            {"requested": ["stream.publish"], "resources": ["stream:t1/default/*"]},
            bearer=get_oidc_token(),
        )

    minted = exchange()
    refresh_token = minted.get("refresh_token")

    def refresh():
        """The next tokens, or None once the chain has ended or was revoked."""
        try:
            return post_json("/token/refresh", {"refresh_token": refresh_token})
        except urllib.error.HTTPError as err:
            if err.code in (401, 403):
                return None
            raise

    def fetch_token():
        nonlocal refresh_token
        minted = (refresh() if refresh_token else None) or exchange()
        refresh_token = minted.get("refresh_token")
        return minted["felix_token"]

    return felix.Client(
        "127.0.0.1:5000",
        tenant_id="t1",
        token=minted["felix_token"],
        token_provider=fetch_token,
    )
```

With `AsyncClient` the provider is an `async def`. Use an async HTTP client
such as `aiohttp` for it. The loop stays free without a thread, and when the
client cancels the provider the request stops with it. A blocking call moved to
`asyncio.to_thread` would keep running after the cancel.

The `aiohttp` session has to outlive everything that can call the provider, so
the example is an async context manager that closes the session after the
client block, on every path. Open subscriptions and `with_identity` handles
inside that block: one that outlives it keeps the provider alive with a closed
session. `raise_for_status=True` makes a failed call raise with the status in
the message, and the session timeout stays under the client's 30 seconds. Here
`get_oidc_token` is an `async def` too, since fetching an IdP token is a
network call.

```python
import contextlib

import aiohttp

import felix

CONTROLPLANE = "https://controlplane:8443/v1/tenants/t1"


@contextlib.asynccontextmanager
async def connect_async(get_oidc_token):
    timeout = aiohttp.ClientTimeout(total=20)
    async with aiohttp.ClientSession(raise_for_status=True, timeout=timeout) as session:

        async def post_json(path, body, bearer=None):
            headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
            async with session.post(CONTROLPLANE + path, json=body, headers=headers) as response:
                return await response.json()

        async def exchange():
            return await post_json(
                "/token/exchange",
                {"requested": ["stream.publish"], "resources": ["stream:t1/default/*"]},
                bearer=await get_oidc_token(),
            )

        minted = await exchange()
        refresh_token = minted.get("refresh_token")

        async def refresh():
            """The next tokens, or None once the chain has ended or was revoked."""
            try:
                return await post_json("/token/refresh", {"refresh_token": refresh_token})
            except aiohttp.ClientResponseError as err:
                if err.status in (401, 403):
                    return None
                raise

        async def fetch_token():
            nonlocal refresh_token
            minted = (await refresh() if refresh_token else None) or await exchange()
            refresh_token = minted.get("refresh_token")
            return minted["felix_token"]

        async with await felix.AsyncClient.connect(
            "127.0.0.1:5000",
            tenant_id="t1",
            token=minted["felix_token"],
            token_provider=fetch_token,
        ) as client:
            yield client


async def main(get_oidc_token):
    async with connect_async(get_oidc_token) as client:
        await client.publish("t1", "default", "events", b"hello")
```

`with_identity` takes the same argument, so a gateway can give each user a
handle that renews its own token: `client.with_identity("t1",
token_provider=fetch_token)`. A handle with no `token` calls the provider for
its first stream.

## Ctrl+C

Ctrl+C interrupts a blocking `Client` call: on the main thread the call raises
`KeyboardInterrupt` within about 100 ms, and `with` blocks close as they do for
any exception. Your own signal handlers run during the wait too: one that
returns lets the call go on, and one that raises ends it the same way. Keep a
handler to setting a flag or raising. The interrupted call stays paused until the
handler returns, so a handler that calls back into Felix can hang: during an
outage the paused call can hold the client's reconnect lock, and any other call on
the same `Client` waits for it. The same goes for `next_event()`, `recv()`,
`positions()` or `resume_offsets()` on the handle being read, `offset()` or
`done()` on the `Handed` being awaited, and any method of a producer that is
closing or waiting on a full queue. Closing the subscription being read is safe.

Calls on other threads are not interrupted, because Python runs signal handlers
on the main thread only; `close()` a subscription or watch to wake its reader.

What an interrupted call leaves behind:

| Call | After `KeyboardInterrupt` |
| --- | --- |
| `next_event`, `recv`, iteration | The handle stays usable and the next call returns what this one would have. `positions()`, `resume_from` and `resume_offsets()` do not count it until then. |
| `group_poll`, a sharded group's `poll` | The broker ends a waiting poll once its request stream closes, so later records are not claimed for it. Nothing is nacked; a record already claimed before the cancel is held until its visibility timeout, using one delivery attempt. |
| Publishes, commits, cache and counter writes, settles | Outcome unknown, as after a timeout: it may have been applied, and sending it again may apply it twice. |
| `handed.offset()`, `handed.done()` | The answer is still there to read. |
| `producer.close()`, leaving `with client.producer()` | The close carries on, and a second close waits for it. |

Python raises `KeyboardInterrupt` between two instructions, so a Ctrl+C that
lands just as a call returns can discard the value it returned. Keep the offset
of the last record you handled if that matters.

Leaving a `with client.producer()` block waits for the batches handed over, which
during an outage can be a long time. Press Ctrl+C again to stop waiting.

`AsyncClient` waits in asyncio. `asyncio.run` turns Ctrl+C into a cancellation of
your task and then raises `KeyboardInterrupt`, and a cancelled call leaves things
as the table says. A record or change that arrives just as a read is cancelled can
be discarded, so keep the offset of the last one you handled.

## Connecting

```python
import felix

felix.Client(
    addrs,                    # "host:port", or a list of them
    tenant_id="t1",
    token=tok,                # or token_provider=fn; see above
    server_name="localhost",  # the name the broker's certificate carries
    ca_file=None,             # trust a specific CA; omit for the system store
    client_cert_file=None,    # present a client certificate; needs client_key_file
    client_key_file=None,     # the private key for client_cert_file
    offer_alpn=False,         # offer the felix/1 ALPN
    reconnect_attempts=None,      # None is 5, and waits out a failover
    reconnect_deadline=None,      # seconds across all attempts; None is no ceiling
    reconnect_backoff=None,       # seconds before the first retry; None keeps 0.2
    reconnect_max_backoff=None,   # longest wait in seconds; None keeps 2
    publishers=None,          # True: events say who published them
    timestamps=None,          # True: events carry the broker's append time
    record_headers=None,      # False: do not offer record headers; None keeps them on
    tuning=None,              # a felix.ClientTuning; see below
)
```

The `reconnect_*` options are covered under [Reconnecting](#reconnecting).
`AsyncClient.connect` takes the same options.

One reachable address is enough. The client discovers the rest of the cluster
and will use brokers it was never told about. It is built on the Rust
`Client`, so it works the same against a single broker.
[Connecting to a cluster](#connecting-to-a-cluster) says what it does with
several.

Give a name rather than an IP where you can. The client resolves a name again
whenever no broker it knows answers, which is how it gets back in after a
rollout has moved every broker at once. A name that does not resolve when
you connect raises `ValueError`.

TLS is always on. QUIC has no unencrypted mode, so there are two trust
choices: the platform trust store, or an explicit `ca_file` for a self-signed
development broker. There is no "skip verification" switch. It would silently
turn a secure deployment insecure, and a CA file covers development without it.

`offer_alpn=True` makes the client offer the `felix/1` ALPN, which a broker
running with `FELIX_TLS_REQUIRE_ALPN=true` insists on. It is off by default
because a broker older than ALPN support refuses a client that offers it.

A broker started with `FELIX_TLS_CLIENT_CA` refuses a client that does not present a certificate from that CA (mutual TLS). Pass the certificate and its key as PEM files. The certificate file holds the leaf first and then any intermediates, and the key file holds one PKCS#8, PKCS#1 or SEC1 key:

```python
import felix

with felix.Client(
    "felix-0:5000",
    tenant_id="t1",
    token=tok,
    ca_file="ca.pem",
    client_cert_file="client.pem",
    client_key_file="client.key",
) as client:
    client.publish("t1", "app", "events", b"hello")
```

Give both or neither. A missing file, a file that is not PEM, a key that does not match the certificate, or only one of the two raises `ValueError` naming the problem. `AsyncClient.connect` takes the same two options. [Auth and TLS](/clients/auth-and-tls/) compares the options across clients.

### Events that say who and when

Two options add a field to every event, and to every consumer-group record:

```python
import felix

with felix.Client(
    "felix-0:5000", tenant_id="t1", token=tok, publishers=True, timestamps=True
) as client:
    with client.subscribe("t1", "app", "orders") as events:
        for event in events:
            print(event.publisher, event.timestamp_micros)
```

`event.publisher` is the principal the broker accepted the write from, the
subject of the publisher's token. It says nothing about who wrote the payload.
`event.timestamp_micros` is when the shard's leader appended the record, in
microseconds since the Unix epoch, by that broker's clock. Both are `None`
unless you asked for them, and `timestamp_micros` is `None` on an in-memory
stream, which stores no time. `GroupRecord` has the same two fields. They are
off by default because they add bytes to every event. `offset_for_time` works
either way.

### Tuning connections and queues

Most applications never need this. When one does, pass a `ClientTuning`. Every
argument is optional and keeps the Rust client's default when left out:

```python
import felix

tuning = felix.ClientTuning(
    publish_conn_pool=4,                  # connections that carry publishes
    client_sub_queue_capacity=4096,       # items each subscription queues for you
    client_sub_queue_policy="block",      # "drop_new" (default), "block" or "drop_old"
    broker_sub_queue_capacity=256,        # batches the broker queues per subscription
    connect_timeout=5.0,                  # seconds for one broker connect
)
client = felix.Client("felix-0:5000", tenant_id="t1", token=tok, tuning=tuning)
```

The groups, and the arguments in each:

- **Publishing:** `publish_conn_pool`, `publish_streams_per_conn`,
  `publish_queue_depth`, `publish_inflight_bytes`, `publish_shard_streams`, and
  `publish_sharding` (`"hash_stream"`, the default, keeps a stream's publishes
  in order; `"round_robin"` does not).
- **Connections:** `cache_conn_pool`, `cache_streams_per_conn`,
  `event_conn_pool`, `cluster_conn_pool`, `cluster_streams_per_conn`,
  `event_router_max_pending`.
- **QUIC windows, in bytes:** `event_conn_recv_window`,
  `event_stream_recv_window`, `event_send_window`, `cache_conn_recv_window`,
  `cache_stream_recv_window`, `cache_send_window`.
- **Queues:** `client_sub_queue_capacity` and `client_sub_queue_policy` for the
  queue between the connection and your code, and `broker_sub_queue_capacity`
  for the one on the broker. With `"drop_new"` a full queue drops the arriving
  record, and the gap shows in the offsets; `"block"` stops reading the stream
  until you catch up, so the broker's queue for you fills and its own policy
  applies; `"drop_old"` drops the oldest queued live record to keep the newest.
  The broker clamps its capacity to its own maximum, and
  `Subscription.queue_capacity` reports what it granted.
- **Limits:** `max_frame_bytes` (the largest frame the client reads),
  `ack_on_commit` (ask the broker to answer after the write; slower),
  `connect_timeout` and `finish_timeout` (seconds).

Durations (`connect_timeout`, `finish_timeout`) are in seconds, and must be positive. A count or size below 1 raises `ValueError`, except `publish_shard_streams`,
where 0 puts every publish on the pool.

### Acting for many users

A gateway serving many users can hold one client and give each user a client
that shares its connections:

```python
with client.with_identity("t1", alice_token) as alice:
    alice.publish("t1", "app", "alice-feed", b"hello")
```

Every stream `alice` opens authenticates with her token, so the broker checks
her requests against her grants, not the gateway's. She follows moved shards
and failed brokers like any client, over the gateway's connection to each
broker. A fixed token stays until it expires; pass `token_provider` instead
to renew it. `AsyncClient.with_identity` is the same, awaited. The limits and the
certificate-bound token rules are the Rust client's; see
[Acting for many users](/clients/rust/#acting-for-many-users).

## Connecting to a cluster

See [Every client is a cluster client](/clients/overview/#every-client-is-a-cluster-client).

```python
import felix

with felix.Client(
    ["felix-0:5000", "felix-1:5000", "felix-2:5000"],
    tenant_id="t1",
    token=tok,
) as client:
    client.publish("t1", "default", "events", b"hello")
```

`AsyncClient.connect` takes the same list. These are seeds: the client asks
whichever answers which brokers exist and adds them, and it keeps your seeds
whatever the answer, so a stale one cannot leave it worse off. List more than
one so the first connection survives a seed being down.

- **A broker fails.** A publish waiting on it fails once the connection has been
  silent for the idle timeout (6 s by default), with the connection already
  rebuilt from the brokers that remain. `publish` raises; the next call goes to
  a live broker. An at-least-once publish resends instead, and may duplicate
  ([At-least-once may duplicate](#at-least-once-may-duplicate)).
- **A shard moves.** Publishes go to the broker that now leads it, and a
  subscription follows it ([Subscribing](#subscribing)).
- **A subscription's broker fails.** On a durable stream it resubscribes from
  the offset after the last one it delivered, and where it cannot it raises
  rather than ending as though the stream had finished.
- **Knobs.** [Reconnecting](#reconnecting) sets the attempt count, a deadline and the backoff. `client.refresh_topology()` asks the broker in use for the cluster's brokers again and returns how many it named (it raises against a broker that predates discovery), and `client.connections_per_node()` lists the connections held to each broker. `client.endpoints()` (awaited on `AsyncClient`) lists the brokers it would try, discovered
  ones included.

### Reconnecting

Publishes, opening and following subscriptions, commits, `publish_if`, state reads, cache calls and consumer-group calls retry under these options. A read, and a group describe or dead-letter listing, retries on any error that is not terminal. A write, including a group poll, which claims records, retries only on a broker's retryable refusal, which says nothing was applied, so a write that may have applied is never sent twice. The deadline covers re-routes and, for a call over every shard of a stream, all its shards together. Four options tune the retrying, and all default to the Rust client's own policy.

- **Attempts** is how many times a call tries to reach a broker before it gives up. Each attempt tries every broker the client knows. The minimum is 1. Left unset, it is 5, and a call also waits out a failover: when it is refused because its shard has no leader ready, or because its broker is shutting down, it is retried for 30 s, or until the deadline if that comes first, however many attempts that takes. The broker applied nothing, so no write is repeated. A stream with no broker assigned gets only the 5 attempts, because a stream that does not exist gives the same answer. Set it to any number, 5 included, and a call makes only that many attempts.
- **Deadline** is a ceiling on one call across every attempt and every wait between them. It is off by default. A publish ends by it: asking how many shards the stream has, every attempt and every wait count. A publish still waiting for the broker's answer then fails with an unknown outcome, because the broker may have the record. Every other call, and an idempotent producer, checks the deadline between attempts, before each backoff sleep, so it can last the deadline plus one attempt's own timeout. Attempt counts alone do not bound time: five attempts against a broker that takes its full publish timeout to answer is minutes. With or without a deadline, the client stops waiting for a broker that stays connected and never answers after 30 s, both for a publish and for the `Auth` that opens each stream.
- **Backoff** is the ceiling of the first wait between attempts. It doubles each attempt up to the max backoff, and each wait is a random fraction of its ceiling, so every client of a cluster does not retry in step. The default is 200 ms.
- **Max backoff** is the longest any one wait can be. The default is 2 s. Every wait is capped at it, even when the backoff is larger. A wait the broker asks for that is longer than this is returned to the caller instead of slept on.

Pass them as `reconnect_attempts` (an int), `reconnect_deadline`, `reconnect_backoff` and `reconnect_max_backoff` (seconds, floats) to `Client(...)` or `AsyncClient.connect(...)`. The attempt count must be at least 1; each time must be above 0 and at most one year (every wait is capped at the max backoff, even when the backoff is larger). Anything else, including an int too large for a machine word, raises `ValueError`.

```python
import felix

with felix.Client(
    ["felix-0:5000", "felix-1:5000", "felix-2:5000"],
    tenant_id="t1",
    token=tok,
    reconnect_attempts=10,
    reconnect_deadline=30.0,
    reconnect_backoff=0.25,
    reconnect_max_backoff=4.0,
) as client:
    try:
        # Over within 30 s, retries included. Raises the last error if none worked.
        client.publish("t1", "default", "orders", b"hello", at_least_once=True)
    except felix.FelixError as err:
        print(f"publish gave up: {err}")
```

A deadline shorter than one attempt's own timeout means no retry happens: the first attempt spends the whole budget and the call returns after trying once. Set it to cover at least one attempt plus the backoff you can afford, and leave it off if you would rather wait out a failover. A client from `with_identity` inherits both.

The Rust page covers [clusters](/clients/rust/operations/#clusters) in full. [Building Resilient Clients](/clients/resilient-clients/) shows reconnection, token refresh, retries, resuming and shutdown side by side in every language.

## Publishing

```python
client.publish("t1", "default", "orders", payload)                      # acked
client.publish("t1", "default", "orders", payload, ack="none")          # fire and forget
client.publish("t1", "default", "orders", payload, key=customer_id.encode())  # routed
```

`ack` selects what the broker must have done before the call returns:
`"per_message"` (the default), `"per_batch"`, or `"none"`, which promises
nothing and does not wait to find out.

An acked `publish` returns the offset the record landed at, or `None` when the
broker acknowledged it before writing it (an in-memory stream), the stream has no log, or the broker is too old to say.
`"none"` always returns `None`. Only the broker that owns the shard
acknowledges before writing; a publish forwarded through another broker is
answered after the write and has its offset, so one stream can return both.

### The routing key decides the shard

**Without a key every record lands on shard 0**, so a multi-shard stream
behaves like a single-shard one. If you created a stream with several shards to
get throughput, and you are not passing a key, you are not getting it.

```python
import json

for order in orders:
    client.publish(
        "t1", "default", "orders",
        json.dumps(order).encode(),
        key=order["customer_id"].encode(),
    )
```

Records sharing a key share a shard and stay ordered with respect to each
other. Records with different keys do not, once a stream has more than one
shard. A consumer needing total order wants a single-shard stream.

### At-least-once may duplicate

By default a publish whose outcome was ambiguous (the broker may or may not
have written it before the connection went) is **reported, not re-sent**,
because nothing downstream can tell two copies apart.

```python
client.publish("t1", "default", "orders", payload, at_least_once=True)
```

That is the opt-in. The record is then certain to land and **may land twice**.
With a `key` it is re-sent to the key's shard, so a duplicate lands next to the
original. For at-least-once *without* the duplicate, use an
[idempotent producer](#idempotent-producers).

### Publishing to a named shard

`publish_on_shard` sends a batch to a shard you name instead of hashing a key,
for a producer that does its own partitioning:

```python
offset = client.publish_on_shard("t1", "default", "orders", 2, [b"a", b"b"])
```

The batch is one frame and the call returns the first record's offset, or `None`
as `publish` does. A shard the stream does not have is refused with
`invalid_request` and nothing is written. Like `publish`, it is not idempotent:
a failure that may have applied is reported, not re-sent. `AsyncClient.publish_on_shard` is a coroutine.

### Batches

`publish_batch` sends several payloads as one frame to one shard. With a `key` they go to the shard the key hashes to, and without one to shard 0. It returns the first record's offset, or `None` as `publish` does. An empty list raises `ValueError`:

```python
first = client.publish_batch("t1", "default", "orders", ticks, key=customer_id.encode())
```

`publish_records` takes `(key, payload)` pairs, splits them by shard and sends each shard's records to its owner. Failure is per shard and does not raise: the report says which records each piece held, and a failed piece does not stop the others.

```python
report = client.publish_records(
    "t1", "default", "orders",
    [(order.customer_id.encode(), encode(order)) for order in orders],
)
if not report.ok:
    for piece in report.shards:
        if piece.error is not None:
            print(f"shard {piece.shard} refused", piece.records, piece.error)
    retry(report.failed_records())
```

Each `ShardPublish` has the `shard`, the `records` positions (in the order you passed) it held, the `offset` its first record landed at, and `error`, the exception a raising call would have thrown. A piece is all or nothing. Without `at_least_once` a piece that may have been written is not sent again, so no record lands twice. With `at_least_once=True` such a piece is re-sent after the reconnect backoff, and a record may land twice. There is no order between shards, and none across two calls unless you wait for the first.

### Idempotent producers

This gives you at-least-once *without* the duplicate. `client.producer()` asks the broker for a
producer id and returns a `Producer`. It numbers its batches per shard, and the
shard's leader answers a number it already holds from memory instead of
appending, so a batch that got no answer can be sent again and lands once, across
reconnects and leader changes.

```python
with client.producer() as producer:
    offset = producer.publish("t1", "default", "orders", b"a")
    producer.publish_batch("t1", "default", "orders", [b"b", b"c"], key=b"customer-7")
    producer.publish_batches("t1", "default", "orders", [[b"d", b"e"], [b"f"]])
```

- `publish` and `publish_batch` take one sequence whatever the batch size and
  return the first record's offset, or `None` when the leader reported none.
  `key=` picks the shard as for `Client.publish`; without one the batch goes to
  shard 0. `publish_batches` sends several batches to shard 0 under consecutive
  sequences, and keeps them in flight together against a broker that pipelines.
- **An error leaves the batch in doubt.** Any error but `PublishRefusedError`
  means the sequence has not advanced and the batch may have landed. Call again
  with **the same payloads and key**: it goes out under the same sequence and
  lands once. A different batch raises without being sent until the first one
  settles. After `publish_batches` fails, the batches already acknowledged stay
  acknowledged; call again with the same batches to send only the rest.
  A single batch refused because there is
  [no room to store it](/clients/errors/#error-codes) is the
  exception: it is not held, and the next call may send anything.
- **`OutcomeUnknownError` can hide a refusal.** The producer retries inside a
  call. If one attempt may have landed and the next is refused, the call raises
  `OutcomeUnknownError`, and the next call raises the `PublishRefusedError`.
  The batch may still be in the log.
- **A refusal ends the producer on that stream.** `PublishRefusedError` means the
  broker will not append and a re-send cannot mend it. `err.reason` is
  `sequence_gap` (`err.expected` is the sequence it wanted), `unknown_producer`,
  `sequence_expired`, `sequence_reused`, `offset_mismatch` (`err.tail`) or
  `not_leader` (`err.node_id`, `err.addr`). Every later call on that stream
  fails with the same reason. Decide whether the last batch landed, then start a
  new producer, or call `abandon_in_doubt(tenant, namespace, stream)`, which
  numbers the stream afresh under a new id (every sequence on the stream
  restarts, whether or not a batch was in doubt). **A batch given up that way may land
  twice**, because it may have been appended before.
- **Cancelling does not cancel the send.** Once a call has handed its batch to
  the producer it is sent whether or not anyone waits. After a Ctrl+C, a
  cancelled asyncio task or a `wait_for` that times out, **do not send the batch
  again**: it would be a new batch, written as well. If it ends in doubt the
  producer settles it itself before the shard's next batch. If the next call is
  instead refused with a `FelixError` saying "failed without a definite answer",
  send the interrupted batch again then. Use `hand_off_batch` when you need to
  know how it went: the `Handed` keeps the answer. A call cancelled before the
  hand-off sent nothing.
- Calls reach the broker in the order they were handed over. Await each call
  (or call from one thread) when order matters; calls started together, as with
  `asyncio.gather`, have no order between them.
- `producer.id` is the id the broker assigned, and `producer.id_for(tenant,
  namespace, stream)` the id a stream's batches go out under, which differs after
  `abandon_in_doubt`.
- `close(timeout=None)` waits for the batches already handed over, then stops;
  a second close waits for the first to finish, then does nothing. After it every publish raises `FelixError`. A close
  that times out raises, the producer stays closed, and a batch already sent may
  still land. The timeout also bounds the wait behind a publish that is parked on
  a full queue during an outage; if that wait runs out the producer is still open
  and the error says so. Leaving a `with` or `async with` block closes without a
  timeout, so during an outage it waits until the batches handed over are
  answered; call `close(timeout=...)` first to bound it. A close interrupted by
  Ctrl+C or cancelled carries on.

```python
import time

import felix

with client.producer() as producer:
    for attempt in range(1, 6):
        try:
            offset = producer.publish("t1", "default", "orders", payload)
            print(f"published exactly once at {offset}")
            break
        except felix.PublishRefusedError as err:
            # The shard refuses this producer: sending the same batch again
            # will not change that.
            raise RuntimeError(f"the broker refused the producer: {err.reason}") from err
        except felix.FelixError as err:
            # In doubt: the same call again is safe, and lands once.
            if attempt == 5:
                raise
            print(f"publish in doubt; sending the same batch again: {err}")
            time.sleep(1)
```

`AsyncClient.producer()` is a coroutine returning an `AsyncProducer`, which has
the same methods as coroutines (`id_for` included, so it never blocks the event
loop) and is an `async with` block.

### Handing a batch off without waiting

`publish_batch` returns after the leader answers. When you need calls to reach the leader in order but not to wait for each answer, `hand_off_batch` returns once the batch is queued on the producer and gives you a `Handed` to read the answer from later:

```python
batches = [[b"a1", b"a2"], [b"b1"], [b"c1", b"c2", b"c3"]]

with client.producer() as producer:
    handed = [
        producer.hand_off_batch("t1", "default", "orders", batch)
        for batch in batches
    ]
    # Sent in the order handed off. Read each answer when you want it.
    offsets = [pending.offset() for pending in handed]
```

`offset()` returns what `publish_batch` returns and raises what it would have raised. `done()` only waits for success. One of them works, once; a read that is interrupted or cancelled does not count. A batch is sent whether or not you wait, so dropping a `Handed` does not cancel it, and a failure shows only when you read the answer. Concurrent `publish_batch` calls promise no order; calls handed off one after another do. `hand_off_batches` and `hand_off_abandon` are the same for `publish_batches` and `abandon_in_doubt`; read them with `done()`. On `AsyncProducer` each is a coroutine returning an `AsyncHanded`, whose `offset()` and `done()` are awaited.

### Record headers

Record headers are named byte values a record carries next to its payload,
such as a trace id or a content type. Pass a dict, a list of `(name, bytes)`
pairs, or a `RecordHeaders`:

```python
import felix

payload = b'{"id": 1}'
order_id = "order-1"
first, second = b"one", b"two"

client.publish(
    "t1", "default", "orders", payload,
    headers={"trace-id": b"4bf92f35", "content-type": b"application/json"},
)

# A header list can repeat a name, and a record can carry its own key.
tagged = felix.RecordHeaders([("tag", b"a"), ("tag", b"b")], key=order_id.encode())
client.publish("t1", "default", "orders", payload, headers=tagged)

# One entry per payload; None leaves that record plain.
client.publish_batch(
    "t1", "default", "orders", [first, second], headers=[{"n": b"1"}, None]
)
```

A subscriber reads them back from `event.headers`, which is `None` for a record without any:

```python
with client.subscribe("t1", "default", "orders") as events:
    for event in events:
        if event.headers is not None:
            print(event.headers.get("trace-id"), event.headers.headers)
```

The key inside `RecordHeaders(key=...)` belongs to the record. It does not
route, unlike `publish(key=...)`, so a call cannot take both:
`headers` with `key` or `at_least_once` raises `ValueError`. Idempotent
producers take no headers. A name that is empty or starts
with `felix.` (reserved for the broker) raises `FelixError`, and so does
publishing headers to a broker that did not accept them; nothing is sent in
either case. `record_headers=False` on the client stops offering headers, and
events then carry none.

## Subscribing

```python
with client.subscribe("t1", "default", "events") as events:
    for event in events:
        handle(event.payload)
```

`start` is `"latest"` (the default), `"earliest"`, or an integer offset: **the
first record you have not seen**, so a resuming consumer passes the offset it
last handled *plus one*.

`next_event(timeout=...)` returns `None` both when the timeout passes and when
the broker has ended the stream; `closed` is `True` only after the second, so
check it to tell them apart. A lost connection is neither: on a durable stream
the subscription resubscribes from the offset after the last one it delivered,
and where it cannot, it raises a `FelixError`.

**A subscription follows its shard when a rebalance moves it.** The old owner
ends it after delivering what it committed and says where to resume; the client
resubscribes on the new owner and iteration carries on. On a durable stream
nothing is repeated or skipped; an in-memory stream resumes at the new owner's
tail.

`subscribe` reads one shard: pass `shard=` for any but shard 0, or use [`subscribe_sharded`](#multi-shard-streams) for all of them. `start_offset` and `live_offset` on the handle say where the subscription began and where live delivery began when it opened, or `None` for an in-memory stream.

The handle also counts what happened to it, readable while another thread is blocked in `next_event`:

| Attribute | Meaning |
| --- | --- |
| `moves` | Times it followed its shard to a new owner. |
| `reconnects` | Times it was reopened after losing its connection. |
| `stream_deleted` | The broker said the stream was deleted. |
| `queue_capacity` | Batches the broker queues for it, as granted, or `None`. |

A rising `reconnects` is the signal that the subscription is riding out broker failures, and `offset` jumps tell you whether it dropped anything. On an `AsyncSubscription` these are plain attributes too, not awaitables.

### Replay from an offset or a time

To replay from an offset, pass it as `start`. `"earliest"` replays everything the shard still holds:

```python
replay = client.subscribe("t1", "default", "orders", start=1200)
```

To replay from a time, `offset_for_time` finds the first offset on one shard whose record was appended at or after a time, given as integer microseconds since the Unix epoch. Subscribe at it to replay from then:

```python
import time

since = (time.time_ns() // 1000) - 3_600_000_000
start = client.offset_for_time("t1", "default", "orders", shard, since)
replay = client.subscribe("t1", "default", "orders", start=start if start is not None else "latest", shard=shard)
```

It returns `None` when nothing is that recent yet, which is why the example falls back to `"latest"`. A time older than every record the shard holds answers with the oldest. Times are the clock of the broker that led the shard at append, so if that clock stepped back the answer is near the first such record rather than exactly it. It needs a durable stream and the `stream.subscribe` permission.

### Reading without subscribing

`read` returns one page of a shard's committed records from an offset, up to an optional `end`, without holding a subscription:

```python
position = 0
while position < end:
    page = client.read("t1", "default", "orders", shard, position, end=end, max_records=500)
    for record in page.records:
        handle(record.payload)
    position = page.next_offset
```

`next_offset` is where the next page starts. Offsets that hold no record are passed over, so it is not always the last offset plus one. `max_records=0` takes the broker's cap. A `from_offset` below what retention kept, or past the tail, raises `CursorError`. Each `StreamRecord` has `offset`, `payload`, `publisher` (when the broker recorded one) and `timestamp_micros`. Only the shard's leader answers, and it needs the `stream.subscribe` permission.

### Subscribing to a range

To export a large range, give `subscribe` an `end`: the offset after the last record you want. The records arrive on the binary event path, and the subscription finishes on its own once it has delivered them:

```python
events = client.subscribe("t1", "default", "orders", start=1200, end=1700)
last = None
for event in events:
    handle(event.payload)
    last = event.offset
if not events.reached_end:
    # It stopped short. Subscribe again from last + 1.
    pass
```

`reached_end` is true once every record below `end` has been delivered. A range below the committed tail is read from disk and never joins fanout. A range past the tail follows live delivery and stops at `end`. Unlike an open subscription, a range is not followed to another broker and does not resubscribe: if the shard moves or the reader falls behind, the read raises or the subscription ends with `reached_end` false, and you subscribe again from the offset after the last event. It needs a durable stream. `AsyncClient.subscribe` takes the same `end`.

### Offsets are how you notice a drop

Under the default policy a full subscriber queue sheds records, so the
publisher never blocks. On a durable stream a reader that falls behind does not lose
records: the broker or this client ends the subscription at the first drop,
and the subscription resubscribes after the last record it delivered,
catching up from the log. A shard reader of a sharded subscription reports the
shard lost and recovered while it does.

On an in-memory stream a subscriber can still silently miss records. On a durable stream every
delivered event carries its log offset, and **a jump in them is a drop**. The
exception is the generation-start record a leader writes when it takes or
reopens the shard, which takes an offset; the next event reports it in `skipped_before`:

```python
import logging

log = logging.getLogger(__name__)

expected = None
with client.subscribe("t1", "default", "events") as events:
    for event in events:
        start = event.offset - event.skipped_before
        if expected is not None and start != expected:
            log.warning("dropped %d records", start - expected)
        expected = event.offset + 1
        handle(event.payload)
```

Write this check even when you do not resume from offsets. It is the only
signal that the queue overflowed.

`event.skip_reason` says why the skipped offsets hold nothing. `"removed"`
covers records the broker never delivers and records retention removed.
`"lost_in_reform"` and `"skipped_by_reform"` follow a re-form, and mean
acknowledged records were lost or may have been. `"unknown"` is a reason a newer broker sent that this client does not name. Group records carry the same
value as `skipped_reason`.

### A consumer that survives a restart

The pattern the offset semantics exist for: checkpoint what you handled, and
resume at the next one.

```python
import logging
import time

import felix

log = logging.getLogger(__name__)


def run(client, checkpoint, handle):
    last = checkpoint.load()             # None on a cold start
    start = last + 1 if last is not None else "earliest"

    while True:
        try:
            with client.subscribe("t1", "default", "events", start=start) as events:
                for event in events:
                    handle(event.payload)
                    checkpoint.save(event.offset)
                    start = event.offset + 1
            return                       # the broker ended the stream
        except felix.ConnectionError:
            # Worth retrying, and the client has already tried other brokers.
            # Resuming from `start` is what makes it lossless.
            log.warning("subscription lost; resuming at %s", start, exc_info=True)
            time.sleep(1)
        except felix.CursorError:
            # Retention discarded the offset. The only recovery is to accept
            # the gap and say so. Silently restarting at the tail would lose
            # records without telling anyone.
            log.error("checkpoint %s is past retention; restarting at earliest", start)
            start = "earliest"
```

`handle` runs before the checkpoint is saved, so a crash between the two
repeats one record instead of losing it. The two `except` clauses recover
differently, which is why they are separate error types.

## Errors you can act on

```python
import felix

try:
    client.publish("t1", "default", "orders", payload)
except felix.ShardUnavailableError:
    retry()          # the shard is moving; nothing was written
except felix.OutcomeUnknownError:
    reconcile()      # it may have been written; resend only if idempotent
except felix.ConnectionError:
    retry()          # worth another attempt, against another broker
except felix.AuthError:
    give_up()        # no amount of retrying grants a permission
except felix.NotFoundError:
    create_stream()  # or wait: a broker promoted a moment ago may not know it yet
```

| Exception | What it means | Retry? |
| --- | --- | --- |
| `ConnectionError` | broker unreachable, the connection died mid-call, or the broker is shutting down (`draining`) | yes, elsewhere |
| `ShardUnavailableError` | nobody can serve the shard right now, usually because it is moving (`shard_unavailable`), or another broker owns it (`not_leader`); nothing was written | yes |
| `OverloadedError` | the broker is shedding load (`overloaded`); nothing was written | yes, after a pause |
| `OutcomeUnknownError` | the write may or may not have happened (`quorum_timeout`, `leadership_lost`, `unacknowledged`, or any error sent as `outcome_unknown`) | only if idempotent |
| `AuthError` | token rejected or revoked, or missing the permission (`unauthenticated`, `forbidden`, `revoked`) | no |
| `NotFoundError` | no such tenant, namespace, stream or cache (`not_found`) | see `retry` |
| `PublishRefusedError` | an idempotent producer's batch was refused and nothing written (`reason`: `sequence_gap`, `unknown_producer`, ...); see [idempotent producers](#idempotent-producers) | no; it ends the producer on that stream |
| `CursorError` | the start offset is not available: retention or a head trim discarded it, or it is past the tail | no; resume from `available` |
| `FelixError` | the base, and anything else (`invalid_request`, `limit_exceeded`, a code this client does not know) | see `retry` |

Every exception derives from `FelixError`, which derives from the built-in `Exception`, so one `except felix.FelixError` catches them all. Directly under it sit `ConnectionError`, `AuthError`, `NotFoundError`, `CursorError`, `ShardUnavailableError`, `OverloadedError`, `OutcomeUnknownError`, `PublishRefusedError` and `CommitError`. `NotOnOwningShardError` and `EventCountError` are subclasses of `CommitError`. `felix.ConnectionError` is Felix's own class, not Python's built-in. [Errors Across Clients](/clients/errors/) maps every broker code and retry class to the type each client raises.

Every exception carries three attributes from the broker:

- `code`: the broker's [error code](https://github.com/GetFelix/felix/blob/main/docs/protocol.md#error-codes),
  such as `"shard_unavailable"` or `"quorum_timeout"`.
- `retry`: what you may do about it: `"retry"`, `"retry_after"`,
  `"redirect"`, `"outcome_unknown"` or `"fatal"`.
- `detail`: a dict of extra facts, such as `{"reason": "fenced"}` for an
  unavailable shard or `retry_after_ms`, or `None`. A request too big for
  one frame is a `limit_exceeded` whose detail is
  `{"reason": "frame_too_large", "limit_bytes": ...}`, the broker's frame
  limit.

The class is picked from `code`, except that an `outcome_unknown` retry class
always makes an `OutcomeUnknownError`: whatever went wrong, "this may have been
written" decides what you do next. When the two disagree, act on `retry`. A
code this client does not know still carries a retry class.

All three are `None` when the broker predates error codes, or when the failure
happened in the client (a lost connection, say). Then the class is chosen from
the message.

### When a start offset is refused

A `CursorError` says where you can resume instead of leaving you to guess:

- `reason` is `"too_old"` (retention or a head trim discarded the offset) or
  `"in_future"` (it is past the tail).
- `requested` is the offset you asked for.
- `available` is the nearest offset that would have worked: the oldest
  retained for `too_old`, the tail for `in_future`. Resuming from it takes the
  smallest gap.
- `trim_headers` is the `bytes` a [head trim](#trimming-a-shards-head) was
  written with, so a reader can tell who trimmed past it. It is `None` when
  retention set the floor.

```python
import logging

import felix

log = logging.getLogger(__name__)

start = 7  # for example, a checkpoint plus one
try:
    with client.subscribe("t1", "default", "orders", start=start) as events:
        ...
except felix.CursorError as refused:
    log.warning(
        "offset %s is %s; resuming at %s (trim headers: %r)",
        refused.requested, refused.reason, refused.available, refused.trim_headers,
    )
    start = refused.available  # accept the gap, then subscribe again from here
```

Never match on the message. It is prose and it will be reworded; match on the
exception type or `code` instead.

## Queues

A queue works differently from a subscription. Records are **pulled**, because
only the consumer knows when it has capacity; each is claimed by one member
until settled; and an unsettled record comes back.

```python
while True:
    records = client.group_poll(
        "t1", "default", "orders", shard, "billing",
        max_records=32,
        wait=5.0,          # long poll; an empty list is an answer, not an error
    )
    for record in records:
        try:
            charge(record.payload)
            client.group_ack("t1", "default", "orders", shard, "billing", record.offset)
        except RetryableError:
            # Back to the queue now, rather than after the visibility timeout.
            client.group_nack("t1", "default", "orders", shard, "billing", record)
```

A nack takes the record, not its offset, because it names that delivery: once
the claim has lapsed and the record has gone out again, the nack is refused
with `stale_claim` rather than taking it from the consumer now holding it.

`record.attempts` counts deliveries **including this one**, so `1` is a first
attempt and anything higher is a redelivery. Use it to tell a retry from a first
try before you do anything expensive or side-effecting:

```python
for record in records:
    if record.attempts > 3:
        quarantine(record)
        # Settle it, so it is not delivered again.
        client.group_ack("t1", "default", "orders", shard, "billing", record.offset)
        continue
    charge(record.payload)
    client.group_ack("t1", "default", "orders", shard, "billing", record.offset)
```

**A group is bound to one shard.** Consuming a multi-shard stream means polling
each shard's group; `stream_shards` says how many there are. Only the shard's leader
serves its group; the client follows the broker's redirect there, including
after a rebalance moves the shard, so any broker address works.

### Dead letters

Once a record passes the attempt bound, the group sets it aside instead of retrying it forever:

```python
for offset in client.group_dead_letters("t1", "default", "orders", shard, "billing"):
    if fixed_the_cause:
        client.group_redrive("t1", "default", "orders", shard, "billing", offset)
    else:
        client.group_discard("t1", "default", "orders", shard, "billing", offset)
```

You can also give up on a claimed record yourself. `group_dead_letter` takes the offset, lists the record among the group's dead letters and finishes it, as the group does once a record runs out of attempts. `group_redrive` puts it back. It needs a broker that supports claim control.

```python
client.group_dead_letter("t1", "default", "orders", shard, "billing", record.offset)
```

### Retrying later

`group_nack_after` hands a record back to be redelivered after a delay, in seconds, instead of at once. It names the delivery like `group_nack`, and a delay of `0` is a plain nack. The broker caps the delay (`FELIX_GROUP_MAX_VISIBILITY_MS`), and until it passes the record still counts against the group's in-flight cap. The delay is the leader's memory, so a failover redelivers the record sooner.

```python
client.group_nack_after("t1", "default", "orders", shard, "billing", record, 30.0)
```

`group_poll` takes `visibility=` (seconds) to set how long that poll's claims stand, instead of the broker's visibility timeout. A broker that cannot honour it refuses the poll rather than claiming for its own timeout.

### Long work

A claim stands for the broker's visibility timeout. A consumer still working on a record asks for more time with `group_extend`, which takes the record and a number of seconds and returns how long the claim now stands. That is less than asked when the broker caps it (`FELIX_GROUP_MAX_VISIBILITY_MS`):

```python
for record in records:
    while not finished(record):
        client.group_extend("t1", "default", "orders", shard, "billing", record, 60.0)
        work_a_while(record)
    client.group_ack("t1", "default", "orders", shard, "billing", record.offset)
```

Like a nack, an extension names its delivery. Once the claim has lapsed and the record has gone out again it is refused with `stale_claim`, even if your worker is still running.

### Creating, moving and deleting a group

A group starts at offset 0 on its first poll unless it was created first. These calls need the `group.manage` permission:

```python
# Left alone if the group already exists, so safe on every start.
position = client.group_create("t1", "default", "orders", shard, "billing", "latest")
print(position.offset, position.moved)

# Replay everything the shard still holds. A start is "latest", "earliest" or an offset.
client.group_seek("t1", "default", "orders", shard, "billing", "earliest")

info = client.group_describe("t1", "default", "orders", shard, "billing")
print(info.committed, info.tail, info.in_flight, info.lag)

# False if there was no such group.
existed = client.group_delete("t1", "default", "orders", shard, "billing")
```

`group_create` and `group_seek` return a `GroupPosition`: the offset the group resumes from, and `moved`, which is `False` when `group_create` found the group already there. A seek voids the claims standing when it lands, so an ack for a record the group now owes fails with `stale_claim`. `group_describe` returns a `GroupInfo`; `committed` is `None` for a group with no cursor, and `owed` (and `in_flight` on the default engine) are the shard leader's memory, so they start again from zero when the leader changes. All five calls are on `AsyncClient` too.

### The whole stream at once

The administration calls have stream-wide forms that act on every shard in shard order and answer once per shard: `group_create_stream` and `group_seek_stream` return a list of `GroupPosition`, `group_describe_stream` a list of `GroupInfo` indexed by shard, and `group_delete_stream` whether any shard had a group to delete.

```python
client.group_create_stream("t1", "default", "orders", "billing", "latest")
lag = sum(info.lag for info in client.group_describe_stream("t1", "default", "orders", "billing"))
```

They send one request per shard, not one cut across them, so `"latest"` is each shard's tail when its own request lands. An offset is refused for a stream with more than one shard, because offsets are per shard. A failure partway leaves the earlier shards changed; each call is safe to repeat. All are on `AsyncClient` too.

To consume every shard through one handle, `group_sharded` returns a `ShardedGroupHandle` (`AsyncShardedGroup` on the async client). `poll` takes from the next shard that has records and tags each with its shard; `ack`, `nack`, `nack_after`, `extend` and `dead_letter` send the settle to that shard. The shards are not merged into one order.

```python
group = client.group_sharded("t1", "default", "orders", "billing")
for item in group.poll(max_records=32):
    charge(item.record.payload)
    group.ack(item)
```

## Cache and counters

```python
client.cache_put("t1", "default", "sessions", "user-abc", data, ttl=3600.0)
value = client.cache_get("t1", "default", "sessions", "user-abc")      # bytes or None
removed = client.cache_delete("t1", "default", "sessions", "user-abc") # bytes or None
```

`ttl` is in seconds and takes a float, so `ttl=0.5` is half a second. Leave it
out and the entry has no time-to-live. `cache_get` returns `None` for a key that is
missing or expired. `cache_delete` returns the value it removed, or `None` if
the key was not there, so you can tell a delete that did something from one
that did not.

Counters live beside the cache and use the same scoping:

```python
total = client.counter_add("t1", "default", "limits", "user:42:reqs", 1)  # sum after the add
current = client.counter_get("t1", "default", "limits", "user:42:reqs")   # int or None
```

`counter_add` takes a signed delta and returns the sum including it.
`counter_get` returns `None` for a counter that was never written, which is not
the same as zero. An add whose answer is lost fails with `OutcomeUnknownError`:
read the counter before adding again, or it may count twice. Counters
need a durable broker that advertises `FEATURE_COUNTERS`.

Cache and counter calls go to the key's shard owner when the client knows it,
like a publish. If the broker the client entered by goes away, the next call
moves to another one: a read (a get) is asked again there, while a write that
may have landed (a put, delete or add) returns its error with the client
already moved, and is not sent twice. `stream_shards` moves the same way.

`AsyncClient` has the same methods as coroutines.

### Conditional writes

`cache_put_if` stores a value only if the key is absent or still at the version
you read, and `cache_delete_if` removes it only at that version. The check and
the write are one step on the key's owner, so two clients racing for the same
key cannot both win. `cache_get_versioned` returns the value with its version,
or `None`.

```python
import felix

# Take a lease if nobody holds it.
taken = client.cache_put_if(
    "acme", "prod", "leases", "endpoint-7", b"worker-1",
    felix.CacheCondition.absent(), ttl=30.0,
)
if not taken.applied:
    raise RuntimeError(f"held already, at version {taken.version}")
version = taken.version

# Renew it only if it is still ours.
renewed = client.cache_put_if(
    "acme", "prod", "leases", "endpoint-7", b"worker-1",
    felix.CacheCondition.version(version), ttl=30.0,
)
if renewed.applied:
    version = renewed.version

# Release it only if nobody took it over.
client.cache_delete_if("acme", "prod", "leases", "endpoint-7", version)
```

`cache_put_if_lease` is `cache_put_if` that also asks the broker for a lease token. Use it to take a lease on a key and hand the holder a credential for what that key guards. The `LeaseWrite` has the same `result` as `cache_put_if` and, when the write applied and the broker minted one, a `token`:

```python
import felix

write = client.cache_put_if_lease(
    "acme", "prod", "leases", "endpoint-7", b"worker-1",
    felix.CacheCondition.absent(), ttl=30.0,
)
if not write.result.applied:
    raise RuntimeError(f"held already, at version {write.result.version}")
if write.token is not None:
    # What the broker's lease templates grant on this key, as this holder.
    with client.with_identity("acme", write.token.token) as holder:
        holder.publish("acme", "prod", "endpoint-7-feed", b"online")
else:
    print("lease taken without a token:", write.token_refused)
```

`ttl` is in seconds; a negative or non-finite one raises `ValueError` before anything is sent. `token_refused` says why an applied write came back without a token; the write stands. A `LeaseToken` is a bearer secret, so its `repr` leaves the token out, and `expires_at` is when it stops working, in seconds since the Unix epoch.

For a read-modify-write, read the version, write with `CacheCondition.version`,
and read again if the write was refused:

```python
import felix

while True:
    current = client.cache_get_versioned("acme", "prod", "config", "endpoints")
    if current is None:
        break
    edited = current.value + b",10.0.0.9"
    done = client.cache_put_if(
        "acme", "prod", "config", "endpoints", edited,
        felix.CacheCondition.version(current.version),
    )
    if done.applied:
        break
```

A refusal is a result, not an error: `applied` is false and `version` is the
key's current version (`None` when it has none). An expired entry counts as
absent. A key's version only grows and is never reused. The calls return
`CacheConditionResult(applied, version)` and `VersionedValue(value, version)`,
and need a broker that advertises `FEATURE_CACHE_CONDITIONAL`; against an older
one they fail without sending anything.

A conditional write is never sent again after its answer was lost: the call
raises, and a retry of a put that had applied would be refused by the version it
wrote. Read the key with `cache_get_versioned` to find out whether it landed.
Cancelling an asyncio task after the request went out leaves the write in doubt
the same way, so read back before retrying.
See [Conditional writes](/features/cache/#9-conditional-writes).

## Cache watches

Watches can resume by offset and report loss explicitly, which makes the cache
usable for state synchronisation.

```python
import felix

def mirror(client, roster):
    """Keep `roster` equal to the room's entries until the broker ends the watch."""
    resume_from = None
    while True:
        with client.watch_cache(
            "t1", "default", "sessions",
            felix.CacheWatchFilter.prefix("room:42:"),
            start=resume_from,
            retained=resume_from is None,
        ) as watch:
            if resume_from is None:
                # Retained values arrive first, and the count says exactly how
                # many. Zero is a definite answer (the prefix is empty), not a
                # silence to wait through.
                roster.clear()
                for _ in range(watch.retained_count):
                    change = watch.recv()
                    roster[change.key] = change.value
            elif watch.resnapshot:
                # Compaction passed resume_from, so deletes since then are gone.
                # Start over from current state.
                resume_from = None
                continue
            resume_from = None

            # State is now complete. Everything after this is live.
            for item in watch:
                if isinstance(item, felix.CacheWatchLagged):
                    # Not an error: the watch did its job by saying so. Offsets
                    # on a filtered watch are sparse, so loss cannot be inferred
                    # the way a stream subscriber infers it. This is the only
                    # signal.
                    resume_from = item.resume_from
                    break
                if isinstance(item, felix.CacheWatchShardMoved):
                    # The shard moved to another broker; the watch follows it.
                    continue
                if item.value is None:
                    roster.pop(item.key, None)   # a delete is a change with no value
                else:
                    roster[item.key] = item.value
        if resume_from is None:
            return                               # the broker ended the watch
```

The example relies on three things:

- `retained_count` tells you the moment your state is complete. Without it
  you are guessing when to start trusting the map.
- `value is None` means removed, and you can tell it from an empty value. A
  watcher mirroring a cache has to tell those apart.
- `CacheWatchLagged` is a value, not an exception. Re-watching from
  `resume_from` is gapless. `CacheWatchShardMoved` is only a notice: the watch
  follows its shard to the new owner and carries on, with no change repeated
  or skipped.

A prefix watch with `watch_cache` reads **one shard**. On a multi-shard cache
the broker refuses a prefix watch that names no shard, instead of quietly
reading shard 0; the next section covers a cache with several.

### A prefix across every shard

Keys sharing a prefix hash to different shards, and a watch reads one. `watch_cache_sharded` opens a prefix watch per shard, follows each shard to its owner and merges them into one handle. It fails if any shard cannot be opened, because a watch covering three shards of four looks complete to everything downstream.

```python
import felix

with client.watch_cache_sharded("t1", "default", "sessions", "room:42:") as watch:
    for item in watch:
        if isinstance(item, felix.ShardedCacheChange):
            print(item.shard, item.change.key)
        elif isinstance(item, felix.CacheShardClosed):
            # The other shards carry on, so this is part of the prefix gone quiet.
            print(f"shard {item.shard} stopped")
```

Ordering is per key: a key lives on one shard, so its changes arrive in write order, and keys on different shards have no order between them. Each `offset` belongs to its own shard's log. Losing a shard is an item and not silence: `CacheShardLagged` (that shard fell behind, with its `resume_from`), `ShardMoved` (it is being followed to a new owner) and `CacheShardClosed` (it ended) each name the `shard`.

`resume_offsets()` is one offset per shard, never ahead of what you have handled. Pass it back as `resume=` to continue gaplessly. A shard still delivering its state resumes at `0`, so no key is missed.

`close()` on a watch or subscription returns at once, even while another thread or task is blocked reading it; that reader then gets `None` (or `StopAsyncIteration`). A `timeout` is a number of seconds from 0 to a year, and `inf`, `nan` and negatives raise `ValueError`. A single-key or prefix `CacheWatchHandle` also exposes `resume_from`, the `from_offset` that continues it without a gap, `moves`, how often it followed its shard to a new owner, and `reconnects`, how often it was reopened after losing its broker; all three can be read while a `recv()` is in flight. A watch whose broker dies is reopened on the broker that owns its shard now, from `resume_from`, within the client's reconnect deadline; if none takes it, the watch ends and `error` says why. A loss or move during a retained watch's state phase starts the state over on the new owner, so values already seen may arrive again before it is complete. On a sharded watch a shard that cannot be followed arrives as `CacheShardClosed` with its `error`.

A `CacheChange` carries `skipped_before`, the offsets just below it that hold nothing to deliver, and `skip_reason` saying why, with the same values as `Event.skip_reason`. It is `"removed"` when none were skipped. Both are reserved: the broker never passes over a hole in a cache watch today, so the count is 0.

With `retained=True` every matching key's current value arrives first, from every shard, and `CacheStateComplete` marks the moment all of them have. `retained_count` is the total to expect. A retained watch cannot also resume.

```python
roster = client.watch_cache_sharded("t1", "default", "sessions", "room:42:", retained=True)
```

On `AsyncClient` the call is awaited and returns an `AsyncShardedCacheWatch`, consumed with `async for`.

## Atomic commits

`commit` writes an event and the state it changes as one record on the shard
an entity key routes to. A subscriber, a consumer group and `state_get` all
see the whole commit or none of it, at the same offset.

```python
import felix

stream = "order-events"
receipt = client.commit(
    "acme",
    "orders",
    b"order-42",
    [
        felix.CommitOp.enqueue(stream, b'{"type":"placed","id":42}'),
        felix.CommitOp.put(stream, "order-42", b'{"status":"placed"}'),
        felix.CommitOp.delete(stream, "cart-42"),
    ],
)
print(receipt.offset)  # where the event is read, and the state's version

state = client.state_get("acme", "orders", stream, b"order-42", "order-42")
print(state.value, state.version)  # the version is receipt.offset
```

`AsyncClient` has the same two methods, awaited.

| Call | Returns |
| --- | --- |
| `commit(tenant_id, namespace, entity_key, ops)` | `CommitReceipt(offset)` |
| `state_get(tenant_id, namespace, stream, entity_key, key)` | `StateValue(value, version, as_of)`; `value` is `None` for a key never written or deleted |
| `CommitOp.publish(stream, payload)`, `CommitOp.enqueue(queue, payload)` | the commit's one event, for subscribers or for consumer groups (the same record: a queue is a stream read through a group) |
| `CommitOp.put(stream, key, value)`, `CommitOp.delete(stream, key)` | state changes, applied in order |

A commit is refused before anything is sent when it cannot be one record:

```python
import logging

import felix

log = logging.getLogger(__name__)

try:
    client.commit("acme", "orders", b"order-42", [
        felix.CommitOp.publish("order-events", b"placed"),
        felix.CommitOp.put("inventory", "sku-1", b"3"),   # another stream
    ])
except felix.NotOnOwningShardError as err:
    # err.index == 1, err.stream == "inventory", err.owner == "order-events"
    log.error("op %d writes %s, not %s", err.index, err.stream, err.owner)
    raise
except felix.EventCountError as err:
    log.error("a commit needs exactly one event, not %d", err.count)
    raise
```

Both are mistakes in the ops, so the example logs and re-raises instead of
retrying. Both are subclasses of `CommitError`, itself a `FelixError`. Failures after the
commit was sent are the ordinary classes above; note that a commit is **not
idempotent**, so an `OutcomeUnknownError` means it may already be written.

**What atomic covers:** every part of one commit, on one shard's log, across a
failover. **What it does not:** another stream or shard, a Felix cache (a
commit's state is the stream shard's own, read with `state_get`), or a retry.
State is rebuilt from the retained log, so keep an entity stream's retention
long enough. The stream must be durable, and in a cluster the operator must
finalize the `atomic_commit` fleet feature first. The full semantics are in
[`docs/atomic-commit.md`](https://github.com/GetFelix/felix/blob/main/docs/atomic-commit.md).

### Conditional commits and named shards

`commit_if` and `publish_if` write only if the shard's next offset is the one
you expect, a compare-and-set on the whole shard. They suit a single writer that
must not append after it has been replaced.

```python
ticks = [b"tick-1", b"tick-2"]
next_offset = 0  # the offset this writer expects to write next
for tick in ticks:
    result = client.publish_if("acme", "games", "match-7", [tick], next_offset)
    if not result.written:
        raise RuntimeError(f"another writer has the stream; its next offset is {result.tail}")
    next_offset = result.offset + 1
```

A `ConditionalWrite` has `written`, then `offset` (where it landed) or `tail`
(the shard's next offset, when refused). A refusal is a result, not an error,
and writes nothing. `publish_if` takes at least one payload and routes by
`key=`, or to shard 0 without one. `commit_if(tenant_id, namespace, entity_key,
ops, expected_offset)` is the same check on a commit. Both need a broker that
advertises `FEATURE_PUBLISH_CONDITIONAL`. Do not resend one whose answer was
lost: it raises, and the client does not send it again either. Read the shard at
the expected offset to find out whether it landed.

`commit_on_shard`, `commit_if_on_shard`, `publish_if_on_shard` and
`state_get_on_shard` take a shard number instead of hashing a key, for a writer
that keeps one shard per partition:

```python
import felix

ops = [
    felix.CommitOp.publish("ticks", b"tick-9"),
    felix.CommitOp.put("ticks", "district", b"quiet"),
]
# 0: the shard's next offset, as the writer last saw it.
written = client.commit_if_on_shard("acme", "city", 2, b"district", ops, 0)
state = client.state_get_on_shard("acme", "city", "ticks", 2, "district")
```

A keyed `state_get` reads the shard the key hashes to, so it does not find state
committed to another named shard; read it with `state_get_on_shard`. A shard the
stream does not have is refused and nothing is written. These need a broker that
advertises `FEATURE_EXPLICIT_SHARD`. `AsyncClient` has all of them as
coroutines.

### Trimming a shard's head

`trim_before` hides the records of one shard of a durable stream below an
offset, for a single writer that owns the shard's history, such as a state
machine that has snapshotted. It is conditional like `publish_if`: it writes
only if the shard's next offset is the one you expect. The trim takes no
offset of its own, so the next write still expects that offset.

```python
import logging

import felix

log = logging.getLogger(__name__)


def trim_history(client, floor, next_offset):
    """Hide the shard's records below `floor`; return the writer's next offset."""
    try:
        result = client.trim_before(
            "acme", "games", "match-7", 0, floor, next_offset, headers=b"writer-7"
        )
    except felix.OutcomeUnknownError:
        # The broker stopped waiting. The trim may have landed.
        log.warning("trim outcome unknown; read the shard before trimming again")
        raise
    if not result.trimmed:
        raise RuntimeError(f"another writer has the shard; its next offset is {result.tail}")
    log.info("reads now start at %d", result.oldest)
    # The trim takes no offset, so the next write expects the same one.
    return next_offset
```

`floor` can be at most `next_offset`. A `ConditionalTrim` has `trimmed`, then
`oldest` (the offset reads of the shard start at now) and `offset` (the
expected offset the trim was written at, `None` when the floor already stood at or past `floor` and
nothing was written), or `tail` when refused. A stale tail is a result, not an
error, and writes nothing. It is not retried.

Every other refusal raises a `FelixError` carrying the broker's `code`:

| Code | Meaning | Retry |
| --- | --- | --- |
| `feature_not_enabled` | the fleet has not finalized head trims | not until it has |
| `stream_has_commits` | the stream holds an atomic commit, or one is in flight (`commit_in_flight`) | never, unless the reason is `commit_in_flight`: the client sends the trim again by itself, up to its retry policy, and returns this once that runs out |
| `invalid_request` | `floor` is past `next_offset` (`trim_past_tail`), or the stream is not durable (`not_durable`) | never |
| `forbidden` | the token lacks `stream.trim` (raised as `AuthError`) | never |
| `unacknowledged` | the broker stopped waiting for the trim to commit (`trim_timed_out`), raised as `OutcomeUnknownError` | outcome unknown |

A timed-out trim can be sent again as it is. If it landed, the same call finds
its floor in force and returns `trimmed` with no `offset`; if it did not, it is
written now. A stale tail then means another writer moved the shard. To tell
whether the first one landed, read the shard's earliest offset, or read below
the floor you asked for. A read below the floor raises `CursorError`, which carries the new floor and the trim's headers (see [When a start offset is refused](#when-a-start-offset-is-refused)). The call needs the
`stream.trim` permission, which `stream.manage` includes.
`AsyncClient.trim_before` is the same call as a coroutine.

## Multi-shard streams

A subscription reads one shard. `subscribe_sharded` opens one per shard,
follows each shard's own owner, and merges them:

```python
import logging

import felix

log = logging.getLogger(__name__)

with client.subscribe_sharded("t1", "default", "orders") as stream:
    for item in stream:
        if isinstance(item, felix.ShardRecord):
            handle(item.event.payload)
        elif isinstance(item, felix.ShardLost):
            # Surfaced rather than swallowed: the other shards carry on, so a
            # consumer that ignored this would be reading part of the stream
            # while believing it read all of it.
            alert(item.shard, item.error)
        elif isinstance(item, felix.ShardRecovered):
            log.info("shard %d back", item.shard)
        elif isinstance(item, felix.ShardMoved):
            # Followed to its new owner; its records carry on from there.
            log.info("shard %d moved to %s", item.shard, item.node_id)
        elif isinstance(item, felix.StreamDeleted):
            # The stream is gone; this shard is not reopened.
            log.info("shard %d: stream deleted", item.shard)
```

Resuming takes a map of shard to offset, because offsets are per shard.
`positions()` returns `{shard: last offset handled}`; pass it back as `resume=`
and each listed shard continues after its offset:

```python
import felix

resume = checkpoint.load()             # None on a cold start
with client.subscribe_sharded("t1", "default", "orders", resume=resume) as stream:
    for item in stream:
        if isinstance(item, felix.ShardRecord):
            handle(item.event.payload)
            checkpoint.save(stream.positions())
```

Read `positions()` while the subscription is open: a closed one returns an
empty map.

A single offset carried across shards would replay on every shard but one.

:::caution[A shard that delivered nothing has no position]
`positions()` only lists shards that handed something over. On resume, a shard
not in the map starts wherever `start` says. That is the live tail by
default, so records published to it while you were away are missed. If that
matters, pass `start="earliest"` alongside `resume`, or make sure every shard
has reported before you checkpoint.
:::

## Asking the broker about itself

These calls report what the broker the client is connected to knows, for tools that watch a cluster. Each is routed to that one broker and not forwarded, so to compare brokers connect to each. `supports()` says which questions the broker answers; a broker older than a feature refuses its call.

```python
import felix

print(client.supports())   # {"inspect": True, "topology": True, ...}

shards, routing = client.stream_routing("t1", "default", "orders")
for owner in client.shard_owners("stream", "t1", "default", "orders"):
    print(owner["shard"], owner.get("node_id"), owner.get("unavailable"))

print(client.cache_shards("t1", "default", "sessions"))
for broker in client.topology():
    print(broker["node_id"], broker["addr"])
```

`stream_routing` returns the shard count and how a routing key maps onto it, `"modulo"` or `"jump_hash"`. `shard_owners` takes `"stream"` or `"cache"` and returns one dict per shard with its `node_id`, `addr`, `generation` and, for a shard nobody can serve, `unavailable`. The answer is a snapshot and can be stale the way a redirect can. `topology` lists the brokers clients may connect to, and is empty for a broker with no cluster behind it.

`inspect_shard` and `list_subscriptions` need a token with `node.view:cluster:*`, which a tenant token does not have:

```python
view = client.inspect_shard("stream", "t1", "default", "orders", 0)
print(view["role"], view["phase"], view["serving"], view.get("reason"))

cursor = None
while True:
    page = client.list_subscriptions(stream="orders", dropping=True, cursor=cursor)
    for sub in page["subscriptions"]:
        print(sub["principal"], sub["depth"], "/", sub["capacity"], sub["dropped"])
    cursor = page["next_cursor"]
    if cursor is None:
        break
```

`inspect_shard` returns the broker's phase and role for the shard, whether it is serving and why not, the generation, fence, lease, tail and commit mark, and on a leader every replica's position. `list_subscriptions` returns `{"node_id", "subscriptions", "next_cursor"}`; pass `next_cursor` back as `cursor` for the next page. `dropping=True` keeps only subscriptions whose queue has dropped records, and `tenant_id`, `namespace`, `stream`, `shard` and `principal` narrow the list. `limit` defaults to 100 and the broker caps it at 1000. The answers are plain dicts with the wire's field names, typed in `felix.ShardInspection`, `felix.SubscriptionsPage` and the other `TypedDict`s. A field the broker has no value for is absent, so read optional ones with `.get`. On `AsyncClient` each call is awaited.

## Concurrency

One client is meant to be shared. The synchronous surface blocks with the GIL
released, so a thread pool over one client runs in parallel:

```python
import concurrent.futures


def publish(payload):
    return client.publish("t1", "default", "events", payload)


with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
    # Reading the results re-raises the first failed publish.
    offsets = list(pool.map(publish, payloads))
```

Do not create a client per thread. Each one is a QUIC endpoint with its own
connection pool, and they do not share discovery.

## What is not wrapped

The [Rust client](/clients/rust/) has one thing this binding does not wrap:

- **A custom `quinn` transport** (`connect_with_policy`, `connect_any_with_transport`). The binding builds the QUIC configuration from `ca_file`, the client certificate options and `offer_alpn`; a transport of your own is for Rust programs that embed the client.

## Conformance

Python passes every required scenario in the
[client conformance catalogue](/clients/overview/#the-conformance-suite),
and CI is gated on it. The suite runs against a real three-node cluster, not
a mock, because what it checks (reconnection, redirect-following, offset
accounting) only exists in a cluster.
