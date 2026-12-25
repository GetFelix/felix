---
title: "C# Client"
description: "Using the Felix C# client: supported platforms, connecting, token refresh, queue and transport options, publishing, subscribing, sharded subscriptions, consumer groups, caches, counters and watches, atomic commits, conditional publishes, idempotent producers and hand-offs, inspecting shards and subscriptions, publisher and timestamp metadata, typed errors, cancellation and threading."
---

`Felix.Client` is the C# client, in `sdks/dotnet`. It binds the [C ABI](/clients/c/)
over the Rust client with P/Invoke, so reconnection, redirect-following and error
classes are the Rust client's. Every call is a `Task`; no thread waits on a pending
publish or read.

It binds these parts of `felix.h`: connect (with a token provider that renews the token), publish (single, batch, keyed records and named-shard), subscribe to one shard or
to all of them, consumer groups, caches, counters and cache watches, atomic commits and state
reads, conditional publishes, idempotent producers and their hand-offs, endpoints, offset lookup by time,
inspection of shards and subscriptions, queue and transport options, and the publisher and timestamp fields. It ships on NuGet, the same name as on PyPI and npm.

A few functions have no C# call yet. `ResubscribeShardedAsync` resumes the shards that delivered something, and starts the others at the
start you give, which can miss records (`felix_client_subscribe_sharded_from` and `felix_sharded_resume_offsets` keep their place too).
A lost shard comes with its status and message, without the offsets it skipped (`felix_last_shard_loss`).
When one shard keeps a sharded subscription from opening, only the message says which (`felix_last_error_shard`).
A keyed batch gives each record its status and message, and the broker's details only for the first one refused (`felix_last_record_broker_error`).

## Supported platforms

| Platform | Architectures |
| --- | --- |
| Linux | x64, arm64 |
| macOS | x64, arm64 |
| Windows | x64, arm64 |

It targets net8.0 and net10.0. CI builds it and runs the unit tests, including a load
of the native library and a call into it, natively on each row above. The scenarios
against a broker run on Linux x64 only.

## Install

```bash
dotnet add package Felix.Client --version 0.8.1
```

This page describes the 0.8 API. A 0.8 broker refuses a 0.7 client, so install
0.8.0 or later.

The package carries the native library for each row above, built for glibc, and finds it
automatically. On Linux it needs glibc 2.28 or newer (Debian 10, Ubuntu 20.04, RHEL 8).
Releases up to 0.8.0 need glibc 2.38. Alpine and other musl systems get a clear error; build `felix-capi` yourself
and set `FELIX_NATIVE_LIB`, as below.

## Building the native library yourself

For a platform the package does not carry, or to develop the SDK, build `libfelix`
(`libfelix.so`, `libfelix.dylib` or `felix.dll`) from the repository:

```bash
cargo build --release -p felix-capi
export FELIX_NATIVE_LIB="$PWD/target/release/libfelix.so"   # .dylib on macOS, felix.dll on Windows
dotnet test sdks/dotnet/Felix.sln
```

`FELIX_NATIVE_LIB` overrides the bundled library when set. Otherwise the library is found next to
`Felix.Client.dll`, then under `runtimes/<rid>/native/` (for example
`runtimes/linux-x64/native/`), which is where the package puts it.

## Getting and refreshing a token

A token lasts 15 minutes by default, and the broker checks it each time a stream
authenticates, including the streams a reconnect opens. [Getting a
token](/clients/overview/#getting-a-token) covers where one comes from. A process
that outlives one gives `FelixClientOptions` a `TokenProvider`, and the client calls
it when it needs a token: when no token is held, when the
held one has passed two thirds of its life, or when a broker has just refused it
(one refetch per refused stream, retried only if the provider returns a different token, then the operation fails with the auth error). If
a fetch fails while the held token is still valid, the client keeps using that one
and asks again about five seconds later.

The provider is a `Func<CancellationToken, ValueTask<string>>`, set as
`FelixClientOptions.TokenProvider`. `Token` is then optional: leave it out (or pass
`null` or `""`) to have the first connect call the provider, or pass a token you
already hold to use that first. A connect with neither throws `ArgumentException`.

**When it is called.** When a stream is about to authenticate and the client
holds no token, the held one is due for replacement, or a broker just refused
it. An idle client makes no calls, and there is no timer. The client never runs
two calls at once: streams that open together wait on one and share its token.
Because of that, the provider can safely rotate a refresh token.

**Threading.** The provider runs on a thread-pool thread, never on the library's
thread and never on a thread that is waiting on the broker, so it may block,
though that delays the streams waiting for the token. It has no synchronization
context.

**Failure.** The provider has failed if it throws, returns anything but a
non-empty string, or does not answer within 30 seconds. A string the library
cannot take (one with a NUL character or an unpaired surrogate) fails the same way.
While the held token is still valid the client keeps it and asks again about five
seconds later. Otherwise the operation that needed the token fails with a
`FelixException` with status `Auth` carrying the provider's message unchanged. A
provider failure is final for that operation: it is not retried, because each call
can rotate a refresh token. The next operation asks again. The 30 second timeout
fails the operations waiting on the call, but the call itself keeps running: the
client never starts a second one while it is outstanding, the next refresh joins
it, and a late answer is used.

**Cancellation.** The provider's `CancellationToken` fires at the 30 second
timeout, when the connect fails or is cancelled, and when the client and every
subscription, sharded subscription, sharded group, cache watch and producer made
from it are all disposed; disposing a client while one of those, or a call on one,
still uses the token source does not cancel it. A provider that ignores it still
works: it is not called again while pending, and its late answer is used. Pass the
token to your `HttpClient` calls and let the `OperationCanceledException`
propagate: the cancelled call counts as a failed fetch. Disposing does not wait for
a provider that is running.

**Async variant.** The provider is already asynchronous: return a `ValueTask`
from an `async` lambda, or `new ValueTask<string>(token)` when you hold the token
already. There is no separate synchronous form.

The example calls the control plane with `HttpClient`. A refresh token
works once: every refresh returns a replacement, so the provider stores it before
it returns. A 401 or 403 means the chain ended or was revoked, so the provider
exchanges a current IdP token instead. It does the same when the last answer
carried no refresh token, which happens when the issuer turned refresh off for
its tokens. If that exchange fails too, the client keeps the last token until it
expires. `EnsureSuccessStatusCode` puts the status in the message the failing
operation reports.

```csharp
using System.Net;
using System.Net.Http.Json;
using System.Text.Json.Serialization;
using Felix;

// Disposed after the client: the provider uses it for every exchange and refresh.
using var http = new HttpClient
{
    BaseAddress = new Uri("https://controlplane:8443/v1/tenants/t1/"),
    Timeout = TimeSpan.FromSeconds(10),
};

var minted = await ExchangeAsync(CancellationToken.None);
var refreshToken = minted.RefreshToken;

await using var client = await FelixClient.ConnectAsync(new FelixClientOptions
{
    Addrs = ["127.0.0.1:5000"],
    TenantId = "t1",
    Token = minted.FelixToken,
    TokenProvider = async ct =>
    {
        var next = (refreshToken is null ? null : await RefreshAsync(refreshToken, ct))
            ?? await ExchangeAsync(ct);
        refreshToken = next.RefreshToken;
        return next.FelixToken;
    },
});

// GetOidcTokenAsync fetches a current IdP token. It runs again whenever there is
// no refresh token to use, or the control plane refused the last one.
async Task<Minted> ExchangeAsync(CancellationToken ct)
{
    using var exchange = new HttpRequestMessage(HttpMethod.Post, "token/exchange")
    {
        Content = JsonContent.Create(new
        {
            requested = new[] { "stream.publish", "stream.subscribe" },
            resources = new[] { "stream:t1/default/*" },
        }),
    };
    exchange.Headers.Authorization = new("Bearer", await GetOidcTokenAsync(ct));
    using var response = await http.SendAsync(exchange, ct);
    return await response.EnsureSuccessStatusCode().Content.ReadFromJsonAsync<Minted>(ct)
        ?? throw new InvalidOperationException("the control plane returned no token");
}

// Null once the chain has ended or was revoked: exchange again then.
async Task<Minted?> RefreshAsync(string token, CancellationToken ct)
{
    using var response = await http.PostAsJsonAsync("token/refresh", new { refresh_token = token }, ct);
    if (response.StatusCode is HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden)
    {
        return null;
    }
    return await response.EnsureSuccessStatusCode().Content.ReadFromJsonAsync<Minted>(ct)
        ?? throw new InvalidOperationException("the control plane returned no token");
}

// Type declarations go after top-level statements.
record Minted(
    [property: JsonPropertyName("felix_token")] string FelixToken,
    // Absent when the issuer turned refresh off for its tokens.
    [property: JsonPropertyName("refresh_token")] string? RefreshToken);
```

## Connect, publish, subscribe

`Token` is a Felix token; [Getting a token](/clients/overview/#getting-a-token)
covers where it comes from. Without a `TokenProvider` it is a fixed string the
client cannot refresh, so dispose the client and connect a new one with a fresh
token before it expires: streams opened after expiry, including the ones a
reconnect opens, are refused. [Getting and refreshing a
token](#getting-and-refreshing-a-token) has the provider that renews it.

```csharp
using Felix;

await using var client = await FelixClient.ConnectAsync(new FelixClientOptions
{
    Addrs = ["127.0.0.1:5000"],
    TenantId = "t1",
    Token = token,
});

// Subscribe first, so the publish below is not missed.
await using var sub = await client.SubscribeAsync(
    "t1", "default", "events", shard: 0, StartPosition.Latest);

long? offset = await client.PublishAsync(
    "t1", "default", "events", "hello"u8.ToArray());

await foreach (var ev in sub)
{
    Console.WriteLine($"{ev.Offset}: {ev.Payload.Length} bytes");
    break;
}
```

TLS is always on. `ServerName` is the name the broker's certificate must carry (`localhost` when
null), and `CaFile` is a PEM file of CA certificates to trust instead of the system store.

A broker started with `FELIX_TLS_CLIENT_CA` refuses a client that does not present a certificate from that CA (mutual TLS). Set `ClientCertFile` and `ClientKeyFile` to PEM files holding the certificate and its key. The certificate file holds the leaf first and then any intermediates, and the key file holds one PKCS#8, PKCS#1 or SEC1 key:

```csharp
await using var client = await FelixClient.ConnectAsync(new FelixClientOptions
{
    Addrs = ["felix-0:5000"],
    TenantId = "t1",
    Token = token,
    CaFile = "ca.pem",
    ClientCertFile = "client.pem",
    ClientKeyFile = "client.key",
});
```

Set both or neither. A missing file, a file that is not PEM, a key that does not match the certificate, or only one of the two fails the connect with a `FelixException` of status `InvalidArgument` naming the file. [Auth and TLS](/clients/auth-and-tls/) compares the options across clients.

`PublishAsync` returns the record's log offset, or null when the stream has no log,
the ack mode is `AckMode.None`, or the broker acknowledged before writing. A `key`
routes the record: records sharing a key share a shard and stay in order.
`PublishBatchAsync` sends several records to one shard as a unit and returns each
record's offset.

A publish with `AckMode.None` completes once the record is queued, and disposing the
client drops what is still in the queue. Await `FlushAsync()` first. It completes once
everything queued has been written, and ends publishing through that client. It
fails if a connection the client had replaced, and that ever sent such a publish,
cannot be flushed, such as one to a broker that died, even long after. The outcome
of those records is then unknown: they may have been delivered.

`ReadAsync(timeout)` returns the next event, or null if the timeout passes; the
subscription stays usable and nothing is lost. Enumerating it with `await foreach`
reads until the broker ends the stream, and `CloseReason` then says whether the stream
ended or was deleted. Only one read may be pending at a time. A `FelixEvent` holds a
copy of the payload, so it stays valid after the next read. `StartOffset` is where
the subscription began. `SkippedBefore` counts the offsets just below an event that
hold none, and `SkipReason` says why: `Removed` for records the broker never delivers
or retention removed, `LostInReform` and `SkippedByReform` after a re-form that lost
acknowledged records or may have. `Unknown` is a reason a newer broker sent that this
library does not name.

### Every shard

`SubscribeShardedAsync` opens every shard of a stream as one `FelixShardedSubscription`. It fails
if any shard cannot be opened, so a subscription never quietly covers fewer shards than the
stream has. Order holds within a shard and nowhere across shards.

```csharp
await using var all = await client.SubscribeShardedAsync(
    "t1", "default", "events", StartPosition.Latest);

await foreach (var item in all)
{
    switch (item.Kind)
    {
        case ShardItemKind.Record:
            Console.WriteLine($"shard {item.Shard} @ {item.Event!.Offset}");
            break;
        case ShardItemKind.Lost:
            Console.WriteLine($"shard {item.Shard} lost: {item.Message}");
            break;
    }
}
```

A read returns a `ShardItem`: a record, or a change in one shard's feed (`Lost`, `Recovered`,
`Moved`, `StreamDeleted`). Check the kind: a shard reported lost keeps its place while the
others deliver, and ignoring the item leaves you reading part of the stream while believing you
read all of it. `ReadAsync(timeout)`, cancellation and the one-read-at-a-time rule are as for a
single shard, and enumeration ends once every shard's feed has.

`Positions()` reports the offset of the last record delivered on each shard that has delivered
one, and it is safe to call while a read is pending. Pass them to `ResubscribeShardedAsync` to
resume: each listed shard continues just after its offset, and any other shard starts at the
`StartPosition` you give. Listing a shard
twice is an `InvalidArgument` error.

```csharp
var positions = all.Positions();
// ... later, on a new subscription
await using var resumed = await client.ResubscribeShardedAsync(
    "t1", "default", "events", positions, StartPosition.Earliest);
```

### Shards, records and time

`PublishOnShardAsync` sends a batch to a shard you name, for a producer that does its own
partitioning; a shard the stream does not have is refused and nothing is written.
`PublishRecordsAsync` sends records that each carry a key. They are split by shard and each
shard's records go as one batch, in the order given, with no order between shards. A refused
shard does not stop the others, so it returns a `PublishResult` per record with its `Offset`,
`Status` and `Message`; check `Accepted`. With `Delivery.AtLeastOnce` a batch whose outcome is
in doubt is sent again, which can write it twice.

`GetEndpointsAsync` lists the brokers the client would try, the seeds and the ones it learned
from them; a client given one seed that lists more has discovered the cluster. `RefreshTopologyAsync`
asks a broker which brokers a client may connect to and adds them to that list, returning how many the
cluster named (zero is a valid answer for a broker with no cluster behind it; a broker that predates
discovery fails the call). Your configured seeds stay in the list whatever the answer, and a broker that has left
the cluster stops being tried. `GetConnectionsPerNodeAsync` lists the live connections the client holds to
each broker: one to start with, shared by all traffic, and more only when its streams are saturated.

```csharp
int named = await client.RefreshTopologyAsync();
foreach (var node in await client.GetConnectionsPerNodeAsync())
{
    Console.WriteLine($"{node.Addr}: {node.Connections} connection(s) of {named} brokers");
}
```

### Read a range without subscribing

`ReadRangeAsync` returns one `StreamPage` of a durable shard's committed records, from an offset and stopping
before `end` when it is given. It never waits for new records: a page that reaches what is committed comes back
short or empty. Read the next page from `NextOffset`, which is not always the last offset plus one, since offsets
that hold no record are passed over. A `maxRecords` of zero takes the broker's cap. A start below what retention
kept, or past the tail, fails with `Cursor`.

```csharp
long next = 0;
while (true)
{
    StreamPage page = await client.ReadRangeAsync(
        "t1", "default", "events", shard: 0, from: next, maxRecords: 100);
    foreach (var record in page.Records)
    {
        Console.WriteLine($"{record.Offset}: {record.Payload.Length} bytes by {record.Publisher}");
    }

    if (page.Records.Count == 0)
    {
        break;
    }

    next = page.NextOffset;
}
```

Unlike `FelixSubscription.ReadAsync`, it does not wait for the next live event. `FelixSubscription.LiveOffset` is
the stream's tail when the subscription was registered: an event below it was already in the stream, and one at or
past it was written after. A reader that reaches it has caught up. From `StartPosition.Latest` it equals `StartOffset`.

### Subscribe to a range

`SubscribeRangeAsync` takes an `end` after the start: the offset after the last record wanted. The subscription
delivers every record below `end` and then ends by itself, with `CloseReason` at `CloseReason.ReachedEnd`. The
records come on the binary event path, so it is the faster way to export a large range.

```csharp
await using var range = await client.SubscribeRangeAsync(
    "t1", "default", "events", shard: 0, StartPosition.FromOffset(1200), end: 1700);
long? last = null;
await foreach (var ev in range)
{
    Console.WriteLine($"{ev.Offset}: {ev.Payload.Length} bytes");
    last = ev.Offset;
}

if (range.CloseReason != CloseReason.ReachedEnd)
{
    // It stopped short. Subscribe again from last + 1.
}
```

A range below the committed tail is read from disk and never joins fanout. A range past the tail follows live
delivery and stops at `end`. Unlike `SubscribeAsync`, a range is not followed to another broker and does not
resubscribe after falling behind: a read then throws, with status `Lagged` if it fell behind, or the
subscription ends with `CloseReason.Ended`.
Subscribe again from the offset after the last event. It needs a durable stream.

### Replay from an offset or a time

To replay from an offset, subscribe with `StartPosition.FromOffset`. `StartPosition.Earliest`
replays everything the shard still holds. To replay from a time, `OffsetForTimeAsync` gives the
first offset on a shard appended at or after a time, by the leading broker's clock, or null when
nothing is that recent. A time older than every record answers with the oldest.

```csharp
var since = DateTimeOffset.UtcNow.AddHours(-1);
long? from = await client.OffsetForTimeAsync("t1", "default", "orders", shard: 0, since);

await using var replay = await client.SubscribeAsync(
    "t1", "default", "orders", shard: 0,
    from is { } offset ? StartPosition.FromOffset((ulong)offset) : StartPosition.Latest);
```

### What a subscription reports about itself

`Moves` counts how many times the subscription followed its shard to a new owner, and `Reconnects` how many
times it resubscribed after losing its connection, resuming after the last event it delivered. `StreamDeleted` is
true once a read has failed with `Closed` because the stream was deleted, the same fact as `CloseReason` being
`StreamDeleted`. `QueueCapacity` is how many batches the broker's queue for this subscription holds, as the broker
granted it, and is null from a broker that does not report it. The counters are read from the library on each
access and are updated as reads return, so they can trail a read still pending. Against a single broker `Moves`
stays 0 unless the shard changes owner, and `Reconnects` stays 0 unless the connection drops.

```csharp
await using var sub = await client.SubscribeAsync(
    "t1", "default", "events", shard: 0, StartPosition.Latest);

while (await sub.ReadAsync(TimeSpan.FromSeconds(10)) is { } ev)
{
    Console.WriteLine($"{ev.Offset}: followed {sub.Moves} move(s), resubscribed {sub.Reconnects} time(s)");
    break;
}

Console.WriteLine($"broker queue: {sub.QueueCapacity?.ToString() ?? "not reported"} batches");
```

## Connecting to a cluster

See [Every client is a cluster client](/clients/overview/#every-client-is-a-cluster-client).
`FelixClientOptions.Addrs` is a list, and `ConnectAsync` passes it to the C ABI's
`felix_client_connect_with`, which builds a Rust `Client`:

```csharp
await using var client = await FelixClient.ConnectAsync(new FelixClientOptions
{
    Addrs = ["felix-0:5000", "felix-1:5000", "felix-2:5000"],
    TenantId = "t1",
    Token = token,
});
```

These are seeds: the client asks whichever answers which brokers exist and adds
them. It keeps your seeds whatever the answer, so a stale one costs nothing. List more than one so the first connection survives a seed being
down. An empty list throws `ArgumentException`.

- **A broker fails.** A call waiting on it fails once the connection has been
  silent for the idle timeout (6 s by default), with the connection already
  rebuilt from the brokers that remain. It throws a `FelixException` with
  `Status` `Connection` (or `OutcomeUnknown` for a write that may have landed),
  and the next call goes to a live broker. `Delivery.AtLeastOnce` resends
  instead, and may duplicate.
- **A shard moves.** Publishes go to the broker that now leads it, and a
  subscription follows it.
- **A subscription's broker fails.** On a durable stream it resubscribes from
  the offset after the last one it delivered, and where it cannot it throws
  rather than ending the enumeration as though the stream had finished.
- **Knobs.** [Reconnecting](#reconnecting) sets the attempt count, a deadline and the backoff. `GetEndpointsAsync` lists the brokers it would try, discovered ones
  included.

### Reconnecting

Publishes, opening and following subscriptions, commits, `publish_if`, state reads, cache calls and consumer-group calls retry under these options. A read, and a group describe or dead-letter listing, retries on any error that is not terminal. A write, including a group poll, which claims records, retries only on a broker's retryable refusal, which says nothing was applied, so a write that may have applied is never sent twice. The deadline covers re-routes and, for a call over every shard of a stream, all its shards together. Four options tune the retrying, and all default to the Rust client's own policy.

- **Attempts** is how many times a call tries to reach a broker before it gives up. Each attempt tries every broker the client knows. The minimum is 1. Left unset, it is 5, and a call also waits out a failover: when it is refused because its shard has no leader ready, or because its broker is shutting down, it is retried for 30 s, or until the deadline if that comes first, however many attempts that takes. The broker applied nothing, so no write is repeated. A stream with no broker assigned gets only the 5 attempts, because a stream that does not exist gives the same answer. Set it to any number, 5 included, and a call makes only that many attempts.
- **Deadline** is a ceiling on one call across every attempt and every wait between them. It is off by default. A publish ends by it: asking how many shards the stream has, every attempt and every wait count. A publish still waiting for the broker's answer then fails with an unknown outcome, because the broker may have the record. Every other call, and an idempotent producer, checks the deadline between attempts, before each backoff sleep, so it can last the deadline plus one attempt's own timeout. Attempt counts alone do not bound time: five attempts against a broker that takes its full publish timeout to answer is minutes. With or without a deadline, the client stops waiting for a broker that stays connected and never answers after 30 s, both for a publish and for the `Auth` that opens each stream.
- **Backoff** is the ceiling of the first wait between attempts. It doubles each attempt up to the max backoff, and each wait is a random fraction of its ceiling, so every client of a cluster does not retry in step. The default is 200 ms.
- **Max backoff** is the longest any one wait can be. The default is 2 s. Every wait is capped at it, even when the backoff is larger. A wait the broker asks for that is longer than this is returned to the caller instead of slept on.

Set them as `FelixClientOptions.ReconnectAttempts` (`int?`), `ReconnectDeadline`, `ReconnectBackoff` and `ReconnectMaxBackoff` (`TimeSpan?`). All are null by default. There is no per-user handle to carry the policy to. An attempt count below 1, or a time under one millisecond or over one year throws `ArgumentOutOfRangeException`.

```csharp
await using var client = await FelixClient.ConnectAsync(new FelixClientOptions
{
    Addrs = ["felix-0:5000", "felix-1:5000", "felix-2:5000"],
    TenantId = "t1",
    Token = token,
    ReconnectAttempts = 10,
    ReconnectDeadline = TimeSpan.FromSeconds(30),
    ReconnectBackoff = TimeSpan.FromMilliseconds(250),
    ReconnectMaxBackoff = TimeSpan.FromSeconds(4),
});
try
{
    // Over within 30 s, retries included. Reports the last error if none worked.
    await client.PublishAsync("t1", "default", "orders", "hello"u8.ToArray(), delivery: Delivery.AtLeastOnce);
}
catch (FelixException e)
{
    Console.Error.WriteLine($"publish gave up: {e.Message}");
}
```

A deadline shorter than one attempt's own timeout means no retry happens: the first attempt spends the whole budget and the call returns after trying once. Set it to cover at least one attempt plus the backoff you can afford, and leave it off if you would rather wait out a failover.

The Rust page covers [clusters](/clients/rust/operations/#clusters) in full. [Building Resilient Clients](/clients/resilient-clients/) shows reconnection, token refresh, retries, resuming and shutdown in every language, side by side.

### Queue and transport options

The Rust client's `ClientConfig` has more knobs than most programs need, and the defaults suit most.
Use `FelixClientOptions` to set them when you must: every property is null (or `false`) by default, which keeps the
Rust client's own value. A count or size below 1, a window past 2^62 - 1, or a timeout under one millisecond or
over one year throws `ArgumentOutOfRangeException` before anything is started.

| Option | Default | What it sets |
| --- | --- | --- |
| `ClientSubQueuePolicy` | `DropNew` | What a subscription does when its client-side queue is full: `Block` stops reading the event stream until your code catches up, `DropNew` drops the arriving item. `DropOld` is meant to drop the oldest queued item and currently behaves as `DropNew`. |
| `ClientSubQueueCapacity` | 256 | Events each subscription's client-side queue holds. |
| `BrokerSubQueueCapacity` | the stream's | Batches the broker's queue for each subscription should hold. The broker clamps it to its maximum, and `FelixSubscription.QueueCapacity` reports what was granted. |
| `PublishConnPool`, `PublishStreamsPerConn`, `PublishQueueDepth` | 4, 2, 64 | Publish connections per client, publish streams per connection, and publishes queued per stream. |
| `PublishInflightBytes` | 4 MiB | Bytes of publishes sent but not yet answered, across the client. |
| `PublishSharding` | `HashStream` | How publishes spread over publish streams. `HashStream` keeps a stream's publishes in order; `RoundRobin` can reorder them. |
| `PublishShardStreams` | 4 | Most publish streams opened per broker for one shard each. 0 puts every publish on the pool. |
| `CacheConnPool`, `CacheStreamsPerConn` | 8, 4 | Cache connections per client, and streams per connection. |
| `EventConnPool` | 8 | Connections that carry subscriptions and cache watches. |
| `ClusterConnPool`, `ClusterStreamsPerConn` | 8, 1024 | Most connections opened to one broker, and the streams one carries before another is opened. |
| `EventConnRecvWindow`, `EventStreamRecvWindow`, `EventSendWindow` | 256 MiB, 64 MiB, 256 MiB | QUIC windows for event connections and streams. |
| `CacheConnRecvWindow`, `CacheStreamRecvWindow`, `CacheSendWindow` | 256 MiB, 64 MiB, 256 MiB | QUIC windows for cache connections and streams. |
| `EventRouterMaxPending` | 16384 | Registrations and unclaimed event streams one event connection holds before refusing more. |
| `MaxFrameBytes` | 16 MiB | Largest frame the client reads. A bigger one fails the stream. |
| `AckOnCommit` | false | Ask brokers to answer acknowledged publishes after the write, with the offset. Slower per publish; `FelixSupports.AckOnCommit` says whether a broker honours it. |
| `ConnectTimeout` | 10 s | Longest a connect to one broker may take. |
| `FinishTimeout` | 60 s | Longest closing a producer waits for queued publishes to be acknowledged. |

```csharp
await using var client = await FelixClient.ConnectAsync(new FelixClientOptions
{
    Addrs = ["felix-0:5000", "felix-1:5000"],
    TenantId = "t1",
    Token = token,
    ClientSubQueuePolicy = ClientSubQueuePolicy.Block,
    ClientSubQueueCapacity = 1024,
    BrokerSubQueueCapacity = 64,
    PublishConnPool = 2,
    MaxFrameBytes = 32 << 20,
    ConnectTimeout = TimeSpan.FromSeconds(5),
});

await using var sub = await client.SubscribeAsync(
    "t1", "default", "events", shard: 0, StartPosition.Latest);
Console.WriteLine($"the broker queues {sub.QueueCapacity} batches for this subscription");
```

A subscription with `Block` never drops, but a consumer that stops reading stops the whole event connection it
shares with the others, so pair it with a bounded read loop.

## Consumer groups

`client.JoinGroup(tenant, ns, stream, shard, group, consumer)` returns a `FelixGroup` for one
shard. It sends nothing and holds no native state; it is a name for the group's calls.

```csharp
var admin = adminClient.JoinGroup("t1", "default", "orders", shard: 0, "billing");
await admin.CreateAsync(StartPosition.Earliest);   // Moved is false if it was already there

var group = client.JoinGroup("t1", "default", "orders", shard: 0, "billing", consumer: "worker-1");
foreach (var record in await group.PollAsync(maxRecords: 32, wait: TimeSpan.FromSeconds(5)))
{
    try
    {
        Handle(record.Payload.Span);
    }
    catch (Exception e)
    {
        Console.Error.WriteLine($"order at {record.Offset} failed: {e.Message}");
        await group.NackAsync(record, delay: TimeSpan.FromSeconds(30));
        continue;
    }
    await group.AckAsync(record);
}
```

- `PollAsync` returns up to `maxRecords` as `GroupRecord`s with the offset, `Attempts` (1 is a
  first delivery), `SkippedBefore` with its `SkippedReason`, a copy of the payload and the shard. An empty array is an
  answer, not an error. `visibility` overrides the broker's claim timeout, `consumer` names the
  member, and `reclaim` takes back what that member held before a restart (it needs a consumer
  name). A zero count, or `reclaim` without a consumer, is an `InvalidArgument` failure. A poll
  cancelled while it waits fails with `OperationCanceledException`, and what it claimed comes back
  after the visibility timeout.
- `AckAsync`, `NackAsync` (with a delay), `ExtendAsync` (returns how long the claim now stands),
  `DeadLetterAsync`, `DiscardAsync` and `RedriveAsync` settle a record. Nack and extend name the
  delivery by the record's `Attempts`, so they are refused once the claim has lapsed or the
  record was handed out again. Settles are writes: cancelled after they may have been sent they
  fail with `OutcomeUnknown`, and settling again is refused or harmless.
- `DeadLettersAsync` lists the shard's dead-letter offsets and `DescribeAsync` returns a
  `GroupInfo` (`Committed`, `Tail`, `InFlight`, `Owed`, `DeadLetters`; `InFlight` and `Owed` are
  leader memory and restart from zero when the leader changes). `CreateAsync`, `SeekAsync` and
  `DeleteAsync` manage the group; `DeleteAsync` says whether it existed.
- Poll, seek and describe retry inside the client under its reconnect policy. A
  `ShardUnavailable` failure that still comes back, as a new `Quorum` leader answers until it
  has a committed tail, changed nothing and is safe to retry (`IsRetryable` is true).

A worker that names itself and reclaims its claims after a restart, with a claim that lasts a minute:

```csharp
var group = client.JoinGroup("t1", "default", "orders", shard: 0, group: "billing", consumer: "worker-7");

// reclaim takes back what worker-7 held before it restarted, then polls as usual.
GroupRecord[] records = await group.PollAsync(
    maxRecords: 10,
    wait: TimeSpan.FromSeconds(2),
    visibility: TimeSpan.FromMinutes(1),
    reclaim: true);
foreach (var record in records)
{
    await group.AckAsync(record);
}
```

Creating, seeking and deleting a group, and discarding or redriving a dead letter, need the
`group.manage` permission; polling, settling, listing and describing need only consumer access.

### All shards

`client.GetShardCountAsync` returns a stream's shard count: zero for a stream the broker does
not know, never one. `client.OpenShardedGroupAsync` opens a `FelixShardedGroup` over every shard; it
creates nothing, so create the group first with the stream-wide calls
`CreateStreamGroupAsync`, `SeekStreamGroupAsync`, `DescribeStreamGroupAsync` and
`DeleteStreamGroupAsync`. They run one request per shard and return a `GroupPosition` or
`GroupInfo` per shard, indexed by shard. A failure partway leaves the earlier shards changed; every
call is safe to repeat. An offset start is refused for a stream with more than one shard, since
an offset means something different on each; use `StartPosition.Earliest` or `Latest`.

`FelixShardedGroup.PollAsync` visits the shards in turn and returns the first non-empty batch.
Order holds within a shard and nowhere across shards, and a shard that cannot be polled fails the
whole poll. Settle a record with the methods on the sharded group, which route by
`GroupRecord.Shard`. Disposing the group ends a pending poll as cancelled.

## Caches, counters and watches

`client.Cache(tenant, ns, cache)` returns a `FelixCache`. It sends nothing and holds no native
state; it is a name for the cache's calls. Keys are UTF-8 strings and values are bytes.

```csharp
var cache = client.Cache("t1", "default", "sessions");

await cache.PutAsync("user:1", "alice"u8.ToArray(), ttl: TimeSpan.FromMinutes(5));
ReadOnlyMemory<byte>? value = await cache.GetAsync("user:1");     // null if missing or expired
ReadOnlyMemory<byte>? removed = await cache.DeleteAsync("user:1"); // the value it held, or null

long total = await cache.CounterAddAsync("hits", 1);
long? now = await cache.CounterGetAsync("hits");                   // null if never written, not zero
```

- A missing or expired key is `null`, not an error, and an empty value is a value. `ttl` is rounded up
  to whole milliseconds; null is for ever, and a zero or negative TTL is an `ArgumentOutOfRangeException`.
- `GetVersionedAsync` returns a `VersionedValue` whose `Version` a conditional write can name.
  `PutIfAbsentAsync`, `PutIfVersionAsync` and `DeleteIfVersionAsync` return a `ConditionalResult`: a
  condition that does not hold is `Applied` false with the current `Version` when the broker reports
  it, not an exception.
- Puts are safe to repeat. A write that is cancelled, or loses its connection, after it may have been sent
  fails with `OutcomeUnknown`.
  A counter add is not idempotent, so after `OutcomeUnknown` read the counter before adding again.
  A counter saturates at `long.MaxValue` and `long.MinValue` instead of wrapping.
- Strings handed to the library (tenant, namespace, stream, group, cache, key, prefix, token,
  addresses) must not contain a NUL character: C would end the string there, so every call throws an
  `ArgumentException` rather than act on a shorter name.

### Watches

`WatchKeyAsync` and `WatchPrefixAsync` open a `FelixCacheWatch` on one shard (a key is routed to its own
shard; a prefix reads one, so use it on a single-shard cache). `WatchShardedAsync` watches a prefix on
every shard and fails rather than cover fewer shards than the cache has. `retained: true` delivers the
stored entries first as changes; a sharded retained watch then yields `StateComplete`, and
`RetainedCount` says how many entries to expect.

```csharp
await using var watch = await cache.WatchShardedAsync("user:");
await foreach (var item in watch)
{
    switch (item.Kind)
    {
        case WatchItemKind.Change when item.IsDelete:
            Remove(item.Key!);
            break;
        case WatchItemKind.Change:
            Store(item.Key!, item.Value!.Value, item.ExpiresAt);
            break;
        case WatchItemKind.Lagged:
            // The broker ended this feed; re-watch from item.ResumeFrom.
            break;
    }
}
```

- A `WatchItem` is a copy. A deleted key has a null `Value`, which an empty value is not. `Shard` is
  null on a single watch. A filtered watch's offsets are sparse because other keys' changes consume
  them, so a gap is not a drop; `Lagged` is. `SkippedBefore` counts offsets just below a change that
  hold nothing to deliver, and `SkippedReason` says why, as it does on a group record.
- Enumerating yields every item, `Lagged` included, and ends when the feed does: after a lag on a single
  watch, and once every shard of a sharded watch has ended. A lag on a sharded watch ends only
  `Shard`; `ShardClosed` reports a shard whose feed ended, and `ShardMoved` that the watch is following
  a shard to another broker by itself. A watch whose broker dies is reopened on the shard's current
  owner without an item, within `ReconnectDeadline`, and a single watch's `Reconnects` counts how often.
  If no broker takes it, the feed ends and `Error` says why; on a sharded watch the shard's
  `ShardClosed` item carries it in `WatchItem.Error`. A move or loss during a retained watch's state
  phase starts the state over on the new owner, so values already seen may arrive again.
- `ReadAsync(timeout)` returns null on a timeout and loses nothing when it times out or is cancelled.
  One read may be pending at a time. Disposing the watch ends a pending read as cancelled.
- To resume, pass `fromOffset` on a single watch: the first offset not yet seen, which is the last handled
  change's `Offset` plus one, or a `Lagged` item's `ResumeFrom`. For a sharded watch, pass
  `resume: watch.ResumeOffsets()`, which lists every shard (in ascending order) at an offset never ahead of
  what reads have handed out. `ResumeOffsets` fails with `InvalidArgument` on a single watch, and a
  retained watch takes no offsets.

### Lease tokens and other identities

A lease cache hands the writer that wins a key a token, so the holder can act with the access its lease templates
name for the key. `PutIfAbsentLeaseAsync` and `PutIfVersionLeaseAsync` are the conditional puts that ask for one; a
renewal (a put at the held version) gets a fresh token. The `LeaseWrite` holds the usual `Result`, the `Token` when
the write applied and the broker minted one, and `TokenRefused` saying why when an applied write has none (the write
stands). The token is a bearer secret, so its `ToString` leaves it out.

`WithIdentityAsync` makes a new `FelixClient` that acts as a tenant with a token, over the connections of the client
it was made from. A gateway serving many principals needs no pool of its own: each identity is its own client with
its own routing state, and the broker checks its requests against its token's grants only. Dispose it like any
client; that closes only its own streams. It shares the runtime with its parent, so disposing the parent first does
not stop it. Keep it alive while subscriptions made from it are in use. A refused token fails with `Auth`.

The identity also holds on to the parent's `TokenProvider`, so a parent that is disposed first does not cancel a
fetch the identity or its subscriptions are waiting on. A token passed as a string is fixed for the new client, so
make another when it expires, or pass a provider instead:
`WithIdentityAsync(tenant, provider, initialToken)` takes a `Func<CancellationToken, ValueTask<string>>` that
behaves as `FelixClientOptions.TokenProvider` does and runs until the identity and everything made from it are
disposed. `initialToken` may be null.

```csharp
LeaseWrite lease = await cache.PutIfAbsentLeaseAsync(
    "report", "worker-7"u8.ToArray(), ttl: TimeSpan.FromSeconds(30));

if (lease.Token is { } token)
{
    await using var holder = await client.WithIdentityAsync("t1", token.Value);
    await holder.PublishAsync("t1", "default", "events", "locked"u8.ToArray());
}
else if (lease.Result.Applied)
{
    Console.Error.WriteLine($"no token: {lease.TokenRefused}");
}
```

## Atomic commits and conditional writes

A commit writes an event and the state it changes as one record on the shard an entity key routes to.
Build it from `CommitOp`s: `Publish` or `Enqueue` for the event, `Put` and `Delete` for state. It must
hold exactly one event, and every operation must name that event's stream.

```csharp
long offset = await client.CommitAsync(
    "t1", "default", entityKey: "order-42"u8.ToArray(),
    [
        CommitOp.Publish("orders", "placed"u8.ToArray()),
        CommitOp.Put("orders", "order-42", "{...}"u8.ToArray()),
        CommitOp.Delete("orders", "cart-42"),
    ]);

StateValue state = await client.GetStateAsync(
    "t1", "default", "orders", "order-42", entityKey: "order-42"u8.ToArray());
// state.Value is the bytes (null if never written or deleted), state.Version == offset
```

- `CommitAsync` returns the offset the event is read at, which is also the version of every key it wrote.
  Pass `shard:` to commit to a named shard instead of the one the entity key hashes to, and read the
  state back with `GetStateAsync(..., shard:)`, which takes no entity key.
- A commit with no event, two events or two streams fails with `InvalidArgument` before anything is
  sent. A commit is a write: cancelled
  after it may have been sent it fails with `OutcomeUnknown`, and is not sent again.
- `GetStateAsync` returns a `StateValue` with `Value`, `Version` (the offset of the commit that wrote it)
  and `AsOf` (the last commit the answer reflects). A key never written or deleted has a null `Value`,
  which an empty value is not.
- `CommitIfAsync` and `PublishIfAsync` write only if the shard's next offset is `expectedOffset`, a
  compare-and-set on the whole shard. They return a `ConditionalWrite`. A refusal is `Written` false
  with the shard's tail in `Offset`, not an exception; nothing was written. `PublishIfAsync` takes at
  least one payload and routes by `key` (null is shard 0) or by `shard:`, not both.

### Trimming a shard's head

`TrimBeforeAsync` hides the records of one shard of a durable stream below an offset, for a single writer
that owns the shard's history, such as a state machine that has snapshotted. It is conditional like
`PublishIfAsync`: it writes only if the shard's next offset is the one you expect. The trim takes no
offset of its own, so the next write still expects that offset.

```csharp
long floor = 40;  // the first offset this writer still needs
long next = 57;   // the shard's next offset, as this writer last saw it

try
{
    ConditionalTrim trim = await client.TrimBeforeAsync(
        "acme", "games", "match-7", shard: 0, before: floor, expectedOffset: next, headers: "writer-7"u8.ToArray());
    if (!trim.Trimmed)
    {
        throw new InvalidOperationException($"another writer has the shard; its next offset is {trim.Tail}");
    }

    Console.WriteLine($"reads now start at {trim.Oldest}");
    // The trim takes no offset, so the next write expects the same one.
    Console.WriteLine($"the next write expects offset {next}");
}
catch (FelixException e) when (e.OutcomeUnknown)
{
    // The broker stopped waiting. The trim may have landed.
    Console.WriteLine("trim outcome unknown; read the shard before trimming again");
    throw;
}
```

`before` can be at most `expectedOffset`. A `ConditionalTrim` has `Trimmed`, then `Oldest` (the offset reads
of the shard start at now) and `Offset` (the expected offset the trim was written at, null when the floor already stood at
or past `before` and nothing was written), or `Tail` when refused. A stale tail is a result, not an
exception, and writes nothing. It is not retried.

Every other refusal is a `FelixException` whose `Status` says what to do next:

| Status | Meaning | Retry |
| --- | --- | --- |
| `Error` | the fleet has not finalized head trims (`feature_not_enabled`), the stream holds atomic commits or has one in flight, `before` is past `expectedOffset`, or the stream is not durable; the message names which | not until fixed; the client retries a commit in flight by itself, and returns this if it does not settle in time |
| `Auth` | the token lacks `stream.trim` | never |
| `OutcomeUnknown` | the broker stopped waiting for the trim to commit, or the call was cancelled after it was sent | outcome unknown |

A timed-out trim can be sent again unchanged. If it landed, the same call finds its floor in force and
returns `Trimmed` with no `Offset`; if it did not, it is written now. A stale tail then means another
writer moved the shard. To tell whether the first one landed, read the shard's earliest offset, or read
below the floor you asked for. A read below the floor fails with `Cursor`, and `FelixException.Cursor` carries the new floor and the trim's headers (see [When a start offset is refused](#when-a-start-offset-is-refused)). The call needs the `stream.trim`
permission, which `stream.manage` includes.

## Idempotent producers

`client.CreateProducerAsync()` asks the broker for a producer id and returns a `FelixProducer`.
Its batches are numbered per shard, and the shard's leader answers a number it already holds without
appending again, so a batch that got no answer can be sent again and cannot land twice.

```csharp
await using var producer = await client.CreateProducerAsync();

long? first = await producer.PublishAsync("t1", "default", "orders", "a"u8.ToArray());
await producer.PublishBatchAsync("t1", "default", "orders", [payloadA, payloadB], key: orderKey);
await producer.PublishBatchesAsync("t1", "default", "orders", [[payloadA, payloadB], [payloadC]]);
```

- `PublishAsync` and `PublishBatchAsync` take one sequence whatever the batch size and return the first
  record's offset (null when the broker reported none). `PublishBatchesAsync` sends several batches,
  under consecutive sequences, to shard 0.
- A failure other than a broker refusal leaves the batch in doubt: the sequence has not advanced and
  the batch may have landed. **Call again with the same payloads and key** to settle it. A different
  batch is refused without being sent until then.
- A cancel after the batch was handed over fails with `OutcomeUnknown` too, but the producer goes on with
  that batch. **Do not send it again**: it would be a new batch, written as well. If it ends in doubt the
  producer settles it itself before the shard's next batch. If the next call is instead refused with a
  `FelixException` of status `Error` saying "failed without a definite answer", send the cancelled batch
  again then.
  `WriteCancelled` on the exception is true for such a cancel and false for a batch in doubt. Check it, not
  your token: the token can fire just as the answer arrives.
- The producer retries inside a call. If one attempt may have landed and the next is refused, the call
  fails with `OutcomeUnknown`, and the next call fails with the refusal. The batch may still be in the log.
- A refusal (for example, the shard forgot the producer) ends the producer on that stream and the
  message says why. `AbandonInDoubtAsync` numbers the stream afresh under a new id; a batch given up
  that way may land twice. `GetId()` and `GetIdFor(...)` read the ids.
- Calls on one producer reach the broker in the order they were made, so start them from one thread or
  under a lock; they do not wait for each other's answers.
- `CloseAsync(timeout)` waits for what was handed over, then stops the producer; a null timeout waits as
  long as it takes. After it, every call, a second close included, fails with `Closed`. A close that
  times out fails with `Timeout` and the producer stays closed; batches already handed over may still
  be sent. A cancelled close fails as cancelled and the producer is closed all the same.
- `await using` calls `DisposeAsync`, which closes the producer (waiting up to 30 seconds), swallows a
  failed close and frees it; call `CloseAsync` first to see a failure. `Dispose` only frees it: it does
  not wait, pending calls fail as cancelled, and batches already handed over may still be sent. Both are
  safe to call more than once. A producer keeps working after its client is disposed, until it is disposed.

### Hand-offs

`PublishBatchAsync` completes when the leader answers. A caller that must keep calls in order but not wait
for each answer uses `HandOffBatchAsync` instead: it completes once the producer's task has the batch, with a
`Handed` whose `OffsetAsync` is the leader's answer. Calls handed off one after another are sent in that order,
which concurrent `PublishBatchAsync` calls do not promise. `HandOffBatchesAsync` and `HandOffAbandonAsync` are
`PublishBatchesAsync` and `AbandonInDoubtAsync` up to the hand-off, and their answer is `DoneAsync`.

```csharp
await using var producer = await client.CreateProducerAsync();

// Queue four batches in order, then collect the answers.
var pending = new List<Handed>();
for (var i = 0; i < 4; i++)
{
    pending.Add(await producer.HandOffBatchAsync(
        "t1", "default", "orders", [payloadA, payloadB], key: orderKey));
}

foreach (var handed in pending)
{
    using (handed)
    {
        try
        {
            long? first = await handed.OffsetAsync();
            Console.WriteLine($"batch landed at {first}");
        }
        catch (FelixException e) when (e.OutcomeUnknown)
        {
            // The batch is in doubt: hand it off again with the same payloads and key to settle it.
            Console.Error.WriteLine($"in doubt: {e.Message}");
        }
    }
}
```

- The answer is read once, by `OffsetAsync` or `DoneAsync`; a second read throws `InvalidOperationException`.
- The batch is sent whether or not the answer is read, and disposing the `Handed` does not stop it. A wait still
  pending when the `Handed` is disposed fails with `OutcomeUnknown`.
- A cancel before the producer's task has the batch stops it. After, the batch is still sent, and the call (or the
  wait for its answer) fails with `OutcomeUnknown`. Do not hand it off again.
- A closed producer fails the hand-off with `Closed`.

## Record headers

A record can carry its own key and named byte values next to its payload. They are stored with the
record and come back on the delivered event. `PublishWithHeadersAsync` sends one `HeaderedRecord`, and
`PublishBatchWithHeadersAsync` sends several to shard 0's owner as one frame and returns each record's offset.
A batch needs at least one record; an empty one throws `ArgumentException`, as the C call refuses a count of zero.

```csharp
await using var sub = await client.SubscribeAsync(
    "t1", "default", "events", shard: 0, StartPosition.Latest);

long? stored = await client.PublishWithHeadersAsync(
    "t1", "default", "events",
    new HeaderedRecord(
        "order 17 shipped"u8.ToArray(),
        Key: "order-17"u8.ToArray(),
        Headers:
        [
            new Header("trace", "t-1"u8.ToArray()),
            new Header("kind", "order"u8.ToArray()),
        ]));

if (await sub.ReadAsync(TimeSpan.FromSeconds(10)) is { } ev)
{
    Console.WriteLine($"{ev.Offset}: key {ev.Key?.Length} bytes");
    foreach (var header in ev.Headers ?? [])
    {
        Console.WriteLine($"{header.Name} = {header.Value.Length} bytes");
    }
}
```

The key stored with a record does not route it; the record goes where an unkeyed `PublishAsync` goes. A header
name must be non-empty UTF-8 and must not start with `felix.`, which the broker keeps for itself; one that does
fails with `InvalidArgument` and nothing is sent. A name may repeat, and order is kept. A record with no key and
no headers is published plain. A broker that did not accept record headers, or a client connected with
`DisableRecordHeaders`, fails with `Unsupported`: the headers are never dropped quietly. `FelixEvent.Key` and
`FelixEvent.Headers` are copies, and are null or empty on a plain record. Headers reach a durable stream's
subscribers, not group records.

## Publisher and timestamp

Brokers send a record's publisher and append time only when asked:

```csharp
await using var client = await FelixClient.ConnectAsync(new FelixClientOptions
{
    Addrs = ["127.0.0.1:5000"], TenantId = "t1", Token = token,
    Publishers = true, Timestamps = true,
});
```

`FelixEvent` and `GroupRecord` then carry `Publisher` (the principal), and `TimestampMicros` with
`Timestamp` as a `DateTimeOffset?`, by the clock of the broker that led the shard. Publishers add the
principal to every event batch and timestamps add eight bytes per event. A broker that does not
negotiate either, or an in-memory stream that stores no time, leaves them null; that is never an
error.

## Inspecting the cluster

A client can ask its broker what it supports and how it is laid out. Check
`GetSupportsAsync` first: a call the broker cannot answer fails without being sent, and this tells that apart
from other failures. A tenant's token is enough for the layout questions. Inspecting a shard or a broker's
subscriptions needs the `node.view:cluster:*` permission, which an operator's token has, and a broker answers for
itself only: connect to the broker you want to ask.

- `GetStreamRoutingAsync` returns a stream's shard count and `Routing` (`Modulo` or `JumpHash`). `GetCacheShardsAsync` returns a cache's.
- `GetShardOwnersAsync` returns who owns each shard of a stream or a cache, as `ShardOwner`s in shard order, with the owner's `Addr` to connect to. A shard nobody can serve has no node and says why in `Unavailable`. It is a snapshot and can be stale.
- `GetTopologyAsync` returns the brokers the connected broker names. `RefreshTopologyAsync` is what adds them to the endpoints the client tries.
- `InspectShardAsync` returns the broker's own view of one shard: role, phase, generation, fence, lease, tail and, on a leader, every replica's position.
- `ListSubscriptionsAsync` pages through the subscriptions a broker serves: each one's queue depth, capacity, overflow policy, records dropped, position against the tail, connection and principal. A `SubscriptionFilter` narrows the list, and `NextCursor` is passed back for the next page.

```csharp
FelixSupports supports = await client.GetSupportsAsync();
if (supports is { StreamShards: true, ShardOwners: true })
{
    StreamRouting routing = await client.GetStreamRoutingAsync("t1", "default", "orders");
    Console.WriteLine($"{routing.Shards} shards, {routing.Routing}");
    foreach (var owner in await client.GetShardOwnersAsync(ShardKind.Stream, "t1", "default", "orders"))
    {
        Console.WriteLine($"shard {owner.Shard}: {owner.Addr ?? owner.Unavailable}");
    }
}

if (supports.CacheShards)
{
    Console.WriteLine($"sessions has {await client.GetCacheShardsAsync("t1", "default", "sessions")} shards");
}
```

To look inside one broker, connect to it with an operator's token, here the owner of shard 0, and ask it:

```csharp
var owner = (await client.GetShardOwnersAsync(ShardKind.Stream, "t1", "default", "orders"))
    .First(o => o.Shard == 0);

await using var ops = await FelixClient.ConnectAsync(new FelixClientOptions
{
    Addrs = [owner.Addr ?? throw new InvalidOperationException("shard 0 has no owner")],
    TenantId = "t1",
    Token = inspectorToken,
});

ShardInspection view = await ops.InspectShardAsync(ShardKind.Stream, "t1", "default", "orders", shard: 0);
Console.WriteLine($"{view.NodeId} is {view.Role}, {view.Phase}, serving: {view.Serving}, tail {view.Tail}");
foreach (var replica in view.Replicas)
{
    Console.WriteLine($"  {replica.NodeId}: {replica.State}, lag {replica.Lag}");
}

// Every subscription on this broker that has dropped records, a page at a time.
var filter = new SubscriptionFilter { Stream = "orders", Dropping = true };
SubscriptionCursor? cursor = null;
do
{
    SubscriptionsPage page = await ops.ListSubscriptionsAsync(filter, limit: 100, cursor);
    foreach (var s in page.Subscriptions)
    {
        Console.WriteLine($"{s.Principal} on shard {s.Shard}: {s.Dropped} dropped, {s.Depth}/{s.Capacity} queued");
    }

    cursor = page.NextCursor;
}
while (cursor is not null);
```

The answers are typed records with the wire's fields in PascalCase, parsed from JSON the library hands over. A
field a broker leaves out is null, or an empty list.

## What is not wrapped

This binding leaves out one thing the [Rust client](/clients/rust/) has, on purpose:

- **A custom `quinn` transport** (`connect_with_policy`, `connect_any_with_transport`). It is Rust-only by
  design: it takes a Rust transport object a .NET program cannot build. TLS, the server name and client
  certificates are options on `FelixClientOptions`.

## Conformance

Fixture tests carry `[Scenario("id")]` for the scenarios of the client conformance catalogue
they cover. With `FELIX_CONFORMANCE_RESULTS` set, the test run writes the results document
`felix-conformance verify` reads. CI runs that verdict for each target framework and it blocks:
a required scenario that fails, is skipped or is never recorded fails the job. A second CI step
checks that every function `felix.h` exports is declared in the binding, with a short allowlist
(`scripts/check_csharp_bindings.py`) that gives a reason for each exception.

## Errors

Failures are `FelixException`s whose `Status` is the C ABI's status code (`Auth`,
`NotFound`, `Connection`, `ShardUnavailable`, `Overloaded`, `OutcomeUnknown` and so on).
`IsRetryable` is true for `Connection`, `ShardUnavailable` and `Overloaded`, where
nothing was applied. `OutcomeUnknown` means a write may have landed, so resend only if
it is idempotent. Cancellation is an `OperationCanceledException`, not a
`FelixException`. See [Status codes](/clients/c/#status-codes). [Errors Across Clients](/clients/errors/) maps every broker code and retry class to the type each client raises.

When a broker refused the call, `FelixException.Broker` holds what it said: the `Code`,
the `Retry` class, how long to wait (`RetryAfter`), the `Reason` and the limit that was
exceeded. It tells apart the codes that share `FelixStatus.Error`, and is null when no
broker answered.

```csharp
try
{
    await client.PublishAsync("t1", "default", "orders", "hello"u8.ToArray());
}
catch (FelixException e) when (e.Broker is { Retry: RetryClass.RetryAfter } refused)
{
    await Task.Delay(refused.RetryAfter ?? TimeSpan.FromSeconds(1));
    // ... publish it again
}
```

### When a subscription cannot go on

`SubscribeAsync` on a durable stream resumes by itself after falling behind or losing its
connection. A range does not, and an in-memory stream has no offset to resume from. For
those the read throws and `CloseReason` becomes `Failed`: subscribe again.

- `Lagged`: a range fell behind. `FelixException.ResumeFrom` is the first dropped offset.
  Subscribe after the last event you received, or from there if you received none.
- `Dropped`: a subscription to an in-memory stream fell behind. The records are gone, so
  rebuild any state you keep from the stream.
- `Connection`: the connection was lost, and records may be missing.

If a read throws and `CloseReason` is still `Open`, read again. An in-memory subscription
can also miss records when its shard moves, and nothing reports that gap.

Versions before 0.9.0 threw `Error` for the first two, and `InvalidArgument` for a broker
name that does not resolve, which is now `Connection`. An at-least-once publish whose first
attempt lost its acknowledgement and whose later attempts failed threw the last failure. It
now throws `OutcomeUnknown`, so `IsRetryable` is false.

### When a start offset is refused

A subscribe or read that starts at an offset the stream cannot serve fails with
`Status == FelixStatus.Cursor`, and `FelixException.Cursor` says where to resume. It is
null for every other status, and for the rare cursor error that arrives as text with no details.

- `Reason` is `CursorReason.TooOld` (retention or a head trim discarded the offset) or
  `CursorReason.InFuture` (it is past the tail).
- `Requested` is the offset you asked for.
- `Available` is the nearest offset that would have worked: the oldest retained after
  `TooOld`, the tail after `InFuture`. Resuming from it takes the smallest gap.
- `TrimHeaders` holds what a [head trim](#trimming-a-shards-head) was written with, so a
  reader can tell who trimmed past it. It is null when retention set the floor.

```csharp
ulong start = 7; // for example, a checkpoint plus one
try
{
    await using var sub = await client.SubscribeAsync(
        "t1", "default", "orders", shard: 0, StartPosition.FromOffset(start));
    // ... read from sub
}
catch (FelixException e) when (e.Cursor is { } refused)
{
    Console.WriteLine($"offset {refused.Requested} is {refused.Reason}; resume at {refused.Available}");
}
```

## Cancellation

Each call takes a `CancellationToken`, which cancels the native call. A cancelled
connect or subscribe hands out nothing, even if the native call finished as you cancelled. A publish, commit or producer publish cancelled after it may have been
sent fails with `OutcomeUnknown`, because it may have landed.

## Threading

A client is safe to use from several threads. Publishes in flight together may reach the
broker in any order; to keep records in order, await each one before the next.
Calls on a disposed client throw `ObjectDisposedException`. Disposing the client cancels its pending calls, which fail with `OperationCanceledException`, and `DisposeAsync` frees it off the
calling thread because the last handle can wait a few seconds for them. Subscriptions
made from a client keep working until they are disposed.
