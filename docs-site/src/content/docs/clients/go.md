---
title: "Go Client"
description: "Using the Felix Go client: installing it, linking your own libfelix, connecting, publishing, subscribing, idempotent producers, consumer groups, caches and watches, atomic commits, token refresh, errors and retries, and closing."
---

The Go client is the module `github.com/GetFelix/felix/sdks/go`, in `sdks/go` of the
Felix repository. It binds the [C library](/clients/c/) over the Rust client with
cgo, so reconnecting, following a shard that moves, retrying and counting offsets
work as they do in every other client.

:::note[Not released yet]
The Go client arrives with 0.9 and has no released version yet. `go get` does not work until
then: build it [from the repository](#link-your-own-libfelix).
:::

## Install

You need Go 1.26 or later and a C compiler:

```bash
go get github.com/GetFelix/felix/sdks/go
```

The C library comes with it, from the module for your platform in
[felix-go-native](https://github.com/GetFelix/felix-go-native). There is nothing else to
install on these platforms:

| Platform | What it needs |
| --- | --- |
| Linux x64 and arm64 | glibc 2.28 or later, as in Ubuntu 20.04, Debian 10 or RHEL 8 |
| macOS x64 and arm64 | macOS 12 or later with Go 1.26, and macOS 13 with Go 1.27 |
| Windows x64 and arm64 | A MinGW compiler, and `felix.dll` beside your program |

On Linux and macOS the library is linked into your program. On Windows, copy the DLL next to
the `.exe`, here for x64:

```bash
go list -f '{{.Dir}}' github.com/GetFelix/felix-go-native/windows_amd64
```

It prints the directory that holds `felix.dll`. The module for Arm is `windows_arm64`. The DLL
needs the [Microsoft Visual C++ Redistributable](https://learn.microsoft.com/cpp/windows/latest-supported-vc-redist)
on the machine that runs your program.

`go get`, `go mod tidy` and `go mod vendor` read the modules of all six platforms, a download
of about 40 MB. A vendor directory keeps them all too, and grows by about 140 MB. `go build`
with a complete `go.sum`, as in CI, downloads only the one for its platform.

Cross-compiling works with a C compiler for the target and `CGO_ENABLED=1`. The tests that
need a broker run in CI on Linux x64 only.

### Link your own libfelix

Do this on Alpine Linux, with an older glibc, or to use the client from the repository. Build
with the tag `felixexternal`, which links the `libfelix` that `CGO_LDFLAGS` points at, and
leaves the modules above out.

The repository has a script for it. It needs a Rust toolchain too:

```bash
git clone https://github.com/GetFelix/felix
cd felix
git checkout v0.9.0 # the version of the client that you use
source sdks/go/build-native.sh --release
```

It builds the library, copies it to `sdks/go/.native`, and sets `CGO_LDFLAGS` and
`GOFLAGS=-tags=felixexternal` in your shell, so run it with `source`. `go build` in the same
shell then uses that library. Your program loads it from that directory, so to run the program
elsewhere, set the `rpath` in `CGO_LDFLAGS` to where you install the library.

Alpine is not tested. Rust installed with `rustup` builds no shared library there unless you
first set `RUSTFLAGS="-C target-feature=-crt-static"`.

The client and the library have to be of the same version. `Connect` returns an error that
names both when they are not.

Until 0.9 is released, leave the `git checkout` out and point your module at the repository:

```bash
cd /path/to/your/module
go mod edit -require github.com/GetFelix/felix/sdks/go@v0.0.0
go mod edit -replace github.com/GetFelix/felix/sdks/go=/path/to/felix/sdks/go
```

`go build` works then. `go mod tidy` does not: it asks for the modules of every platform,
which come with the release.

## Quick start

Connect, subscribe, publish one record and read it back:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	felix "github.com/GetFelix/felix/sdks/go"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := felix.Connect(ctx, felix.Config{
		Addrs:  []string{"127.0.0.1:5000"},
		Tenant: "t1",
		Token:  os.Getenv("FELIX_TOKEN"),
		CAFile: os.Getenv("FELIX_CA_FILE"),
	})
	if err != nil {
		return err
	}
	defer client.Close()
	events := client.Stream("t1", "default", "events")

	// Subscribe before publishing: a subscription starts at the stream's end.
	sub, err := events.Subscribe(ctx)
	if err != nil {
		return err
	}
	defer sub.Close()

	if _, err := events.Publish(ctx, []byte("hello")); err != nil {
		return err
	}
	event, err := sub.Next(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("shard %d: %s\n", event.Shard, event.Payload)
	return nil
}
```

It needs a running broker, a token for tenant `t1` and the stream `t1/default/events`.
The [quick start](/getting-started/quickstart/) starts a broker,
[Getting a token](/clients/overview/#getting-a-token) covers tokens, and
[`felixctl stream create`](/getting-started/felixctl/) makes the stream.

The snippets below use `ctx`, `client` and `events` from this program, and return their
errors as it does.

## Connecting

`Config` needs `Addrs`, `Tenant` and either `Token` or `TokenProvider`. The zero value of
everything else is the default.

```go
client, err := felix.Connect(ctx, felix.Config{
	Addrs:          []string{"felix-0:5000", "felix-1:5000", "felix-2:5000"},
	Tenant:         "t1",
	Token:          token,
	ServerName:     "felix.internal",
	CAFile:         "ca.pem",
	ClientCertFile: "client.pem",
	ClientKeyFile:  "client.key",
})
if err != nil {
	return err
}
defer client.Close()
```

TLS is always on and always verified. `ServerName` is the name the broker's certificate
must carry, `localhost` when empty. `CAFile` replaces the system's certificate
authorities. Set the client certificate and key, both or neither, for a broker started
with `FELIX_TLS_CLIENT_CA`.

A program normally keeps one `Client` for its lifetime. It is safe for concurrent use, and
so is everything you open from it.

### Connecting to a cluster

`Addrs` are seeds. The client asks the one that answers which brokers exist, and keeps
your seeds whatever it says. List several, so that the first connection survives one being
down. [Every client is a cluster client](/clients/overview/#every-client-is-a-cluster-client)
describes what happens when a broker fails or a shard moves.

### Reconnecting

`Config.Reconnect` bounds how long one call keeps trying before it returns an error:

```go
client, err := felix.Connect(ctx, felix.Config{
	Addrs:  []string{"felix-0:5000", "felix-1:5000"},
	Tenant: "t1",
	Token:  token,
	Reconnect: felix.ReconnectConfig{
		Attempts:   8,
		Deadline:   20 * time.Second,
		Backoff:    100 * time.Millisecond,
		MaxBackoff: 2 * time.Second,
	},
})
if err != nil {
	return err
}
defer client.Close()
```

Leave `Attempts` at zero to get 5 attempts and to wait out a failover: a call refused because
its shard has no leader ready is then retried for 30 seconds, or until `Deadline` if that comes
first. The broker applied nothing, so no write is repeated. Any other number is exact.

`Config.Tuning` sets connection pools, queue sizes and transport windows. Most programs
leave it alone.

## Contexts

Every call that waits takes a `context.Context` and returns when it ends. The error then
matches the context's, so `errors.Is(err, context.DeadlineExceeded)` works. The context
you pass to `Connect` or `Subscribe` covers that call only. What it returns lives until
you close it.

A publish whose context ends may already have reached the broker. Its error then matches
`felix.ErrOutcomeUnknown` as well, so check for that first.

## Publishing

`Publish` sends one record and returns once the broker has accepted it:

```go
result, err := events.Publish(ctx, []byte("order placed"), felix.WithKey([]byte("customer-7")))
if err != nil {
	return err
}
if offset, ok := result.Offset(); ok {
	fmt.Println("written at", offset)
}
```

A stream is split into shards, and each shard keeps its records in order. `WithKey` picks
the shard, so records with the same key stay in order. Without a key every record goes to
shard 0. `WithShard` names the shard, for a program that does its own partitioning.

`Offset` has `ok` false when there is no offset to report: the stream is in memory, or the
publish did not wait for an answer.

| To send | Call |
| --- | --- |
| Several records to one shard, all or none | `PublishBatch` |
| Records that each have a routing key | `PublishKeyed` |
| Records that carry headers and a stored key | `PublishWithHeaders`, `PublishBatchWithHeaders` |
| Records only if nobody else has written since you looked | `PublishIf` |

`PublishKeyed` sends one batch to each shard. One batch can fail while others are written,
so look at each result:

```go
results, err := events.PublishKeyed(ctx, []felix.KeyedRecord{
	{Key: []byte("customer-7"), Payload: []byte("order placed")},
	{Key: []byte("customer-9"), Payload: []byte("order shipped")},
})
if results == nil && err != nil {
	return err // Nothing is known about any record.
}
for i, result := range results {
	if result.Err != nil {
		log.Printf("record %d: %v", i, result.Err)
	}
}
```

`PublishIf` writes only at the offset you expect, which is the shard's next one. If
somebody else wrote first, `written` is false and `offset` is where the shard is now:

```go
offset, written, err := events.PublishIf(ctx, [][]byte{[]byte("step 5")}, expected, felix.WithShard(0))
if err != nil {
	return err
}
if !written {
	return fmt.Errorf("another writer got there first: the shard is at %d", offset)
}
```

### Without waiting for the broker

`WithAck(felix.AckNone)` returns as soon as the record is queued in the client. Nothing
reports a later failure. `Close` drops what is still queued, so call `FinishPublishing` first:

```go
for _, reading := range readings {
	if _, err := events.Publish(ctx, reading, felix.WithAck(felix.AckNone)); err != nil {
		return err
	}
}
if err := client.FinishPublishing(ctx); err != nil {
	return err
}
```

`FinishPublishing` ends publishing on that client. Subscriptions, caches and groups keep working.

### Idempotent producers

A publish that fails with `ErrOutcomeUnknown` may have been written, and sending it again
can write it twice. A `Producer` numbers its batches, so the broker recognises one it
already has:

```go
producer, err := client.OpenProducer(ctx)
if err != nil {
	return err
}
defer producer.Close()

// ctx bounds the whole loop.
for {
	_, err = producer.Publish(ctx, events, []byte("charge customer 7"))
	inDoubt := errors.Is(err, felix.ErrOutcomeUnknown) || errors.Is(err, felix.ErrConnection)
	if !inDoubt || ctx.Err() != nil {
		break
	}
	time.Sleep(200 * time.Millisecond) // The same payload again settles it.
}
if err != nil {
	return err
}
```

Send the same payload again until you get an answer. Until then the producer refuses any
other batch for that shard. The exception is a call that your own context ended: the
producer goes on with that batch by itself, so do not send it again. If your next publish is
then refused with "failed without a definite answer", send the cancelled batch again first.

To keep several batches in flight from one goroutine, hand them off and wait later. They
are sent in the order you handed them off:

```go
var pending []*felix.Handed
for _, batch := range batches {
	handed, err := producer.HandOffBatch(ctx, events, batch)
	if err != nil {
		return err
	}
	defer handed.Close()
	pending = append(pending, handed)
}
for _, handed := range pending {
	if _, err := handed.Wait(ctx); err != nil {
		return err
	}
}
if err := producer.Shutdown(ctx); err != nil {
	return err
}
```

`Shutdown` waits for everything the producer was given. When `ctx` ends first it returns
an error, and the batches without an answer stay in doubt. `Close` on a `Handed` frees its
answer and does not stop its batch. A `Wait` that ends with its context does not stop it either.
The error matches `ErrOutcomeUnknown`: do not send the batch again. After `Wait` it does nothing, so the loop above defers it
for the ones an early return leaves behind.

## Subscribing

`Subscribe` reads every shard of a stream. Events of one shard arrive in order. There is no
order between shards.

```go
sub, err := events.Subscribe(ctx, felix.StartEarliest())
if err != nil {
	return err
}
defer sub.Close()

var last error
for event, err := range sub.Events(ctx) {
	if last = err; err != nil {
		log.Printf("subscription: %v", err)
		continue // The loop goes on by itself if it can, and ends if it cannot.
	}
	handle(event)
}
return last // Why it ended, such as a token that was refused.
```

A subscription starts at the stream's end unless you pass `StartEarliest` or `ResumeFrom`.
The loop ends when the stream is deleted, when `ctx` ends, or after an error that needs
your decision. `Next` returns one event at a time if you prefer that. Both can be called
from several goroutines, and each event goes to one of them.

On a durable stream the client resumes each shard after its last event when a broker or
connection is lost. If records were removed before you read them, the error matches
`ErrDropped`: `Error.Shard` and `Error.Missed` say which offsets are gone. An in-memory stream has nothing to resume
from. What you were too slow to read, or what was published while the shard moved, is lost,
and the same error tells you.

### Picking up after a restart

`Positions` says where each shard has got to. Store it after handling the events, and pass
it back with `ResumeFrom`:

```go
sub, err := events.Subscribe(ctx, felix.ResumeFrom(positions), felix.StartEarliest())
for err != nil {
	// The records at a saved position can be gone when you come back.
	var e *felix.Error
	if !errors.As(err, &e) || e.Cursor == nil {
		return err
	}
	shard, ok := e.Shard()
	if !ok {
		return err
	}
	log.Printf("shard %d: skipping from %d to %d", shard, e.Cursor.Requested, e.Cursor.Available)
	positions[shard] = e.Cursor.Available
	sub, err = events.Subscribe(ctx, felix.ResumeFrom(positions), felix.StartEarliest())
}
defer sub.Close()

for {
	var last error
	for event, err := range sub.Events(ctx) {
		if last = err; err != nil {
			log.Printf("subscription: %v", err)
			continue
		}
		handle(event)
		savePositions(sub.Positions())
	}
	if !errors.Is(last, felix.ErrDropped) {
		return last
	}
	// Records were removed before they were read. The positions are past them now,
	// and the subscription is still open.
	savePositions(sub.Positions())
}
```

`positions` is what you saved, or an empty `felix.Positions{}` the first time.
`StartEarliest` is for a shard that has no saved position. If you store positions only now
and then, the events after the last saved one are delivered again.

### One shard

`SubscribeShard` reads one shard, from any offset. `EndBefore` makes it stop:

```go
sub, err := events.SubscribeShard(ctx, 0, felix.StartAt(1200), felix.EndBefore(1700))
if err != nil {
	return err
}
defer sub.Close()

for event, err := range sub.Events(ctx) {
	if err != nil {
		return err
	}
	handle(event)
}
```

A subscription with an end does not resume after a failure. Subscribe again from the
offset after the last event you handled.

`ReadShard` returns one page of records without a subscription, and does not wait for new
ones. `OffsetForTime` finds where to start for a point in time. Together they read the last
hour:

```go
from, ok, err := events.OffsetForTime(ctx, 0, time.Now().Add(-time.Hour))
if err != nil {
	return err
}
for ok {
	page, err := events.ReadShard(ctx, 0, from, felix.WithMaxRecords(500))
	if err != nil {
		return err
	}
	for _, record := range page.Records {
		fmt.Printf("%d %s\n", record.Offset, record.Payload)
	}
	ok = page.Next > from // A page can be empty and still not be the last.
	from = page.Next
}
```

### Who published it, and when

`Config.Publishers` and `Config.Timestamps` ask the broker for the publisher and the time of
each record. They arrive as `Event.Publisher` and `Event.Timestamp`. Only durable streams
have times.

## Consumer groups

A consumer group is a work queue on a stream. Its members share the records. Each record is
claimed by one member, which has to settle it. If it doesn't, the record is handed out again
once the claim runs out.

```go
group := events.Group("billing")
reader, err := group.Open(ctx)
if err != nil {
	return err
}
defer reader.Close()

pause := func(d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}
for ctx.Err() == nil {
	records, err := reader.Poll(ctx, 10)
	var e *felix.Error
	if errors.As(err, &e) {
		// Polling again is safe: a claim nobody settles runs out.
		class, wait := e.Retry()
		if class == felix.RetryFatal {
			return err
		}
		log.Printf("poll: %v", err)
		pause(max(wait, 200*time.Millisecond))
		continue
	}
	for _, record := range records {
		if err := process(record.Payload); err != nil {
			log.Printf("offset %d: %v", record.Offset, err)
			if err := group.Nack(ctx, record, 5*time.Second); err != nil {
				log.Printf("nack: %v", err)
			}
			continue
		}
		if err := group.Ack(ctx, record); err != nil {
			log.Printf("ack: %v", err) // The record can be handed out again.
		}
	}
	if len(records) == 0 {
		pause(200 * time.Millisecond) // Poll does not wait.
	}
}
```

A record can be delivered more than once, so make the work safe to repeat. `Extend`
lengthens a claim for slow work, and `DeadLetter` gives up on a record. `PollShard` can wait
for work on one shard.

Creating, moving and deleting a group, and handling its dead letters, need the
`group.manage` permission:

```go
group := admin.Stream("t1", "default", "events").Group("billing")
if _, err := group.Create(ctx, felix.StartEarliest()); err != nil {
	return err
}
dead, err := group.DeadLetters(ctx, 0)
if err != nil {
	return err
}
for _, offset := range dead {
	if err := group.Redrive(ctx, 0, offset); err != nil {
		return err
	}
}
```

## Caches

```go
sessions := client.Cache("t1", "default", "sessions")
if err := sessions.Put(ctx, "user-7", []byte("signed in"), 30*time.Minute); err != nil {
	return err
}
value, ok, err := sessions.Get(ctx, "user-7")
if err != nil {
	return err
}
if ok {
	fmt.Printf("%s\n", value)
}
```

A time to live of 0 keeps the value for ever. `AddCounter` and `Counter` work on counters,
which live beside the values under their own keys.

`PutIfAbsent` and `PutIfVersion` write only if the key is as you expect. This reads a value,
changes it, and starts over if somebody else changed it meanwhile:

```go
for {
	value, version, ok, err := settings.GetVersion(ctx, "limits")
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("there are no limits to change")
	}
	write, err := settings.PutIfVersion(ctx, "limits", raise(value), 0, version)
	if err != nil {
		return err
	}
	if write.Applied {
		break
	}
}
```

### Watching for changes

```go
watch, err := settings.WatchPrefix(ctx, "feature/", felix.WithState())
if err != nil {
	return err
}
defer watch.Close()

for change, err := range watch.Changes(ctx) {
	if err != nil {
		return err
	}
	switch change.Kind {
	case felix.ChangePut:
		apply(change.Key, change.Value)
	case felix.ChangeDelete:
		remove(change.Key)
	case felix.ChangeStateComplete:
		log.Print("up to date")
	}
}
```

`WithState` delivers what the cache holds now before later changes. A watch that falls too far
behind ends with `ErrLagged`. Open a new one with `WithState` to begin again, or pass the old
one's `Positions` to `ResumeWatch`. `WatchKey`
watches a single key.

## Atomic commits

A commit writes one event and changes to the stream's state as one record. A reader sees
both or neither:

```go
order := felix.EntityKey([]byte("order-42"))
_, err := orders.Commit(ctx, order, felix.Commit{
	Event: []byte("order 42 shipped"),
	Changes: []felix.StateChange{
		felix.PutState("status", []byte("shipped")),
		felix.DeleteState("reserved"),
	},
})
if err != nil {
	return err
}
status, err := orders.State(ctx, order, "status")
if err != nil {
	return err
}
fmt.Printf("%s\n", status.Value)
```

`CommitIf` commits only if nothing was written to the shard since you looked.
[Atomic commits](/features/atomic-commits/) has the details.

## Getting and refreshing a token

A token lasts 15 minutes by default. A program that runs longer sets
`Config.TokenProvider`, a function that returns a fresh one. The client calls it when it is
about to authenticate and holds no token, when its token is past two thirds of its life, or
when a broker has just refused it.

This provider exchanges an identity provider's token at the control plane, and uses the
refresh token it gets back while that lasts:

```go
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	felix "github.com/GetFelix/felix/sdks/go"
)

// tokens gets Felix tokens for one tenant from the control plane. The client
// never makes two calls at once, so it needs no lock.
type tokens struct {
	url     string // Such as https://controlplane:8443/v1/tenants/t1/token
	idToken func(context.Context) (string, error)
	refresh string
}

func (t *tokens) fetch(ctx context.Context) (string, error) {
	if t.refresh != "" {
		token, status, err := t.post(ctx, "/refresh", "", map[string]any{"refresh_token": t.refresh})
		if err != nil || status == http.StatusOK {
			return token, err
		}
		t.refresh = "" // It has ended or was revoked. Exchange again.
	}
	id, err := t.idToken(ctx)
	if err != nil {
		return "", err
	}
	token, status, err := t.post(ctx, "/exchange", id, map[string]any{
		"requested": []string{"stream.publish", "stream.subscribe"},
		"resources": []string{"stream:t1/default/*"},
	})
	if err == nil && status != http.StatusOK {
		err = fmt.Errorf("the control plane answered %d to the exchange", status)
	}
	return token, err
}

func (t *tokens) post(ctx context.Context, path, bearer string, body any) (token string, status int, err error) {
	data, err := json.Marshal(body)
	if err != nil {
		return "", 0, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, t.url+path, bytes.NewReader(data))
	if err != nil {
		return "", 0, err
	}
	request.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		request.Header.Set("Authorization", "Bearer "+bearer)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return "", 0, err
	}
	defer response.Body.Close()
	switch {
	case response.StatusCode >= 500:
		return "", 0, fmt.Errorf("the control plane answered %s", response.Status)
	case response.StatusCode != http.StatusOK:
		return "", response.StatusCode, nil
	}
	var answer struct {
		Token   string `json:"felix_token"`
		Refresh string `json:"refresh_token"` // Each one works once.
	}
	if err := json.NewDecoder(response.Body).Decode(&answer); err != nil {
		return "", 0, err
	}
	t.refresh = answer.Refresh
	return answer.Token, response.StatusCode, nil
}

func connect(ctx context.Context, idToken func(context.Context) (string, error)) (*felix.Client, error) {
	provider := &tokens{url: "https://controlplane:8443/v1/tenants/t1/token", idToken: idToken}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	return felix.Connect(ctx, felix.Config{
		Addrs:         []string{"felix-0:5000"},
		Tenant:        "t1",
		TokenProvider: provider.fetch,
	})
}
```

The provider runs on its own goroutine, and the client never makes two calls at once. Its
context ends after 30 seconds, and when the client and everything opened from it are closed.
If it fails while the old token still works, the client keeps that one and asks again about
five seconds later. Otherwise the call that needed the token fails with `ErrAuth` and your
error's text. Do not call the client from its own provider.

`Client.WithIdentity` makes a second client that acts as another user over the same
connections, for a gateway that serves many users.

## Errors

Every error from this package is a `*felix.Error`. Test its class with `errors.Is`:

```go
_, err := events.Publish(ctx, []byte("hello"))
switch {
case err == nil:
case errors.Is(err, felix.ErrOutcomeUnknown):
	log.Print("it may have been written: check before sending it again")
case errors.Is(err, felix.ErrAuth):
	log.Print("the token was refused, or may not publish here")
default:
	return err
}
```

`Retry` says what may be done about a failure. The client has already retried what is safe to
retry:

```go
var e *felix.Error
if errors.As(err, &e) {
	switch class, pause := e.Retry(); class {
	case felix.RetryNow, felix.RetryAfterPause:
		time.Sleep(max(pause, 100*time.Millisecond)) // Nothing was applied. Send it again.
	case felix.RetryIfIdempotent:
		log.Print("send it again only if doing it twice is harmless")
	case felix.RetrySubscribe:
		log.Print("open a new subscription")
	case felix.RetryFatal:
		return err
	}
}
```

| Error | Meaning |
| --- | --- |
| `ErrConnection` | No broker could be reached, or the connection was lost |
| `ErrShardUnavailable` | No broker can serve the shard right now, usually because it is moving |
| `ErrOverloaded` | The broker is shedding load |
| `ErrOutcomeUnknown` | A write may or may not have been applied |
| `ErrAuth` | The token was refused, or lacks a permission |
| `ErrNotFound` | No such tenant, namespace, stream or cache |
| `ErrCursor` | The start offset is gone or in the future. `Error.Cursor` says where you can start, and `Error.Shard` on which shard |
| `ErrDropped` | Records were missed. `Error.Shard` and `Error.Missed` say which, when that is known |
| `ErrLagged` | The reader fell behind and has to be opened again |
| `ErrSubscriptionEnded` | The subscription is over. `Error.EndReason` says why |
| `ErrInvalidArgument` | A value was wrong. Nothing was sent |
| `ErrUnsupported` | The broker does not offer the call |
| `ErrCanceled` | The context ended or something was closed, and nothing was applied |
| `ErrClosed` | You closed the client or subscription |
| `ErrFailed` | Anything else. `Error.Broker.Code` has the broker's own code |

`Error.Broker` holds what the broker said, when it said something. Do not match on message
text, which can change. [Errors across clients](/clients/errors/) lists every broker code.

## Closing

`Close` on a client ends calls in progress with an error that matches `ErrClosed`, and always
returns nil. Subscriptions, watches and producers have their own `Close` and keep working until
you call it. To stop without losing records, stop publishing, call `Producer.Shutdown` for each
producer and `Client.FinishPublishing` if you publish with `AckNone`, and then close.

## Asking the cluster

`Stream.Shards`, `Routing` and `ShardOwners` say how a stream is split and which broker leads
each shard. `Client.Topology`, `Endpoints` and `Connections` show the brokers the client knows
and uses. `Stream.InspectShard` and `Client.ListSubscriptions` report one broker's own view, and
need the `node.view` permission.

`Stream.TrimBefore` removes a shard's oldest records. It needs the `stream.trim` permission.

## What is not covered

The Go client passes every required scenario of the
[conformance suite](/clients/overview/#the-conformance-suite). It leaves these optional ones
out:

| Scenario | Why |
| --- | --- |
| `queue.group_configure_sets_claims` | The C library has no call to set how a group stores its claims. Use `felixctl` for that. |
| `client.stream_deleted_is_reported` | `Error.EndReason` reports it, but it is tested against a stand-in for the library, not a broker. |
| `sharded.a_lost_shard_is_surfaced` | `Next` reports it, tested in the same way. |
| `ack.duplicate_reports_the_original_offset` | A `Producer` numbers its own batches, so a program cannot send one twice on purpose. |
| `ack.offset_negotiated` | The library always asks the broker for offsets. |

`CGO_ENABLED=0` builds are not supported, and Alpine Linux needs [a libfelix that you
build](#link-your-own-libfelix).
