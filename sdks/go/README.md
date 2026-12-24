# Felix for Go

[Felix](https://github.com/GetFelix/felix) is a broker that serves streams, work queues and a cache from one replicated log, over QUIC. This is the Go client. It publishes to and reads streams, runs consumer groups, uses the cache and counters, and follows a cluster as brokers fail and shards move. It binds the Felix C library over the Rust client with cgo, so reconnecting, retrying and counting offsets work as they do there.

The Go client arrives with Felix 0.9 and has no released version yet.

## Build

You need Go 1.26 or later, a C compiler, and a Rust toolchain to build the C library:

```bash
git clone https://github.com/GetFelix/felix
cd felix
source sdks/go/build-native.sh --release
```

The script builds `libfelix`, copies it to `sdks/go/.native` and sets `CGO_LDFLAGS` and `GOFLAGS` in your shell. Then point your own module at the checkout:

```bash
cd /path/to/your/module
go mod edit -require github.com/GetFelix/felix/sdks/go@v0.0.0
go mod edit -replace github.com/GetFelix/felix/sdks/go=/path/to/felix/sdks/go
```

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

It needs a running broker, a token for tenant `t1` and the stream `t1/default/events`. The [quick start](https://docs.getfelix.dev/getting-started/quickstart/) starts a broker, [Getting a token](https://docs.getfelix.dev/clients/overview/#getting-a-token) covers tokens, and [`felixctl stream create`](https://docs.getfelix.dev/getting-started/felixctl/) makes the stream.

## What it covers

- Publishing by key, to a named shard, with headers, in batches, or only at an expected offset
- Subscribing to every shard or one, from an offset or a time, and resuming after a restart
- Idempotent producers, with hand-offs that keep several batches in flight in order
- Consumer groups: poll, acknowledge, retry later, extend a claim, dead letters
- Caches, counters, conditional writes, lease tokens and watches
- Atomic commits of an event with changes to a stream's state
- Token refresh, client certificates, and clients that act as another user over the same connections
- What the cluster looks like: brokers, shard owners, one shard's state, open subscriptions

## Errors

Every error is a `*felix.Error`. Test its class with `errors.Is`, and ask `Retry` what may be done about it:

```go
_, err := events.Publish(ctx, []byte("hello"))
if errors.Is(err, felix.ErrOutcomeUnknown) {
	log.Print("it may have been written: check before sending it again")
}
var e *felix.Error
if errors.As(err, &e) {
	class, pause := e.Retry()
	log.Printf("%v after %v: %v", class, pause, e)
}
```

The client has already retried what is safe to retry when it returns an error.

## Supported platforms

Linux and macOS on x64 and arm64, and Windows on x64. It needs `CGO_ENABLED=1`.

To run the tests, use `go test -tags felixfake ./...`, which needs no Rust, or `go test ./...` after the build above.

## Documentation

- [Go client guide](https://docs.getfelix.dev/clients/go/)
- [Choosing a client](https://docs.getfelix.dev/clients/overview/)
- [Errors across clients](https://docs.getfelix.dev/clients/errors/)

## License

Apache-2.0.
