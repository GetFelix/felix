// Package felix is a client for Felix, a broker that serves streams, work
// queues and a cache from one replicated log over QUIC.
//
// It binds libfelix, the C library over the Rust client, through cgo.
// Reconnection, redirects, retries and offsets are the Rust client's. Building
// needs a C compiler, CGO_ENABLED=1 and libfelix, which build-native.sh builds
// from this repository. The guide is at https://docs.getfelix.dev/clients/go/.
//
// # Contexts
//
// Every call that waits takes a [context.Context]. When the context ends, the
// call is cancelled in the library and returns with an error that matches the
// context's. The context passed to [Connect] or [Stream.Subscribe] covers that
// call only, not the life of what it returns.
//
// A publish whose context ends after the record may have been sent returns an
// error that matches both [ErrOutcomeUnknown] and the context's error. Check
// for ErrOutcomeUnknown first.
//
// # Concurrency
//
// Every type with methods that take a context is safe for concurrent use. Close
// can be called at any time and more than once: calls in progress return an
// error that matches [ErrClosed].
//
// # Shards
//
// A stream is split into shards, each with its own order and offsets.
// [Stream.Subscribe] reads all of them. [Stream.SubscribeShard] reads one, from
// any offset. A publish goes to shard 0 unless [WithKey] or [WithShard] says
// otherwise.
//
// # Publishing once
//
// A publish that fails with [ErrOutcomeUnknown] may have been written, and
// sending it again can write it twice. A [Producer] can send a batch again
// safely. [Stream.PublishIf] writes only at the offset the caller expects.
//
// # Tokens
//
// [Config.Token] is used until it expires. A [TokenProvider] supplies new tokens
// for as long as the client is open. [Client.WithIdentity] makes a client for
// another user over the same connections.
package felix
