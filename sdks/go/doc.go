// Package felix is a client for Felix, a broker that serves streams, work
// queues and a cache from one replicated log over QUIC.
//
// It binds libfelix, the C library over the Rust client, through cgo.
// Reconnection, redirects, retries and offsets are the Rust client's. Building
// needs a C compiler, CGO_ENABLED=1 and libfelix, which build-native.sh builds
// from this repository.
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
// A [Client], [Stream] and [Subscription] are safe for concurrent use. Close
// can be called at any time and more than once: calls in progress return an
// error that matches [ErrClosed].
package felix
