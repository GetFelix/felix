// Package native is the cgo boundary: the only package here that imports "C".
// It binds the C ABI in felix.h and returns plain Go values.
//
// # Who owns what
//
// Handles. A client, subscription, group reader or watch is owned by one
// [Handle]. A call holds the handle's read lock while it is inside the C
// function that starts it, and Close takes the write lock before it frees, so
// the library never sees a handle freed under a call that is starting. Calls
// already started are not waited for: the library completes them as cancelled.
// The first Close frees, later ones do nothing, and a Handle the garbage
// collector finds is freed the same way. A call keeps its Handle reachable
// until it returns.
//
// Calls. The library runs one callback for each call it accepts and none for a
// call it refuses. The callback finds its call through a [runtime/cgo.Handle]
// passed as user_data. The callback deletes that handle, or the caller does if
// the call was refused. No Go pointer is ever stored in C memory.
//
// Waiting. A call returns only after its callback has run, including when its
// context ends: the context cancels the library's token and the library then
// completes the call. So nothing is left running, a result that arrives with
// the cancellation is not lost, and the goroutine that made the token frees it.
//
// Callbacks. They run on the library's two runtime threads, so they copy
// what is only borrowed, close a channel and return. They never block, call
// user code or call back into the library.
//
// Token providers. The library asks for a token in a callback, which starts a
// goroutine to run the provider and returns. That goroutine answers the request
// exactly once, also when the provider panics. The library holds a
// [runtime/cgo.Handle] for the provider and gives it back in a callback, after
// the client is freed and the last request is answered.
//
// Bytes. Go memory passed in is only read during the call, because the library
// copies it before returning. Bytes coming out are copied into Go memory. An
// event is owned by the read that received it, which copies it on the calling
// goroutine and frees it.
//
// Errors. The library keeps its last error per thread, and a goroutine can
// change thread between two cgo calls. bridge.c therefore reads the error in
// the same cgo call that saw the failure.
package native
