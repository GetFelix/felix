package native

// #include <stdlib.h>
// #include "bridge.h"
import "C"

import (
	"context"
	"runtime"
	"runtime/cgo"
	"sync/atomic"
	"unsafe"
)

// Status codes this package makes decisions on. The rest pass through.
const (
	StatusCancelled       = C.FELIX_STATUS_CANCELLED
	StatusInvalidArgument = C.FELIX_STATUS_INVALID_ARGUMENT
	StatusOutcomeUnknown  = C.FELIX_STATUS_OUTCOME_UNKNOWN
)

// Failure is why a call did not do what it was asked.
type Failure struct {
	Status  int32
	Message string
	Cursor  *Cursor
	Broker  *BrokerError
	// ResumeFrom is the first dropped offset, for StatusLagged.
	ResumeFrom Offset
	// Shard is the one that kept a call over every shard from opening, if
	// HasShard.
	Shard    uint32
	HasShard bool
	// Context is the context's error when the caller's context ended the call.
	Context error
	// HandleClosed says the client or subscription was closed on this side.
	HandleClosed bool
	// A cancel is why the outcome of a write is unknown.
	writeCancelled bool
}

// Cursor is where a refused start offset could have started instead.
type Cursor struct {
	InFuture    bool
	Requested   uint64
	Available   uint64
	Trimmed     bool
	TrimHeaders []byte
}

// BrokerError is what the broker said when it refused a call.
type BrokerError struct {
	Code, Reason string
	Retry        uint32 // FELIX_RETRY_*
	RetryAfterMS uint64 // 0 when the broker gave none
	LimitBytes   uint64 // 0 when the broker gave none
}

// Counts of what the library or this package still holds, for leak tests.
type Counts struct {
	Handles, Calls, Tokens, Events int64
	// Sources are the token providers the library may still call, and Fetches
	// the calls of them that have not been answered.
	Sources, Fetches int64
}

var live struct {
	handles, calls, tokens, events, sources, fetches atomic.Int64
}

// Live returns the current counts. All are zero once every handle is closed
// and every call has returned.
func Live() Counts {
	return Counts{
		Handles: live.handles.Load(),
		Calls:   live.calls.Load(),
		Tokens:  live.tokens.Load(),
		Events:  live.events.Load(),
		Sources: live.sources.Load(),
		Fetches: live.fetches.Load(),
	}
}

// call is one accepted call. The callback writes value and failure and then
// closes done, which publishes them to the waiting goroutine.
type call[T any] struct {
	done    chan struct{}
	value   T
	failure *Failure
}

// starter starts a call in the library. ptr is the handle's native pointer,
// and is valid only until starter returns.
type starter func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus

// invoke starts a call on h, or on no handle when h is nil, and waits for its
// callback.
func invoke[T any](ctx context.Context, h *Handle, start starter) (value T, failure *Failure) {
	if err := ctx.Err(); err != nil {
		return value, &Failure{Status: StatusCancelled, Context: err}
	}

	var token *C.FelixCancelToken
	if ctx.Done() != nil {
		token = C.felix_cancel_token_new()
		live.tokens.Add(1)
		defer func() {
			C.felix_cancel_token_free(token)
			live.tokens.Add(-1)
		}()
	}

	c := &call[T]{done: make(chan struct{})}
	id := cgo.NewHandle(c)
	live.calls.Add(1)
	refused := func(f *Failure) (T, *Failure) {
		id.Delete()
		live.calls.Add(-1)
		return value, f
	}

	var ptr unsafe.Pointer
	if h != nil {
		if ptr = h.enter(); ptr == nil {
			return refused(&Failure{Status: StatusCancelled, HandleClosed: true})
		}
	}
	var cerr C.felixgo_error
	status := start(ptr, token, C.uintptr_t(id), &cerr)
	if h != nil {
		h.leave()
	}
	if status != C.FELIX_STATUS_OK {
		return refused(ownedFailure(&cerr))
	}

	cancelled := false
	select {
	case <-c.done:
	case <-ctx.Done():
		cancelled = true
		C.felix_cancel_token_cancel(token)
		<-c.done
	}
	// Collected any earlier, h would be freed and the call cancelled.
	runtime.KeepAlive(h)

	switch f := c.failure; {
	case f == nil:
	// An unknown outcome is not the cancel's work because one came too: a batch
	// in doubt has to be published again, and a cancelled one must not.
	case f.Status != StatusCancelled && !f.writeCancelled:
	case cancelled:
		f.Context = ctx.Err()
	case h != nil:
		// Only closing the handle cancels a call whose context is live.
		f.HandleClosed = true
	}
	return c.value, c.failure
}

// complete ends the call that id names. It runs in the library's callback.
func complete[T any](id C.uintptr_t, cerr *C.felixgo_error, value T) {
	h := cgo.Handle(id)
	c := h.Value().(*call[T])
	h.Delete()
	live.calls.Add(-1)
	c.value = value
	if cerr.status != C.FELIX_STATUS_OK {
		c.failure = borrowedFailure(cerr)
	}
	close(c.done)
}

func borrowedFailure(cerr *C.felixgo_error) *Failure {
	f := &Failure{Status: int32(cerr.status), writeCancelled: bool(cerr.write_cancelled)}
	if cerr.message != nil {
		f.Message = C.GoString(cerr.message)
	}
	if cerr.has_cursor {
		f.Cursor = &Cursor{
			InFuture:  cerr.cursor.reason == C.FELIX_CURSOR_IN_FUTURE,
			Requested: uint64(cerr.cursor.requested),
			Available: uint64(cerr.cursor.available),
			Trimmed:   bool(cerr.cursor.has_trim_headers),
		}
		if f.Cursor.Trimmed {
			f.Cursor.TrimHeaders = copyBytes(cerr.cursor.trim_headers, cerr.cursor.trim_headers_len)
		}
	}
	if cerr.has_broker {
		f.Broker = &BrokerError{
			Code:  C.GoString(cerr.broker.code),
			Retry: uint32(cerr.broker.retry),
		}
		if cerr.broker.reason != nil {
			f.Broker.Reason = C.GoString(cerr.broker.reason)
		}
		if cerr.broker.has_retry_after {
			f.Broker.RetryAfterMS = uint64(cerr.broker.retry_after_ms)
		}
		if cerr.broker.has_limit {
			f.Broker.LimitBytes = uint64(cerr.broker.limit_bytes)
		}
	}
	f.Shard, f.HasShard = uint32(cerr.shard), bool(cerr.has_shard)
	f.ResumeFrom = Offset{uint64(cerr.resume_from), bool(cerr.has_resume_from)}
	return f
}

// ownedFailure is for a felixgo_* function that returned the failure itself.
func ownedFailure(cerr *C.felixgo_error) *Failure {
	f := borrowedFailure(cerr)
	C.free(unsafe.Pointer(cerr.message))
	return f
}

// copyBytes returns a Go copy, never nil.
func copyBytes(data *C.uint8_t, n C.size_t) []byte {
	out := make([]byte, int(n))
	if n > 0 {
		copy(out, unsafe.Slice((*byte)(unsafe.Pointer(data)), int(n)))
	}
	return out
}

// bytePtr is where b starts, for a call that only reads it before returning.
// It is null only for a nil slice, so an empty key stays a key.
func bytePtr(b []byte) *C.uint8_t {
	if b == nil {
		return nil
	}
	if len(b) == 0 {
		b = emptyBytes[:]
	}
	return (*C.uint8_t)(unsafe.SliceData(b))
}

var emptyBytes [1]byte

//export felixgoOnDone
func felixgoOnDone(call C.uintptr_t, err *C.felixgo_error) { complete(call, err, struct{}{}) }
