package native

import (
	"context"
	"runtime"
	"sync"
	"unsafe"
)

// Handle owns one native client or subscription.
type Handle struct {
	state   *handleState
	cleanup runtime.Cleanup
}

// handleState is apart from Handle so that the garbage collector's cleanup can
// hold it without keeping the Handle alive.
type handleState struct {
	mu   sync.RWMutex
	ptr  unsafe.Pointer // nil once closed
	free func(unsafe.Pointer)
	// tokens is held until ptr is freed, and is nil without a token provider.
	tokens *TokenSource
}

func newHandle(ptr unsafe.Pointer, free func(unsafe.Pointer)) *Handle {
	live.handles.Add(1)
	h := &Handle{state: &handleState{ptr: ptr, free: free}}
	// Freeing a client can wait seconds for its runtime to stop, which would
	// hold up every other cleanup in the program.
	h.cleanup = runtime.AddCleanup(h, func(s *handleState) { go s.close() }, h.state)
	return h
}

// open runs a call that makes a handle, on parent or on no handle when that is
// nil. The new handle holds tokens from before the call, so that closing parent
// meanwhile does not end a fetch that the new handle needs.
func open(ctx context.Context, parent *Handle, tokens *TokenSource, start starter) (*Handle, *Failure) {
	tokens.hold()
	h, failure := invoke[*Handle](ctx, parent, start)
	if failure != nil {
		tokens.release()
		return nil, failure
	}
	h.state.tokens = tokens
	return h, nil
}

// openFrom is open for a handle that uses the tokens of the one it is made from.
func openFrom(ctx context.Context, parent *Handle, start starter) (*Handle, *Failure) {
	return open(ctx, parent, parent.state.tokens, start)
}

// Close frees the native object. Calls pending on it complete as cancelled.
func (h *Handle) Close() {
	h.cleanup.Stop()
	h.state.close()
	runtime.KeepAlive(h)
}

func (s *handleState) close() {
	s.mu.Lock()
	ptr := s.ptr
	s.ptr = nil
	s.mu.Unlock()
	// Outside the lock: no call can be inside or get in, and this can block.
	if ptr != nil {
		s.free(ptr)
		s.tokens.release()
		live.handles.Add(-1)
	}
}

// enter returns the native pointer and holds off Close until leave. After
// Close it returns nil, and leave must not be called.
func (h *Handle) enter() unsafe.Pointer {
	h.state.mu.RLock()
	if h.state.ptr == nil {
		h.state.mu.RUnlock()
		return nil
	}
	return h.state.ptr
}

func (h *Handle) leave() {
	h.state.mu.RUnlock()
	runtime.KeepAlive(h)
}

// Closed reports whether Close has been called.
func (h *Handle) Closed() bool {
	h.state.mu.RLock()
	defer h.state.mu.RUnlock()
	return h.state.ptr == nil
}
