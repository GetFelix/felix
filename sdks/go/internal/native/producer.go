package native

// #include "bridge.h"
import "C"

import (
	"context"
	"errors"
	"time"
	"unsafe"
)

// Producer owns a producer whose batches are numbered.
type Producer struct{ *Handle }

// OpenProducer asks the broker for a producer id. The producer outlives c.
func (c *Client) OpenProducer(ctx context.Context) (*Producer, *Failure) {
	h, failure := openFrom(ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		return C.felixgo_open_producer((*C.FelixClient)(ptr), cancel, call, err)
	})
	if failure != nil {
		return nil, failure
	}
	return &Producer{h}, nil
}

//export felixgoOnProducer
func felixgoOnProducer(call C.uintptr_t, err *C.felixgo_error, producer *C.FelixProducer) {
	var h *Handle
	if producer != nil {
		h = newHandle(unsafe.Pointer(producer), func(p unsafe.Pointer) {
			C.felix_producer_free((*C.FelixProducer)(p))
		})
	}
	complete(call, err, h)
}

// ID is the id batches for name go out under, or the producer's own when name
// is nil.
func (p *Producer) ID(name *StreamName) (uint64, *Failure) {
	ptr := p.enter()
	if ptr == nil {
		return 0, &Failure{Status: StatusCancelled, HandleClosed: true}
	}
	defer p.leave()
	var tenant, ns, stream *C.char
	if name != nil {
		tenant, ns, stream = name.pointers()
	}
	var out C.uint64_t
	var err C.felixgo_error
	if C.felixgo_producer_id((*C.FelixProducer)(ptr), tenant, ns, stream, &out, &err) != C.FELIX_STATUS_OK {
		return 0, ownedFailure(&err)
	}
	return uint64(out), nil
}

// publishBatch starts a publish or its hand-off.
func (p *Producer) publishBatch(handOff bool, name *StreamName, payloads [][]byte, key []byte) starter {
	data, lens := flatten(payloads)
	return func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream := name.pointers()
		return C.felixgo_producer_publish(C.bool(handOff), (*C.FelixProducer)(ptr), tenant, ns, stream,
			bytePtr(data), unsafe.SliceData(lens), C.size_t(len(lens)), bytePtr(key), C.size_t(len(key)),
			cancel, call, err)
	}
}

func (p *Producer) publishBatches(handOff bool, name *StreamName, batches [][][]byte) starter {
	var all [][]byte
	sizes := make([]C.size_t, len(batches))
	for i, batch := range batches {
		all = append(all, batch...)
		sizes[i] = C.size_t(len(batch))
	}
	data, lens := flatten(all)
	return func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream := name.pointers()
		return C.felixgo_producer_publish_batches(C.bool(handOff), (*C.FelixProducer)(ptr), tenant, ns, stream,
			bytePtr(data), unsafe.SliceData(lens), C.size_t(len(lens)), unsafe.SliceData(sizes), C.size_t(len(sizes)),
			cancel, call, err)
	}
}

func (p *Producer) abandon(handOff bool, name *StreamName) starter {
	return func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream := name.pointers()
		return C.felixgo_producer_abandon(C.bool(handOff), (*C.FelixProducer)(ptr), tenant, ns, stream, cancel, call, err)
	}
}

// PublishBatch returns the offset of the batch's first record.
func (p *Producer) PublishBatch(ctx context.Context, name *StreamName, payloads [][]byte, key []byte) (Offset, *Failure) {
	return invoke[Offset](ctx, p.Handle, p.publishBatch(false, name, payloads, key))
}

// PublishBatches sends several batches to shard 0.
func (p *Producer) PublishBatches(ctx context.Context, name *StreamName, batches [][][]byte) *Failure {
	_, failure := invoke[struct{}](ctx, p.Handle, p.publishBatches(false, name, batches))
	return failure
}

// Abandon gives up on the batches in doubt.
func (p *Producer) Abandon(ctx context.Context, name *StreamName) *Failure {
	_, failure := invoke[struct{}](ctx, p.Handle, p.abandon(false, name))
	return failure
}

// Finish waits for what the producer was given and stops it. The handle still
// has to be closed. The failure has a Context when ctx ended the wait.
func (p *Producer) Finish(ctx context.Context) *Failure {
	// The library keeps the deadline itself, because only then does it stop what
	// the producer still has to send. A cancel leaves the producer to it. So this
	// waits for the library to notice the deadline, and passes on other cancels.
	deadline, bounded := ctx.Deadline()
	limit := C.int64_t(-1)
	if bounded {
		limit = C.int64_t(roundedUp(time.Until(deadline)))
	}
	wait, cancelWait := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWait()
	stop := func() bool { return true }
	_, failure := invoke[struct{}](wait, p.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		status := C.felixgo_producer_close((*C.FelixProducer)(ptr), limit, cancel, call, err)
		// Not any earlier: a producer is stopped even if ctx has already ended,
		// and a call whose context has ended never reaches the library.
		stop = context.AfterFunc(ctx, func() {
			if !bounded || !errors.Is(ctx.Err(), context.DeadlineExceeded) {
				cancelWait()
			}
		})
		return status
	})
	stop()
	switch {
	case failure == nil || failure.Status == C.FELIX_STATUS_CLOSED || failure.HandleClosed:
	case failure.Context != nil:
		failure.Status, failure.Context = StatusOutcomeUnknown, ctx.Err()
	case failure.Status == C.FELIX_STATUS_TIMEOUT, bounded && !time.Now().Before(deadline):
		// A producer that is stopped has no status of its own for that.
		failure.Status, failure.Context = StatusOutcomeUnknown, context.DeadlineExceeded
	}
	return failure
}

// roundedUp is d in milliseconds, and 0 for a time that has passed.
func roundedUp(d time.Duration) int64 {
	ms := int64(d / time.Millisecond)
	if d%time.Millisecond > 0 { // Adding first would overflow for a far deadline.
		ms++
	}
	return max(0, ms)
}

// Handed owns the answer to a call the producer has been given.
type Handed struct {
	*Handle
	offset bool // The answer is an offset.
}

// HandOffBatch is PublishBatch without waiting for the leader.
func (p *Producer) HandOffBatch(ctx context.Context, name *StreamName, payloads [][]byte, key []byte) (*Handed, *Failure) {
	return p.handOff(ctx, true, p.publishBatch(true, name, payloads, key))
}

// HandOffBatches is PublishBatches without waiting for the leader.
func (p *Producer) HandOffBatches(ctx context.Context, name *StreamName, batches [][][]byte) (*Handed, *Failure) {
	return p.handOff(ctx, false, p.publishBatches(true, name, batches))
}

// HandOffAbandon is Abandon without waiting for it.
func (p *Producer) HandOffAbandon(ctx context.Context, name *StreamName) (*Handed, *Failure) {
	return p.handOff(ctx, false, p.abandon(true, name))
}

func (p *Producer) handOff(ctx context.Context, offset bool, start starter) (*Handed, *Failure) {
	h, failure := openFrom(ctx, p.Handle, start)
	if failure != nil {
		return nil, failure
	}
	return &Handed{h, offset}, nil
}

//export felixgoOnHanded
func felixgoOnHanded(call C.uintptr_t, err *C.felixgo_error, handed *C.FelixHanded) {
	var h *Handle
	if handed != nil {
		h = newHandle(unsafe.Pointer(handed), func(p unsafe.Pointer) {
			C.felix_handed_free((*C.FelixHanded)(p))
		})
	}
	complete(call, err, h)
}

// Wait reads the answer. The library gives it once, so the caller does not
// call Wait again after one that reached the library. StatusCancelled means that
// this one did not.
func (h *Handed) Wait(ctx context.Context) (offset Offset, failure *Failure) {
	asked := false
	start := func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		status := C.felixgo_handed_wait(C.bool(h.offset), (*C.FelixHanded)(ptr), cancel, call, err)
		asked = status == C.FELIX_STATUS_OK
		return status
	}
	if h.offset {
		offset, failure = invoke[Offset](ctx, h.Handle, start)
	} else {
		_, failure = invoke[struct{}](ctx, h.Handle, start)
	}
	if asked && failure != nil && failure.Status == StatusCancelled {
		// The library dropped the wait, and the answer with it.
		failure.Status = StatusOutcomeUnknown
	}
	return offset, failure
}
