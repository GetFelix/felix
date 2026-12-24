package native

// #include "bridge.h"
import "C"

import (
	"context"
	"unsafe"
)

// Producer owns a producer whose batches are numbered.
type Producer struct{ *Handle }

// OpenProducer asks the broker for a producer id. The producer outlives c.
func (c *Client) OpenProducer(ctx context.Context) (*Producer, *Failure) {
	h, failure := invoke[*Handle](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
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
// has to be closed.
func (p *Producer) Finish(ctx context.Context) *Failure {
	_, failure := invoke[struct{}](ctx, p.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		return C.felixgo_producer_close((*C.FelixProducer)(ptr), cancel, call, err)
	})
	return failure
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
	h, failure := invoke[*Handle](ctx, p.Handle, start)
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
// call Wait again after one that reached the library.
func (h *Handed) Wait(ctx context.Context) (Offset, *Failure) {
	start := func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		return C.felixgo_handed_wait(C.bool(h.offset), (*C.FelixHanded)(ptr), cancel, call, err)
	}
	if h.offset {
		return invoke[Offset](ctx, h.Handle, start)
	}
	_, failure := invoke[struct{}](ctx, h.Handle, start)
	return Offset{}, failure
}
