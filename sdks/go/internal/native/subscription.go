package native

// #include "bridge.h"
import "C"

import (
	"context"
	"unsafe"
)

// Subscription owns a subscription to one shard.
type Subscription struct{ *Handle }

// Range is where a subscription starts and, when HasEnd is set, the offset it
// stops before.
type Range struct {
	Start  int32
	Offset uint64
	End    uint64
	HasEnd bool
}

// Subscribe opens a subscription. It outlives c.
func (c *Client) Subscribe(ctx context.Context, name *StreamName, shard uint32, r Range) (*Subscription, *Failure) {
	h, failure := invoke[*Handle](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream := name.pointers()
		return C.felixgo_subscribe((*C.FelixClient)(ptr), tenant, ns, stream, C.uint32_t(shard),
			C.FelixStartKind(r.Start), C.uint64_t(r.Offset), C.bool(r.HasEnd), C.uint64_t(r.End),
			cancel, call, err)
	})
	if failure != nil {
		return nil, failure
	}
	return &Subscription{h}, nil
}

//export felixgoOnSubscribe
func felixgoOnSubscribe(call C.uintptr_t, err *C.felixgo_error, subscription *C.FelixSubscription) {
	var h *Handle
	if subscription != nil {
		h = newHandle(unsafe.Pointer(subscription), func(p unsafe.Pointer) {
			C.felix_subscription_free((*C.FelixSubscription)(p))
		})
	}
	complete(call, err, h)
}

// SubscriptionInfo is what a subscription reports about itself.
type SubscriptionInfo struct {
	StartOffset, LiveOffset Offset
	Moves, Reconnects       uint64
	QueueCapacity           uint32
	HasQueueCapacity        bool
	CloseReason             int32
}

// CloseOpen is the CloseReason of a subscription that can still be read.
const CloseOpen = C.FELIX_CLOSE_OPEN

// Info reads the subscription's current state.
func (s *Subscription) Info() (SubscriptionInfo, *Failure) {
	ptr := s.enter()
	if ptr == nil {
		return SubscriptionInfo{}, &Failure{Status: StatusCancelled, HandleClosed: true}
	}
	defer s.leave()
	var out C.felixgo_subscription
	var err C.felixgo_error
	if C.felixgo_read_subscription((*C.FelixSubscription)(ptr), &out, &err) != C.FELIX_STATUS_OK {
		return SubscriptionInfo{}, ownedFailure(&err)
	}
	return SubscriptionInfo{
		StartOffset:      Offset{uint64(out.start_offset), bool(out.has_start_offset)},
		LiveOffset:       Offset{uint64(out.live_offset), bool(out.has_live_offset)},
		Moves:            uint64(out.moves),
		Reconnects:       uint64(out.reconnects),
		QueueCapacity:    uint32(out.queue_capacity),
		HasQueueCapacity: bool(out.has_queue_capacity),
		CloseReason:      int32(out.close_reason),
	}, nil
}

// Event is one delivered record, copied out of the library.
type Event struct {
	Payload         []byte
	Offset          Offset
	SkippedBefore   uint64
	SkipReason      uint8
	Publisher       string
	TimestampMicros uint64
	HasTimestamp    bool
	Key             []byte // nil when the record has none
	Headers         []Header
}

// Header is one of a record's headers.
type Header struct {
	Name  string
	Value []byte
}

// Next waits for the next event. The library refuses a second read while one
// is pending, so the caller serializes them.
func (s *Subscription) Next(ctx context.Context) (*Event, *Failure) {
	event, failure := invoke[*C.FelixEvent](ctx, s.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		return C.felixgo_next((*C.FelixSubscription)(ptr), cancel, call, err)
	})
	if failure != nil {
		return nil, failure
	}
	return takeEvent(event)
}

// takeEvent copies an event out of the library and frees it.
func takeEvent(event *C.FelixEvent) (*Event, *Failure) {
	defer func() {
		C.felix_event_free(event)
		live.events.Add(-1)
	}()
	return readEvent(event)
}

//export felixgoOnEvent
func felixgoOnEvent(call C.uintptr_t, err *C.felixgo_error, event *C.FelixEvent) {
	if event != nil {
		live.events.Add(1)
	}
	complete(call, err, event)
}

func readEvent(event *C.FelixEvent) (*Event, *Failure) {
	var in C.felixgo_event
	var err C.felixgo_error
	if C.felixgo_read_event(event, &in, &err) != C.FELIX_STATUS_OK {
		return nil, ownedFailure(&err)
	}
	out := &Event{
		Payload:         copyBytes(in.payload, in.payload_len),
		Offset:          Offset{uint64(in.offset), bool(in.has_offset)},
		SkippedBefore:   uint64(in.skipped_before),
		SkipReason:      uint8(in.skip_reason),
		TimestampMicros: uint64(in.timestamp_micros),
		HasTimestamp:    bool(in.has_timestamp),
	}
	if in.publisher_len > 0 {
		out.Publisher = string(unsafe.Slice((*byte)(unsafe.Pointer(in.publisher)), int(in.publisher_len)))
	}
	if in.key_len > 0 {
		out.Key = copyBytes(in.key, in.key_len)
	}
	if in.header_count > 0 {
		out.Headers = make([]Header, int(in.header_count))
	}
	for i := range out.Headers {
		var h C.FelixHeader
		if C.felixgo_read_header(event, C.size_t(i), &h, &err) != C.FELIX_STATUS_OK {
			return nil, ownedFailure(&err)
		}
		out.Headers[i] = Header{
			Name:  string(unsafe.Slice((*byte)(unsafe.Pointer(h.name)), int(h.name_len))),
			Value: copyBytes(h.value, h.value_len),
		}
	}
	return out, nil
}
