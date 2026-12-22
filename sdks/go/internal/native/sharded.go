package native

// #include "bridge.h"
import "C"

import (
	"context"
	"unsafe"
)

// ShardedSubscription owns a subscription to every shard of a stream.
type ShardedSubscription struct{ *Handle }

// SubscribeAll opens a subscription to every shard. Each entry of shards
// begins at the offset beside it, and the other shards at start.
func (c *Client) SubscribeAll(ctx context.Context, name *StreamName, shards []uint32, offsets []uint64, start int32) (*ShardedSubscription, *Failure) {
	h, failure := invoke[*Handle](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream := name.pointers()
		return C.felixgo_subscribe_all((*C.FelixClient)(ptr), tenant, ns, stream,
			(*C.uint32_t)(unsafe.SliceData(shards)), (*C.uint64_t)(unsafe.SliceData(offsets)),
			C.size_t(len(shards)), C.FelixStartKind(start), cancel, call, err)
	})
	if failure != nil {
		return nil, failure
	}
	return &ShardedSubscription{h}, nil
}

//export felixgoOnSubscribeAll
func felixgoOnSubscribeAll(call C.uintptr_t, err *C.felixgo_error, subscription *C.FelixShardedSubscription) {
	var h *Handle
	if subscription != nil {
		h = newHandle(unsafe.Pointer(subscription), func(p unsafe.Pointer) {
			C.felix_sharded_subscription_free((*C.FelixShardedSubscription)(p))
		})
	}
	complete(call, err, h)
}

// Shards is how many shards the subscription covers.
func (s *ShardedSubscription) Shards() (uint32, *Failure) {
	ptr := s.enter()
	if ptr == nil {
		return 0, &Failure{Status: StatusCancelled, HandleClosed: true}
	}
	defer s.leave()
	var out C.uint32_t
	var err C.felixgo_error
	if C.felixgo_read_shards((*C.FelixShardedSubscription)(ptr), &out, &err) != C.FELIX_STATUS_OK {
		return 0, ownedFailure(&err)
	}
	return uint32(out), nil
}

// Positions is the first offset of each shard not handed out yet. A shard
// without offsets is absent.
func (s *ShardedSubscription) Positions() (map[uint32]uint64, *Failure) {
	return readOffsets(s.Handle, func(ptr unsafe.Pointer, shards *C.uint32_t, offsets *C.uint64_t, room C.size_t, count *C.size_t, err *C.felixgo_error) C.FelixStatus {
		return C.felixgo_read_positions((*C.FelixShardedSubscription)(ptr), shards, offsets, room, count, err)
	})
}

// The kinds of [ShardItem].
const (
	ShardRecord        = C.FELIX_SHARD_RECORD
	ShardLost          = C.FELIX_SHARD_LOST
	ShardMoved         = C.FELIX_SHARD_MOVED
	ShardStreamDeleted = C.FELIX_SHARD_STREAM_DELETED
)

// ShardItem is what a read of every shard delivered. Event is set for
// ShardRecord, and Loss for ShardLost.
type ShardItem struct {
	Kind  int32
	Shard uint32
	Event *Event
	Loss  *ShardLoss
}

// ShardLoss is why a shard was lost, and what that skips.
type ShardLoss struct {
	Failure
	Missed     bool // Records are missed for good.
	HasRange   bool // First and End say which.
	First, End uint64
}

type shardItem struct {
	ShardItem
	event *C.FelixEvent
}

// Next waits for the next item from any shard. As with [Subscription.Next], the
// caller serializes reads.
func (s *ShardedSubscription) Next(ctx context.Context) (ShardItem, *Failure) {
	item, failure := invoke[shardItem](ctx, s.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		return C.felixgo_next_of_all((*C.FelixShardedSubscription)(ptr), cancel, call, err)
	})
	if failure == nil && item.event != nil {
		item.Event, failure = takeEvent(item.event)
	}
	return item.ShardItem, failure
}

//export felixgoOnShardItem
func felixgoOnShardItem(call C.uintptr_t, err *C.felixgo_error, kind C.FelixShardItemKind, shard C.uint32_t, event *C.FelixEvent, loss *C.FelixShardLoss) {
	item := shardItem{ShardItem{Kind: int32(kind), Shard: uint32(shard)}, event}
	if event != nil {
		live.events.Add(1)
	}
	if loss != nil {
		item.Loss = &ShardLoss{
			Failure:  *borrowedFailure(err),
			Missed:   bool(loss.missed),
			HasRange: bool(loss.has_range),
			First:    uint64(loss.first),
			End:      uint64(loss.end),
		}
		err = &C.felixgo_error{}
	}
	complete(call, err, item)
}
