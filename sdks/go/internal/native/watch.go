package native

// #include "bridge.h"
import "C"

import (
	"context"
	"unsafe"
)

// Watch owns a watch on a cache.
type Watch struct{ *Handle }

// WatchKey watches one key, from *from when it is not nil.
func (c *Client) WatchKey(ctx context.Context, name *StreamName, key string, retained bool, from *uint64) (*Watch, *Failure) {
	return c.watch(ctx, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, cache := name.pointers()
		return C.felixgo_watch_key((*C.FelixClient)(ptr), tenant, ns, cache, cString(key), C.bool(retained),
			(*C.uint64_t)(from), cancel, call, err)
	})
}

// WatchPrefix watches the keys that start with prefix, on every shard. Each
// entry of shards begins at the offset beside it.
func (c *Client) WatchPrefix(ctx context.Context, name *StreamName, prefix string, retained bool, shards []uint32, offsets []uint64) (*Watch, *Failure) {
	return c.watch(ctx, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, cache := name.pointers()
		return C.felixgo_watch_prefix((*C.FelixClient)(ptr), tenant, ns, cache, cString(prefix), C.bool(retained),
			(*C.uint32_t)(unsafe.SliceData(shards)), (*C.uint64_t)(unsafe.SliceData(offsets)),
			C.size_t(len(shards)), cancel, call, err)
	})
}

func (c *Client) watch(ctx context.Context, start starter) (*Watch, *Failure) {
	h, failure := invoke[*Handle](ctx, c.Handle, start)
	if failure != nil {
		return nil, failure
	}
	return &Watch{h}, nil
}

//export felixgoOnWatch
func felixgoOnWatch(call C.uintptr_t, err *C.felixgo_error, watch *C.FelixCacheWatch) {
	var h *Handle
	if watch != nil {
		h = newHandle(unsafe.Pointer(watch), func(p unsafe.Pointer) {
			C.felix_cache_watch_free((*C.FelixCacheWatch)(p))
		})
	}
	complete(call, err, h)
}

// The kinds of [WatchItem]. The others need nothing from the caller.
const (
	WatchChange        = C.FELIX_WATCH_CHANGE
	WatchLagged        = C.FELIX_WATCH_LAGGED
	WatchStateComplete = C.FELIX_WATCH_STATE_COMPLETE
	WatchShardClosed   = C.FELIX_WATCH_SHARD_CLOSED
)

// WatchItem is what a read of a watch delivered, copied out of the library.
type WatchItem struct {
	Kind            int32
	Shard           uint32
	Key             string
	Found           bool // False when the change deleted the key.
	Value           []byte
	Offset          uint64
	ExpiresAtMillis uint64
	ResumeFrom      Offset
	Message         string // Why, for WatchShardClosed.
}

// Next waits for the next item. As with [Subscription.Next], the caller
// serializes reads.
func (w *Watch) Next(ctx context.Context) (WatchItem, *Failure) {
	return invoke[WatchItem](ctx, w.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		return C.felixgo_watch_next((*C.FelixCacheWatch)(ptr), cancel, call, err)
	})
}

//export felixgoOnWatchItem
func felixgoOnWatchItem(call C.uintptr_t, err *C.felixgo_error, item *C.FelixWatchItem) {
	var out WatchItem
	if item != nil {
		out = WatchItem{
			Kind:            int32(item.kind),
			Shard:           uint32(item.shard),
			Found:           bool(item.has_value),
			Offset:          uint64(item.offset),
			ExpiresAtMillis: uint64(item.expires_at_millis),
			ResumeFrom:      Offset{uint64(item.resume_from), bool(item.has_resume_from)},
		}
		if item.key_len > 0 {
			out.Key = string(unsafe.Slice((*byte)(unsafe.Pointer(item.key)), int(item.key_len)))
		}
		if out.Found {
			out.Value = copyBytes(item.value, item.value_len)
		}
		if err.message != nil {
			out.Message = C.GoString(err.message)
		}
	}
	complete(call, err, out)
}

// Retained is how many entries a watch of the stored state began with.
func (w *Watch) Retained() (Offset, *Failure) {
	ptr := w.enter()
	if ptr == nil {
		return Offset{}, &Failure{Status: StatusCancelled, HandleClosed: true}
	}
	defer w.leave()
	var count C.uint64_t
	var has C.bool
	var err C.felixgo_error
	if C.felixgo_read_retained((*C.FelixCacheWatch)(ptr), &count, &has, &err) != C.FELIX_STATUS_OK {
		return Offset{}, ownedFailure(&err)
	}
	return Offset{uint64(count), bool(has)}, nil
}

// Positions is where a prefix watch resumes on each shard.
func (w *Watch) Positions() (map[uint32]uint64, *Failure) {
	return readOffsets(w.Handle, func(ptr unsafe.Pointer, shards *C.uint32_t, offsets *C.uint64_t, room C.size_t, count *C.size_t, err *C.felixgo_error) C.FelixStatus {
		return C.felixgo_read_watch_positions((*C.FelixCacheWatch)(ptr), shards, offsets, room, count, err)
	})
}

// readOffsets collects one offset per shard, however many shards there are.
func readOffsets(h *Handle, read func(ptr unsafe.Pointer, shards *C.uint32_t, offsets *C.uint64_t, room C.size_t, count *C.size_t, err *C.felixgo_error) C.FelixStatus) (map[uint32]uint64, *Failure) {
	ptr := h.enter()
	if ptr == nil {
		return nil, &Failure{Status: StatusCancelled, HandleClosed: true}
	}
	defer h.leave()
	for room := 16; ; {
		shards, offsets := make([]C.uint32_t, room), make([]C.uint64_t, room)
		var count C.size_t
		var err C.felixgo_error
		if read(ptr, &shards[0], &offsets[0], C.size_t(room), &count, &err) != C.FELIX_STATUS_OK {
			return nil, ownedFailure(&err)
		}
		if room < int(count) {
			room = int(count)
			continue
		}
		out := make(map[uint32]uint64, int(count))
		for i := range int(count) {
			out[uint32(shards[i])] = uint64(offsets[i])
		}
		return out, nil
	}
}
