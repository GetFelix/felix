package native

// #include "bridge.h"
import "C"

import (
	"context"
	"unsafe"
)

// GroupName is a consumer group's name on a stream.
type GroupName struct {
	Stream StreamName
	Group  string
}

func (n *GroupName) pointers() (tenant, ns, stream, group *C.char) {
	tenant, ns, stream = n.Stream.pointers()
	return tenant, ns, stream, cString(n.Group)
}

// Settle is what to do with a record of a group.
type Settle int32

// The ways to settle a record.
const (
	Ack        Settle = C.FELIXGO_ACK
	Nack       Settle = C.FELIXGO_NACK
	DeadLetter Settle = C.FELIXGO_DEAD_LETTER
	Discard    Settle = C.FELIXGO_DISCARD
	Redrive    Settle = C.FELIXGO_REDRIVE
)

// Settle settles one record. Only Nack reads attempts and delayMS.
func (c *Client) Settle(ctx context.Context, name *GroupName, how Settle, shard uint32, offset uint64, attempts uint32, delayMS uint64) *Failure {
	_, failure := invoke[struct{}](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream, group := name.pointers()
		return C.felixgo_group_settle(C.int(how), (*C.FelixClient)(ptr), tenant, ns, stream, C.uint32_t(shard), group,
			C.uint64_t(offset), C.uint32_t(attempts), C.uint64_t(delayMS), cancel, call, err)
	})
	return failure
}

// Extend lengthens a claim and returns how long it stands, in milliseconds.
func (c *Client) Extend(ctx context.Context, name *GroupName, shard uint32, offset uint64, attempts uint32, extendMS uint64) (uint64, *Failure) {
	return invoke[uint64](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream, group := name.pointers()
		return C.felixgo_group_extend((*C.FelixClient)(ptr), tenant, ns, stream, C.uint32_t(shard), group,
			C.uint64_t(offset), C.uint32_t(attempts), C.uint64_t(extendMS), cancel, call, err)
	})
}

//export felixgoOnExtended
func felixgoOnExtended(call C.uintptr_t, err *C.felixgo_error, visibleMS C.uint64_t) {
	complete(call, err, uint64(visibleMS))
}

// GroupRecord is a record claimed by a group, copied out of the library.
type GroupRecord struct {
	Shard           uint32
	Offset          uint64
	Attempts        uint32
	Payload         []byte
	SkippedBefore   uint64
	SkipReason      uint8
	Publisher       string
	TimestampMicros uint64
	HasTimestamp    bool
}

// Poll is what one poll of a shard asks for. An empty Consumer is none.
type Poll struct {
	MaxRecords           uint32
	WaitMS, VisibilityMS uint64
	Consumer             string
	Reclaim              bool
}

// PollShard claims records of one shard.
func (c *Client) PollShard(ctx context.Context, name *GroupName, shard uint32, p Poll) ([]GroupRecord, *Failure) {
	records, failure := invoke[[]GroupRecord](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream, group := name.pointers()
		var consumer *C.char
		if p.Consumer != "" {
			consumer = cString(p.Consumer)
		}
		return C.felixgo_group_poll((*C.FelixClient)(ptr), tenant, ns, stream, C.uint32_t(shard), group,
			C.uint32_t(p.MaxRecords), C.uint64_t(p.WaitMS), C.uint64_t(p.VisibilityMS),
			consumer, C.bool(p.Reclaim), cancel, call, err)
	})
	for i := range records {
		records[i].Shard = shard
	}
	return records, failure
}

//export felixgoOnPolled
func felixgoOnPolled(call C.uintptr_t, err *C.felixgo_error, records *C.FelixGroupRecord, count C.size_t) {
	complete(call, err, copySlice(records, count, func(r *C.FelixGroupRecord) GroupRecord { return groupRecord(0, r) }))
}

func groupRecord(shard uint32, r *C.FelixGroupRecord) GroupRecord {
	out := GroupRecord{
		Shard:           shard,
		Offset:          uint64(r.offset),
		Attempts:        uint32(r.attempts),
		Payload:         copyBytes(r.payload, r.payload_len),
		SkippedBefore:   uint64(r.skipped_before),
		SkipReason:      uint8(r.skipped_reason),
		TimestampMicros: uint64(r.timestamp_micros),
		HasTimestamp:    bool(r.has_timestamp),
	}
	if r.publisher_len > 0 {
		out.Publisher = string(unsafe.Slice((*byte)(unsafe.Pointer(r.publisher)), int(r.publisher_len)))
	}
	return out
}

// copySlice converts a borrowed array, which is null when count is zero.
func copySlice[F, T any](from *F, count C.size_t, convert func(*F) T) []T {
	out := make([]T, int(count))
	if count > 0 {
		in := unsafe.Slice(from, int(count))
		for i := range in {
			out[i] = convert(&in[i])
		}
	}
	return out
}

// DeadLetters lists the offsets one shard of the group gave up on.
func (c *Client) DeadLetters(ctx context.Context, name *GroupName, shard uint32) ([]uint64, *Failure) {
	return invoke[[]uint64](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream, group := name.pointers()
		return C.felixgo_group_dead_letters((*C.FelixClient)(ptr), tenant, ns, stream, C.uint32_t(shard), group, cancel, call, err)
	})
}

//export felixgoOnOffsets
func felixgoOnOffsets(call C.uintptr_t, err *C.felixgo_error, offsets *C.uint64_t, count C.size_t) {
	complete(call, err, copySlice(offsets, count, func(n *C.uint64_t) uint64 { return uint64(*n) }))
}

// GroupPosition is where a group resumes on a shard, and whether the call put
// it there.
type GroupPosition struct {
	Offset uint64
	Moved  bool
}

// PlaceShard seeks a group on one shard, or creates it there.
func (c *Client) PlaceShard(ctx context.Context, name *GroupName, seek bool, shard uint32, start int32, offset uint64) (GroupPosition, *Failure) {
	positions, failure := invoke[[]GroupPosition](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream, group := name.pointers()
		return C.felixgo_group_place(C.bool(seek), (*C.FelixClient)(ptr), tenant, ns, stream, C.uint32_t(shard), group,
			C.FelixStartKind(start), C.uint64_t(offset), cancel, call, err)
	})
	if failure != nil {
		return GroupPosition{}, failure
	}
	return positions[0], nil
}

// Place seeks a group on every shard, or creates it there.
func (c *Client) Place(ctx context.Context, name *GroupName, seek bool, start int32) ([]GroupPosition, *Failure) {
	return invoke[[]GroupPosition](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream, group := name.pointers()
		return C.felixgo_group_place_all(C.bool(seek), (*C.FelixClient)(ptr), tenant, ns, stream, group,
			C.FelixStartKind(start), cancel, call, err)
	})
}

//export felixgoOnPlaced
func felixgoOnPlaced(call C.uintptr_t, err *C.felixgo_error, positions *C.FelixGroupPosition, count C.size_t) {
	complete(call, err, copySlice(positions, count, func(p *C.FelixGroupPosition) GroupPosition {
		return GroupPosition{uint64(p.offset), bool(p.moved)}
	}))
}

// GroupInfo is where a group stands on a shard.
type GroupInfo struct {
	Committed                         Offset
	Tail, InFlight, Owed, DeadLetters uint64
}

// DescribeGroup reports on *shard alone or, when that is nil, on every shard by
// shard number.
func (c *Client) DescribeGroup(ctx context.Context, name *GroupName, shard *uint32) ([]GroupInfo, *Failure) {
	return invoke[[]GroupInfo](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream, group := name.pointers()
		return C.felixgo_group_describe((*C.FelixClient)(ptr), tenant, ns, stream, (*C.uint32_t)(shard), group, cancel, call, err)
	})
}

//export felixgoOnDescribed
func felixgoOnDescribed(call C.uintptr_t, err *C.felixgo_error, infos *C.FelixGroupInfo, count C.size_t) {
	complete(call, err, copySlice(infos, count, func(i *C.FelixGroupInfo) GroupInfo {
		return GroupInfo{
			Committed: Offset{uint64(i.committed), bool(i.has_committed)},
			Tail:      uint64(i.tail), InFlight: uint64(i.in_flight),
			Owed: uint64(i.owed), DeadLetters: uint64(i.dead_letters),
		}
	}))
}

// DeleteGroup deletes a group on *shard or, when that is nil, on every shard, and
// reports whether it was there.
func (c *Client) DeleteGroup(ctx context.Context, name *GroupName, shard *uint32) (bool, *Failure) {
	return invoke[bool](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream, group := name.pointers()
		return C.felixgo_group_delete((*C.FelixClient)(ptr), tenant, ns, stream, (*C.uint32_t)(shard), group, cancel, call, err)
	})
}

//export felixgoOnDeleted
func felixgoOnDeleted(call C.uintptr_t, err *C.felixgo_error, existed C.bool) {
	complete(call, err, bool(existed))
}

// ShardedGroup owns a reader of a group on every shard.
type ShardedGroup struct{ *Handle }

// OpenGroup opens a reader. It outlives c.
func (c *Client) OpenGroup(ctx context.Context, name *GroupName) (*ShardedGroup, *Failure) {
	h, failure := openFrom(ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream, group := name.pointers()
		return C.felixgo_group_open((*C.FelixClient)(ptr), tenant, ns, stream, group, cancel, call, err)
	})
	if failure != nil {
		return nil, failure
	}
	return &ShardedGroup{h}, nil
}

//export felixgoOnGroupOpen
func felixgoOnGroupOpen(call C.uintptr_t, err *C.felixgo_error, group *C.FelixShardedGroup) {
	var h *Handle
	if group != nil {
		h = newHandle(unsafe.Pointer(group), func(p unsafe.Pointer) {
			C.felix_sharded_group_free((*C.FelixShardedGroup)(p))
		})
	}
	complete(call, err, h)
}

// Shards is how many shards the reader covers.
func (g *ShardedGroup) Shards() (uint32, *Failure) {
	ptr := g.enter()
	if ptr == nil {
		return 0, &Failure{Status: StatusCancelled, HandleClosed: true}
	}
	defer g.leave()
	var out C.uint32_t
	var err C.felixgo_error
	if C.felixgo_read_group((*C.FelixShardedGroup)(ptr), &out, &err) != C.FELIX_STATUS_OK {
		return 0, ownedFailure(&err)
	}
	return uint32(out), nil
}

// Poll claims records of the next shard that has any.
func (g *ShardedGroup) Poll(ctx context.Context, maxRecords uint32) ([]GroupRecord, *Failure) {
	return invoke[[]GroupRecord](ctx, g.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		return C.felixgo_group_poll_all((*C.FelixShardedGroup)(ptr), C.uint32_t(maxRecords), cancel, call, err)
	})
}

//export felixgoOnPolledAll
func felixgoOnPolledAll(call C.uintptr_t, err *C.felixgo_error, records *C.FelixShardedGroupRecord, count C.size_t) {
	complete(call, err, copySlice(records, count, func(r *C.FelixShardedGroupRecord) GroupRecord {
		return groupRecord(uint32(r.shard), &r.record)
	}))
}
