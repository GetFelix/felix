package native

// #include "bridge.h"
import "C"

import (
	"context"
	"unsafe"
)

// ShardKind says whether a name is a stream's or a cache's.
type ShardKind int32

const (
	OfStream ShardKind = C.FELIX_KIND_STREAM
	OfCache  ShardKind = C.FELIX_KIND_CACHE
)

// The bits of Client.Supports.
const (
	SupportsInspect      = C.FELIX_SUPPORTS_INSPECT
	SupportsTopology     = C.FELIX_SUPPORTS_TOPOLOGY
	SupportsAckOnCommit  = C.FELIX_SUPPORTS_ACK_ON_COMMIT
	SupportsStreamShards = C.FELIX_SUPPORTS_STREAM_SHARDS
	SupportsCacheShards  = C.FELIX_SUPPORTS_CACHE_SHARDS
	SupportsShardOwners  = C.FELIX_SUPPORTS_SHARD_OWNERS
)

// PageRecord is one record of a page.
type PageRecord struct {
	Offset          uint64
	Payload         []byte
	Publisher       string
	TimestampMicros uint64
}

// Page is a read's records and where the next one starts.
type Page struct {
	Records []PageRecord
	Next    uint64
}

// Read reads a page of one shard, up to *end when that is not nil.
func (c *Client) Read(ctx context.Context, name *StreamName, shard uint32, from uint64, end *uint64, maxRecords uint32) (Page, *Failure) {
	return invoke[Page](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream := name.pointers()
		var stop C.uint64_t
		if end != nil {
			stop = C.uint64_t(*end)
		}
		return C.felixgo_read_page((*C.FelixClient)(ptr), tenant, ns, stream, C.uint32_t(shard),
			C.uint64_t(from), C.bool(end != nil), stop, C.uint32_t(maxRecords), cancel, call, err)
	})
}

//export felixgoOnPage
func felixgoOnPage(call C.uintptr_t, err *C.felixgo_error, records *C.FelixStreamRecord, count C.size_t, next C.uint64_t) {
	page := Page{Next: uint64(next)}
	if count > 0 {
		page.Records = make([]PageRecord, int(count))
	}
	for i, in := range unsafe.Slice(records, len(page.Records)) {
		out := PageRecord{Offset: uint64(in.offset), Payload: copyBytes(in.payload, in.payload_len), TimestampMicros: uint64(in.timestamp_micros)}
		if in.publisher_len > 0 {
			out.Publisher = string(unsafe.Slice((*byte)(unsafe.Pointer(in.publisher)), int(in.publisher_len)))
		}
		page.Records[i] = out
	}
	complete(call, err, page)
}

// OffsetForTime finds the first record written at or after atMicros.
func (c *Client) OffsetForTime(ctx context.Context, name *StreamName, shard uint32, atMicros uint64) (Offset, *Failure) {
	return invoke[Offset](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream := name.pointers()
		return C.felixgo_offset_for_time((*C.FelixClient)(ptr), tenant, ns, stream, C.uint32_t(shard), C.uint64_t(atMicros), cancel, call, err)
	})
}

// Trimmed is what a trim did, as FelixTrimOutcome.
type Trimmed struct {
	Trimmed      bool
	Offset       Offset
	Oldest, Tail uint64
}

// TrimBefore hides the records of a shard below before, if its next offset is
// expected.
func (c *Client) TrimBefore(ctx context.Context, name *StreamName, shard uint32, before, expected uint64, headers []byte) (Trimmed, *Failure) {
	return invoke[Trimmed](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream := name.pointers()
		return C.felixgo_trim_before((*C.FelixClient)(ptr), tenant, ns, stream, C.uint32_t(shard),
			C.uint64_t(before), C.uint64_t(expected), bytePtr(headers), C.size_t(len(headers)), cancel, call, err)
	})
}

//export felixgoOnTrim
func felixgoOnTrim(call C.uintptr_t, err *C.felixgo_error, outcome *C.FelixTrimOutcome) {
	var out Trimmed
	if outcome != nil {
		out = Trimmed{
			Trimmed: bool(outcome.trimmed),
			Offset:  Offset{uint64(outcome.offset), bool(outcome.has_offset)},
			Oldest:  uint64(outcome.oldest),
			Tail:    uint64(outcome.tail),
		}
	}
	complete(call, err, out)
}

// Answer is a broker's answer in JSON, and for a list where its next page
// starts. NextCursor is empty on the last page.
type Answer struct {
	JSON       []byte
	NextCursor string
}

//export felixgoOnJSON
func felixgoOnJSON(call C.uintptr_t, err *C.felixgo_error, json, nextCursor *C.char) {
	var out Answer
	if json != nil {
		out.JSON = []byte(C.GoString(json))
	}
	if nextCursor != nil {
		out.NextCursor = C.GoString(nextCursor)
	}
	complete(call, err, out)
}

// InspectShard asks the broker in use what it knows of a shard.
func (c *Client) InspectShard(ctx context.Context, kind ShardKind, name *StreamName, shard uint32) (Answer, *Failure) {
	return invoke[Answer](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, of := name.pointers()
		return C.felixgo_inspect_shard((*C.FelixClient)(ptr), C.FelixShardKind(kind), tenant, ns, of, C.uint32_t(shard), cancel, call, err)
	})
}

// ShardOwners asks which broker serves each shard.
func (c *Client) ShardOwners(ctx context.Context, kind ShardKind, name *StreamName) (Answer, *Failure) {
	return invoke[Answer](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, of := name.pointers()
		return C.felixgo_shard_owners((*C.FelixClient)(ptr), C.FelixShardKind(kind), tenant, ns, of, cancel, call, err)
	})
}

// SubscriptionFilter narrows ListSubscriptions. Empty strings are for any. The
// caller has checked them with CheckText.
type SubscriptionFilter struct {
	Tenant, Namespace, Stream, Principal string
	Shard                                *uint32
	Dropping                             bool
}

// ListSubscriptions asks the broker in use for a page of its subscriptions.
func (c *Client) ListSubscriptions(ctx context.Context, f *SubscriptionFilter, limit uint32, cursor string) (Answer, *Failure) {
	return invoke[Answer](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		filter := C.FelixSubscriptionFilter{dropping: C.bool(f.Dropping), has_shard: C.bool(f.Shard != nil)}
		if f.Shard != nil {
			filter.shard = C.uint32_t(*f.Shard)
		}
		return C.felixgo_list_subscriptions((*C.FelixClient)(ptr), filter,
			optionalString(f.Tenant), optionalString(f.Namespace), optionalString(f.Stream), optionalString(f.Principal),
			C.uint32_t(limit), optionalString(cursor), cancel, call, err)
	})
}

// optionalString is cString, or null for an empty s.
func optionalString(s string) *C.char {
	if s == "" {
		return nil
	}
	return cString(s)
}

// Topology asks which brokers a client can connect to.
func (c *Client) Topology(ctx context.Context) (Answer, *Failure) {
	return invoke[Answer](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		return C.felixgo_topology((*C.FelixClient)(ptr), cancel, call, err)
	})
}

// Shards asks how many shards a stream or cache has. 0 is one that the broker
// does not know.
func (c *Client) Shards(ctx context.Context, kind ShardKind, name *StreamName) (uint64, *Failure) {
	return invoke[uint64](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, of := name.pointers()
		if kind == OfCache {
			return C.felixgo_cache_shards((*C.FelixClient)(ptr), tenant, ns, of, cancel, call, err)
		}
		return C.felixgo_stream_shards((*C.FelixClient)(ptr), tenant, ns, of, cancel, call, err)
	})
}

// RefreshTopology learns the brokers of the cluster and says how many it named.
func (c *Client) RefreshTopology(ctx context.Context) (uint64, *Failure) {
	return invoke[uint64](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		return C.felixgo_refresh_topology((*C.FelixClient)(ptr), cancel, call, err)
	})
}

// Supports has a bit for each question the broker in use answers.
func (c *Client) Supports(ctx context.Context) (uint64, *Failure) {
	return invoke[uint64](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		return C.felixgo_supports((*C.FelixClient)(ptr), cancel, call, err)
	})
}

//export felixgoOnCount
func felixgoOnCount(call C.uintptr_t, err *C.felixgo_error, count C.uint64_t) {
	complete(call, err, uint64(count))
}

// Routing is how a stream spreads keys over its shards.
type Routing struct {
	Shards uint32
	Mode   int32
}

// Routing asks for a stream's shards and how keys map to them.
func (c *Client) Routing(ctx context.Context, name *StreamName) (Routing, *Failure) {
	return invoke[Routing](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream := name.pointers()
		return C.felixgo_stream_routing((*C.FelixClient)(ptr), tenant, ns, stream, cancel, call, err)
	})
}

//export felixgoOnRouting
func felixgoOnRouting(call C.uintptr_t, err *C.felixgo_error, shards C.uint32_t, mode C.FelixShardRouting) {
	complete(call, err, Routing{uint32(shards), int32(mode)})
}

// Addr is a broker's address and, when they were asked for, the connections to
// it.
type Addr struct {
	HostPort    string
	Connections int
}

// Endpoints lists the addresses the client tries.
func (c *Client) Endpoints(ctx context.Context) ([]Addr, *Failure) {
	return invoke[[]Addr](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		return C.felixgo_endpoints((*C.FelixClient)(ptr), cancel, call, err)
	})
}

// Connections lists the brokers the client is connected to.
func (c *Client) Connections(ctx context.Context) ([]Addr, *Failure) {
	return invoke[[]Addr](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		return C.felixgo_connections((*C.FelixClient)(ptr), cancel, call, err)
	})
}

//export felixgoOnAddrs
func felixgoOnAddrs(call C.uintptr_t, err *C.felixgo_error, addrs **C.char, counts *C.size_t, count C.size_t) {
	out := make([]Addr, int(count))
	for i, addr := range unsafe.Slice(addrs, len(out)) {
		out[i].HostPort = C.GoString(addr)
	}
	if counts != nil {
		for i, n := range unsafe.Slice(counts, len(out)) {
			out[i].Connections = int(n)
		}
	}
	complete(call, err, out)
}

// Reconnects is how often a watch on one key was opened again.
func (w *Watch) Reconnects() (uint64, *Failure) {
	ptr := w.enter()
	if ptr == nil {
		return 0, &Failure{Status: StatusCancelled, HandleClosed: true}
	}
	defer w.leave()
	var count C.uint64_t
	var err C.felixgo_error
	if C.felixgo_read_reconnects((*C.FelixCacheWatch)(ptr), &count, &err) != C.FELIX_STATUS_OK {
		return 0, ownedFailure(&err)
	}
	return uint64(count), nil
}
