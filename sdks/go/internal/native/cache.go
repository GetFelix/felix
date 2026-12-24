package native

// #include "bridge.h"
import "C"

import (
	"context"
	"unsafe"
)

// CacheRead is a call that answers with a key's value.
type CacheRead int32

// The kinds of [CacheRead]. A delete answers with the value it removed.
const (
	CacheGet          CacheRead = C.FELIXGO_GET
	CacheGetVersioned CacheRead = C.FELIXGO_GET_VERSIONED
	CacheDelete       CacheRead = C.FELIXGO_DELETE
)

// Entry is what a cache held under a key. Version is set by CacheGetVersioned.
type Entry struct {
	Found   bool
	Value   []byte
	Version uint64
}

// ReadCache gets or deletes key. A StreamName names a cache as well.
func (c *Client) ReadCache(ctx context.Context, name *StreamName, how CacheRead, key string) (Entry, *Failure) {
	return invoke[Entry](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, cache := name.pointers()
		return C.felixgo_cache_read(C.int(how), (*C.FelixClient)(ptr), tenant, ns, cache, cString(key), cancel, call, err)
	})
}

//export felixgoOnValue
func felixgoOnValue(call C.uintptr_t, err *C.felixgo_error, found C.bool, value *C.uint8_t, n C.size_t, version C.uint64_t) {
	entry := Entry{Found: bool(found), Version: uint64(version)}
	if entry.Found {
		entry.Value = copyBytes(value, n)
	}
	complete(call, err, entry)
}

// PutCache stores value. A ttlMS of 0 is for ever.
func (c *Client) PutCache(ctx context.Context, name *StreamName, key string, value []byte, ttlMS uint64) *Failure {
	_, failure := invoke[struct{}](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, cache := name.pointers()
		return C.felixgo_cache_put((*C.FelixClient)(ptr), tenant, ns, cache, cString(key),
			bytePtr(value), C.size_t(len(value)), C.uint64_t(ttlMS), cancel, call, err)
	})
	return failure
}

// Applied is what a conditional cache write did. Version is the key's version
// now, when the broker reported it.
type Applied struct {
	Applied bool
	Version Offset
}

// PutCacheIf stores value if the key's version is *version, or if the key has
// no entry when version is nil.
func (c *Client) PutCacheIf(ctx context.Context, name *StreamName, key string, value []byte, ttlMS uint64, version *uint64) (Applied, *Failure) {
	return invoke[Applied](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, cache := name.pointers()
		condition, at := cacheCondition(version)
		return C.felixgo_cache_put_if((*C.FelixClient)(ptr), tenant, ns, cache, cString(key),
			bytePtr(value), C.size_t(len(value)), C.uint64_t(ttlMS), condition, at, cancel, call, err)
	})
}

func cacheCondition(version *uint64) (C.FelixCacheCondition, C.uint64_t) {
	if version == nil {
		return C.FELIX_IF_ABSENT, 0
	}
	return C.FELIX_IF_VERSION, C.uint64_t(*version)
}

// Leased is what a conditional write that asked for a lease token did. Token is
// empty when none was minted, and Refused says why an applied write has none.
type Leased struct {
	Applied
	Token     string
	ExpiresAt uint64 // Unix seconds.
	Refused   string
}

// PutCacheIfLease is PutCacheIf that asks for a lease token.
func (c *Client) PutCacheIfLease(ctx context.Context, name *StreamName, key string, value []byte, ttlMS uint64, version *uint64) (Leased, *Failure) {
	return invoke[Leased](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, cache := name.pointers()
		condition, at := cacheCondition(version)
		return C.felixgo_cache_put_if_lease((*C.FelixClient)(ptr), tenant, ns, cache, cString(key),
			bytePtr(value), C.size_t(len(value)), C.uint64_t(ttlMS), condition, at, cancel, call, err)
	})
}

//export felixgoOnLease
func felixgoOnLease(call C.uintptr_t, err *C.felixgo_error, applied, hasVersion C.bool, version C.uint64_t, token *C.char, expiresAt C.uint64_t, refused *C.char) {
	out := Leased{Applied: Applied{bool(applied), Offset{uint64(version), bool(hasVersion)}}}
	if token != nil {
		out.Token, out.ExpiresAt = C.GoString(token), uint64(expiresAt)
	}
	if refused != nil {
		out.Refused = C.GoString(refused)
	}
	complete(call, err, out)
}

// DeleteCacheIf deletes key if its version is version.
func (c *Client) DeleteCacheIf(ctx context.Context, name *StreamName, key string, version uint64) (Applied, *Failure) {
	return invoke[Applied](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, cache := name.pointers()
		return C.felixgo_cache_delete_if((*C.FelixClient)(ptr), tenant, ns, cache, cString(key), C.uint64_t(version), cancel, call, err)
	})
}

//export felixgoOnCondition
func felixgoOnCondition(call C.uintptr_t, err *C.felixgo_error, applied, hasVersion C.bool, version C.uint64_t) {
	complete(call, err, Applied{bool(applied), Offset{uint64(version), bool(hasVersion)}})
}

// Counter is a counter's value, if it has one.
type Counter struct {
	Found bool
	Value int64
}

// Counter reads a counter, or adds *delta to it when delta is not nil.
func (c *Client) Counter(ctx context.Context, name *StreamName, key string, delta *int64) (Counter, *Failure) {
	return invoke[Counter](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, cache := name.pointers()
		return C.felixgo_counter((*C.FelixClient)(ptr), tenant, ns, cache, cString(key), (*C.int64_t)(delta), cancel, call, err)
	})
}

//export felixgoOnCounter
func felixgoOnCounter(call C.uintptr_t, err *C.felixgo_error, found C.bool, value C.int64_t) {
	complete(call, err, Counter{bool(found), int64(value)})
}
