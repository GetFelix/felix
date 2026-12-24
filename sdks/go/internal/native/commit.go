package native

// #include "bridge.h"
import "C"

import (
	"context"
	"runtime"
	"unsafe"
)

// CommitOp is one operation of a commit. Kind is a FELIX_COMMIT_* value, and
// Key is read only for a put or a delete.
type CommitOp struct {
	Kind int32
	Key  string
	Data []byte
}

// The kinds of [CommitOp].
const (
	CommitPublish = C.FELIX_COMMIT_PUBLISH
	CommitPut     = C.FELIX_COMMIT_PUT
	CommitDelete  = C.FELIX_COMMIT_DELETE
)

// Written is what a conditional write did. Offset is where it landed, or the
// shard's next offset when Written is false.
type Written struct {
	Written bool
	Offset  uint64
}

// Commit writes ops as one record, to shard when it is not nil and otherwise
// where entityKey goes, and only at *expected when that is not nil.
func (c *Client) Commit(ctx context.Context, name *StreamName, shard *uint32, entityKey []byte, ops []CommitOp, expected *uint64) (Written, *Failure) {
	return invoke[Written](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream := name.pointers()
		// The array holds pointers, so what they point to must stay put.
		var pin runtime.Pinner
		defer pin.Unpin()
		pin.Pin(stream)
		cops := make([]C.FelixCommitOp, len(ops))
		for i, op := range ops {
			cops[i] = C.FelixCommitOp{kind: C.FelixCommitOpKind(op.Kind), stream: stream}
			if op.Kind == CommitPut || op.Kind == CommitDelete {
				cops[i].key = cString(op.Key)
				pin.Pin(cops[i].key)
			}
			if len(op.Data) > 0 {
				cops[i].data = bytePtr(op.Data)
				cops[i].data_len = C.size_t(len(op.Data))
				pin.Pin(cops[i].data)
			}
		}
		return C.felixgo_commit((*C.FelixClient)(ptr), tenant, ns, (*C.uint32_t)(shard),
			bytePtr(entityKey), C.size_t(len(entityKey)), unsafe.SliceData(cops), C.size_t(len(cops)),
			(*C.uint64_t)(expected), cancel, call, err)
	})
}

//export felixgoOnCommit
func felixgoOnCommit(call C.uintptr_t, err *C.felixgo_error, written C.bool, offset C.uint64_t) {
	complete(call, err, Written{bool(written), uint64(offset)})
}

// State is what a stream holds under a key.
type State struct {
	Found         bool
	Value         []byte
	Version, AsOf Offset
}

// GetState reads key from shard when it is not nil, and otherwise from where
// entityKey goes.
func (c *Client) GetState(ctx context.Context, name *StreamName, shard *uint32, entityKey []byte, key string) (State, *Failure) {
	return invoke[State](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream := name.pointers()
		return C.felixgo_state_get((*C.FelixClient)(ptr), tenant, ns, stream, (*C.uint32_t)(shard),
			bytePtr(entityKey), C.size_t(len(entityKey)), cString(key), cancel, call, err)
	})
}

//export felixgoOnState
func felixgoOnState(call C.uintptr_t, err *C.felixgo_error, state *C.FelixStateValue) {
	var out State
	if state != nil {
		out = State{
			Found:   bool(state.has_value),
			Version: Offset{uint64(state.version), bool(state.has_version)},
			AsOf:    Offset{uint64(state.as_of), bool(state.has_as_of)},
		}
		if out.Found {
			out.Value = copyBytes(state.value, state.value_len)
		}
	}
	complete(call, err, out)
}
