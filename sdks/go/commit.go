package felix

import (
	"context"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// Commit is one event and the changes to the stream's state that go with it.
// They are written as one record: a reader sees all of it or none.
type Commit struct {
	// Event is the event's payload. Subscriptions and consumer groups both
	// get it.
	Event []byte
	// Changes are made in order.
	Changes []StateChange
}

// StateChange sets or deletes a key of a stream's state. Make one with
// [PutState] or [DeleteState].
type StateChange struct{ op native.CommitOp }

// PutState sets key to value.
func PutState(key string, value []byte) StateChange {
	return StateChange{native.CommitOp{Kind: native.CommitPut, Key: key, Data: value}}
}

// DeleteState removes key.
func DeleteState(key string) StateChange {
	return StateChange{native.CommitOp{Kind: native.CommitDelete, Key: key}}
}

func (c Commit) ops() ([]native.CommitOp, error) {
	ops := make([]native.CommitOp, 0, len(c.Changes)+1)
	ops = append(ops, native.CommitOp{Kind: native.CommitPublish, Data: c.Event})
	for _, change := range c.Changes {
		if err := native.CheckText("state key", change.op.Key); err != nil {
			return nil, err
		}
		ops = append(ops, change.op)
	}
	return ops, nil
}

// Entity is what a stream's state is about, such as one order. It decides which
// shard holds the state, so read with the Entity that was written with.
type Entity struct {
	key   []byte
	shard *uint32
}

// EntityKey is the entity named key. The key picks the shard.
func EntityKey(key []byte) Entity { return Entity{key: key} }

// EntityOnShard is the entity named key on a shard chosen by the caller, for a
// writer that owns its partitioning.
func EntityOnShard(shard uint32, key []byte) Entity { return Entity{key: key, shard: &shard} }

// Commit writes c and returns its offset. An error that matches
// [ErrOutcomeUnknown] means it may have been written: read the state before
// committing again.
func (s *Stream) Commit(ctx context.Context, entity Entity, c Commit) (offset uint64, err error) {
	written, err := s.commit(ctx, entity, c, nil)
	return written.Offset, err
}

// CommitIf writes c only if it lands at expected, the shard's next offset: that
// is, if nothing was written to the shard since the caller looked. It returns
// where c was written, or, when written is false, the shard's next offset now.
func (s *Stream) CommitIf(ctx context.Context, entity Entity, c Commit, expected uint64) (offset uint64, written bool, err error) {
	result, err := s.commit(ctx, entity, c, &expected)
	return result.Offset, result.Written, err
}

func (s *Stream) commit(ctx context.Context, entity Entity, c Commit, expected *uint64) (native.Written, error) {
	op := "commit to " + s.label
	if s.err != nil {
		return native.Written{}, invalid(op, s.err.Error())
	}
	ops, err := c.ops()
	if err != nil {
		return native.Written{}, invalid(op, err.Error())
	}
	written, failure := s.client.Commit(ctx, &s.name, entity.shard, entity.key, ops, expected)
	if failure != nil {
		return native.Written{}, newError(op, failure)
	}
	return written, nil
}

// State is the value of one key of a stream's state.
type State struct {
	// Found is false when the key was never set, or was deleted.
	Found bool
	Value []byte

	version, asOf native.Offset
}

// Version is the offset of the commit that wrote the value.
func (s State) Version() (offset uint64, ok bool) { return s.version.N, s.version.Valid }

// AsOf is the offset of the last commit the answer reflects.
func (s State) AsOf() (offset uint64, ok bool) { return s.asOf.N, s.asOf.Valid }

// State reads a key that commits for entity have written.
func (s *Stream) State(ctx context.Context, entity Entity, key string) (State, error) {
	op := "read state of " + s.label
	err := s.err
	if err == nil {
		err = native.CheckText("state key", key)
	}
	if err != nil {
		return State{}, invalid(op, err.Error())
	}
	state, failure := s.client.GetState(ctx, &s.name, entity.shard, entity.key, key)
	if failure != nil {
		return State{}, newError(op, failure)
	}
	return State{Found: state.Found, Value: state.Value, version: state.Version, asOf: state.AsOf}, nil
}
