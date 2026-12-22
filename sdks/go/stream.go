package felix

import (
	"context"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// Stream is a named stream on a [Client].
type Stream struct {
	client *native.Client
	name   native.StreamName
	label  string
	err    error // Why the name cannot be used, reported by the first call.
}

// Ack is what a publish waits for.
type Ack int32

const (
	// AckNone returns once the record is sent. A failure after that is not
	// reported.
	AckNone Ack = 0
	// AckPerMessage waits for the broker to accept this record. It is the
	// default for [Stream.Publish].
	AckPerMessage Ack = 1
	// AckPerBatch waits for the batch the record went out in. It is the
	// default for [Stream.PublishBatch].
	AckPerBatch Ack = 2
)

// PublishResult is what the broker said about a published record.
type PublishResult struct {
	// Offset is the record's place in its shard's log. It means nothing
	// unless HasOffset is true.
	Offset uint64
	// HasOffset is false with [AckNone], on a stream without a log, and when
	// the broker acknowledged before writing.
	HasOffset bool
}

// PublishOption changes one publish.
type PublishOption interface{ applyPublish(*publishOptions) }

type publishOptions struct {
	key         []byte
	shard       *uint32
	ack         Ack
	atLeastOnce bool
}

type publishFunc func(*publishOptions)

func (f publishFunc) applyPublish(o *publishOptions) { f(o) }

// WithKey routes by key: records with the same key go to the same shard, in
// order. An empty key is a key. Without this option records go to shard 0.
func WithKey(key []byte) PublishOption {
	if key == nil {
		key = []byte{}
	}
	return publishFunc(func(o *publishOptions) { o.key = key })
}

// WithAck sets what the publish waits for.
func WithAck(ack Ack) PublishOption {
	return publishFunc(func(o *publishOptions) { o.ack = ack })
}

// AtLeastOnce makes the client send the record again when it cannot tell
// whether the broker has it, so it can be written twice. Without it such a
// publish returns [ErrOutcomeUnknown]. [Stream.PublishBatch] and [WithShard]
// do not support it.
func AtLeastOnce() PublishOption {
	return publishFunc(func(o *publishOptions) { o.atLeastOnce = true })
}

// ShardOption is [WithShard], for publishing and subscribing.
type ShardOption struct{ shard uint32 }

// WithShard names the shard to publish to or subscribe to. The default is 0.
// The broker refuses a shard the stream does not have.
func WithShard(shard uint32) ShardOption { return ShardOption{shard} }

func (s ShardOption) applyPublish(o *publishOptions)     { o.shard = &s.shard }
func (s ShardOption) applySubscribe(o *subscribeOptions) { o.shard = s.shard }

func (o *publishOptions) apply(opts []PublishOption) string {
	for _, opt := range opts {
		opt.applyPublish(o)
	}
	if o.shard != nil && o.key != nil {
		return "WithShard and WithKey both choose the shard"
	}
	return ""
}

// Publish sends one record. payload is copied, so it can be reused when
// Publish returns.
//
// Concurrent publishes can reach the broker in any order. To keep records in
// order, wait for each one or use [Stream.PublishBatch].
func (s *Stream) Publish(ctx context.Context, payload []byte, opts ...PublishOption) (PublishResult, error) {
	op := "publish to " + s.label
	if s.err != nil {
		return PublishResult{}, invalid(op, s.err.Error())
	}
	o := publishOptions{ack: AckPerMessage}
	if problem := o.apply(opts); problem != "" {
		return PublishResult{}, invalid(op, problem)
	}
	if o.shard != nil {
		// The ABI names a shard only for a batch.
		if o.atLeastOnce {
			return PublishResult{}, invalid(op, "AtLeastOnce does not work with WithShard")
		}
		offsets, failure := s.client.PublishBatch(ctx, &s.name, [][]byte{payload}, nil, o.shard, int32(o.ack))
		if failure != nil {
			return PublishResult{}, newError(op, failure)
		}
		return publishResults(offsets)[0], nil
	}
	delivery := int32(0)
	if o.atLeastOnce {
		delivery = 1
	}
	offset, failure := s.client.Publish(ctx, &s.name, payload, o.key, int32(o.ack), delivery)
	if failure != nil {
		return PublishResult{}, newError(op, failure)
	}
	return PublishResult{Offset: offset.N, HasOffset: offset.Valid}, nil
}

// PublishBatch sends records to one shard as a unit: the broker writes them
// next to each other, or none of them. It returns one result per record, or an
// error for them all. An empty batch is an error.
func (s *Stream) PublishBatch(ctx context.Context, payloads [][]byte, opts ...PublishOption) ([]PublishResult, error) {
	op := "publish batch to " + s.label
	if s.err != nil {
		return nil, invalid(op, s.err.Error())
	}
	o := publishOptions{ack: AckPerBatch}
	if problem := o.apply(opts); problem != "" {
		return nil, invalid(op, problem)
	}
	if o.atLeastOnce {
		return nil, invalid(op, "AtLeastOnce does not work with a batch")
	}
	if len(payloads) == 0 {
		return nil, invalid(op, "the batch is empty")
	}
	offsets, failure := s.client.PublishBatch(ctx, &s.name, payloads, o.key, o.shard, int32(o.ack))
	if failure != nil {
		return nil, newError(op, failure)
	}
	return publishResults(offsets), nil
}

func publishResults(offsets []native.Offset) []PublishResult {
	results := make([]PublishResult, len(offsets))
	for i, offset := range offsets {
		results[i] = PublishResult{Offset: offset.N, HasOffset: offset.Valid}
	}
	return results
}
