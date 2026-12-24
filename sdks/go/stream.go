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

// Ack is what a publish waits for. The zero Ack is the default of the call, as
// if [WithAck] was not given.
type Ack int32

const (
	// AckNone returns once the record is queued in the client. A failure after
	// that is not reported, and [Client.Close] drops what is still queued:
	// call [Client.FinishPublishing] first.
	AckNone Ack = 1
	// AckPerMessage waits for the broker to accept this record. It is the
	// default for [Stream.Publish].
	AckPerMessage Ack = 2
	// AckPerBatch waits for the batch the record went out in. It is the
	// default for [Stream.PublishBatch].
	AckPerBatch Ack = 3
)

// PublishResult is what the broker said about a published record.
type PublishResult struct{ offset native.Offset }

// Offset is the record's place in its shard's log. ok is false with [AckNone],
// on a stream without a log, and when the broker acknowledged before writing.
func (r PublishResult) Offset() (offset uint64, ok bool) { return r.offset.N, r.offset.Valid }

// Each kind of publish has an option type of its own, so that an option it
// would ignore does not compile.
type (
	// PublishOption changes a [Stream.Publish]: [WithKey], [WithShard],
	// [WithAck] or [WithAtLeastOnce].
	PublishOption interface{ applyPublish(*publishOptions) }
	// BatchPublishOption changes a [Stream.PublishBatch]: [WithKey],
	// [WithShard] or [WithAck].
	BatchPublishOption interface{ applyBatch(*publishOptions) }
	// HeadersPublishOption changes a [Stream.PublishWithHeaders] or a
	// [Stream.PublishBatchWithHeaders]: [WithAck].
	HeadersPublishOption interface{ applyHeaders(*publishOptions) }
	// KeyedPublishOption changes a [Stream.PublishKeyed]: [WithAck] or
	// [WithAtLeastOnce].
	KeyedPublishOption interface{ applyKeyed(*publishOptions) }
	// ConditionalPublishOption changes a [Stream.PublishIf]: [WithKey] or
	// [WithShard].
	ConditionalPublishOption interface{ applyConditional(*publishOptions) }
	// ProducerPublishOption changes a publish of a [Producer]: [WithKey].
	ProducerPublishOption interface{ applyProducer(*publishOptions) }
)

// The options, each with the publishes that take it.
type (
	// KeyOption is what [WithKey] returns.
	KeyOption interface {
		PublishOption
		BatchPublishOption
		ConditionalPublishOption
		ProducerPublishOption
	}
	// ShardOption is what [WithShard] returns.
	ShardOption interface {
		PublishOption
		BatchPublishOption
		ConditionalPublishOption
	}
	// AckOption is what [WithAck] returns.
	AckOption interface {
		PublishOption
		BatchPublishOption
		HeadersPublishOption
		KeyedPublishOption
	}
	// AtLeastOnceOption is what [WithAtLeastOnce] returns.
	AtLeastOnceOption interface {
		PublishOption
		KeyedPublishOption
	}
)

type publishOptions struct {
	key         []byte
	shard       *uint32
	ack         Ack
	atLeastOnce bool
}

// publishFunc is every option. The type it is returned as says who takes it.
type publishFunc func(*publishOptions)

func (f publishFunc) applyPublish(o *publishOptions)     { f(o) }
func (f publishFunc) applyBatch(o *publishOptions)       { f(o) }
func (f publishFunc) applyHeaders(o *publishOptions)     { f(o) }
func (f publishFunc) applyKeyed(o *publishOptions)       { f(o) }
func (f publishFunc) applyConditional(o *publishOptions) { f(o) }
func (f publishFunc) applyProducer(o *publishOptions)    { f(o) }

// WithKey routes by key: records with the same key go to the same shard, in
// order. An empty key is a key. Without this option records go to shard 0.
func WithKey(key []byte) KeyOption {
	if key == nil {
		key = []byte{}
	}
	return publishFunc(func(o *publishOptions) { o.key = key })
}

// WithShard names the shard to publish to. The broker refuses one the stream
// does not have. It does not go together with [WithKey] or [WithAtLeastOnce].
func WithShard(shard uint32) ShardOption {
	return publishFunc(func(o *publishOptions) { o.shard = &shard })
}

// WithAck sets what the publish waits for.
func WithAck(ack Ack) AckOption {
	return publishFunc(func(o *publishOptions) { o.ack = ack })
}

// WithAtLeastOnce makes the client send the record again when it cannot tell
// whether the broker has it, so it can be written twice. Without it such a
// publish returns [ErrOutcomeUnknown]. A [Producer] sends again without writing
// twice.
func WithAtLeastOnce() AtLeastOnceOption {
	return publishFunc(func(o *publishOptions) { o.atLeastOnce = true })
}

// readPublish applies opts, and refuses the ones that contradict each other.
func readPublish[O any](apply func(O, *publishOptions), opts []O) (o publishOptions, problem string) {
	for _, opt := range opts {
		apply(opt, &o)
	}
	switch {
	case o.shard != nil && o.key != nil:
		problem = "WithShard and WithKey both choose the shard"
	case o.shard != nil && o.atLeastOnce:
		problem = "WithAtLeastOnce does not work with WithShard"
	}
	return o, problem
}

// ackOr is the ABI's FELIX_ACK_* value. They count from 0, which means none.
func (o *publishOptions) ackOr(otherwise Ack) int32 {
	if o.ack != 0 {
		return int32(o.ack) - 1
	}
	return int32(otherwise) - 1
}

func (o *publishOptions) delivery() int32 {
	if o.atLeastOnce {
		return 1
	}
	return 0
}

// begin reads the options of a publish of count records.
func begin[O any](s *Stream, op string, apply func(O, *publishOptions), opts []O, count int) (publishOptions, error) {
	if s.err != nil {
		return publishOptions{}, invalid(op, s.err.Error())
	}
	o, problem := readPublish(apply, opts)
	if problem == "" && count == 0 {
		problem = "the batch is empty"
	}
	if problem != "" {
		return publishOptions{}, invalid(op, problem)
	}
	return o, nil
}

// Publish sends one record. payload is copied, so it can be reused when
// Publish returns.
//
// Concurrent publishes can reach the broker in any order. To keep records in
// order, wait for each one or use [Stream.PublishBatch].
func (s *Stream) Publish(ctx context.Context, payload []byte, opts ...PublishOption) (PublishResult, error) {
	op := "publish to " + s.label
	o, err := begin(s, op, PublishOption.applyPublish, opts, 1)
	if err != nil {
		return PublishResult{}, err
	}
	if o.shard != nil {
		// The ABI names a shard only for a batch.
		offsets, failure := s.client.PublishBatch(ctx, &s.name, [][]byte{payload}, nil, o.shard, o.ackOr(AckPerMessage))
		if failure != nil {
			return PublishResult{}, newError(op, failure)
		}
		return publishResults(offsets)[0], nil
	}
	offset, failure := s.client.Publish(ctx, &s.name, payload, o.key, o.ackOr(AckPerMessage), o.delivery())
	if failure != nil {
		return PublishResult{}, newError(op, failure)
	}
	return PublishResult{offset}, nil
}

// PublishBatch sends records to one shard as a unit: the broker writes them
// next to each other, or none of them. It returns one result per record, or an
// error for them all. An empty batch is an error.
func (s *Stream) PublishBatch(ctx context.Context, payloads [][]byte, opts ...BatchPublishOption) ([]PublishResult, error) {
	op := "publish batch to " + s.label
	o, err := begin(s, op, BatchPublishOption.applyBatch, opts, len(payloads))
	if err != nil {
		return nil, err
	}
	offsets, failure := s.client.PublishBatch(ctx, &s.name, payloads, o.key, o.shard, o.ackOr(AckPerBatch))
	if failure != nil {
		return nil, newError(op, failure)
	}
	return publishResults(offsets), nil
}

func publishResults(offsets []native.Offset) []PublishResult {
	results := make([]PublishResult, len(offsets))
	for i, offset := range offsets {
		results[i] = PublishResult{offset}
	}
	return results
}

// Record is a record with its own key and headers.
type Record struct {
	Payload []byte
	// Key is stored with the record and comes back as [Event.Key]. It does not
	// choose the shard, as the key of [WithKey] does. Empty is no key.
	Key []byte
	// Headers are kept in order, and names can repeat. A name must not be
	// empty or start with "felix.", which the broker keeps for itself.
	Headers []Header
}

func (r Record) native() native.Record {
	out := native.Record{Payload: r.Payload, Key: r.Key, Headers: make([]native.Header, len(r.Headers))}
	for i, h := range r.Headers {
		out.Headers[i] = native.Header(h)
	}
	return out
}

// PublishWithHeaders sends one record with a key and headers to shard 0.
//
// It fails with [ErrInvalidArgument] on a header name the broker keeps for
// itself, and with [ErrUnsupported] when the broker takes no record headers or
// [Config.DisableRecordHeaders] is set.
func (s *Stream) PublishWithHeaders(ctx context.Context, record Record, opts ...HeadersPublishOption) (PublishResult, error) {
	op := "publish with headers to " + s.label
	o, err := begin(s, op, HeadersPublishOption.applyHeaders, opts, 1)
	if err != nil {
		return PublishResult{}, err
	}
	offset, failure := s.client.PublishWithHeaders(ctx, &s.name, record.native(), o.ackOr(AckPerMessage))
	if failure != nil {
		return PublishResult{}, newError(op, failure)
	}
	return PublishResult{offset}, nil
}

// PublishBatchWithHeaders is [Stream.PublishBatch] for records with keys and
// headers. It has the errors of [Stream.PublishWithHeaders]. One
// refused header fails the batch, and nothing is sent.
func (s *Stream) PublishBatchWithHeaders(ctx context.Context, records []Record, opts ...HeadersPublishOption) ([]PublishResult, error) {
	op := "publish batch with headers to " + s.label
	o, err := begin(s, op, HeadersPublishOption.applyHeaders, opts, len(records))
	if err != nil {
		return nil, err
	}
	in := make([]native.Record, len(records))
	for i, r := range records {
		in[i] = r.native()
	}
	offsets, failure := s.client.PublishBatchWithHeaders(ctx, &s.name, in, o.ackOr(AckPerBatch))
	if failure != nil {
		return nil, newError(op, failure)
	}
	return publishResults(offsets), nil
}

// KeyedRecord is a record and the key that picks its shard, as [WithKey] does.
// An empty key is a key.
type KeyedRecord struct {
	Key, Payload []byte
}

// KeyedResult is how one record of [Stream.PublishKeyed] fared.
type KeyedResult struct {
	PublishResult
	// Err is nil when the record was accepted.
	Err error
}

// PublishKeyed sends records to the shards their keys pick. Each shard's records
// go as one batch, in the order given. There is no order between shards.
//
// One shard's batch can fail while the others are written. The error is then the
// first failure, and the results, in the order of records, say how each record
// fared. The results are nil when no record has an outcome of its own, for
// example because the context ended.
func (s *Stream) PublishKeyed(ctx context.Context, records []KeyedRecord, opts ...KeyedPublishOption) ([]KeyedResult, error) {
	op := "publish keyed records to " + s.label
	o, err := begin(s, op, KeyedPublishOption.applyKeyed, opts, len(records))
	if err != nil {
		return nil, err
	}
	payloads, keys := make([][]byte, len(records)), make([][]byte, len(records))
	for i, r := range records {
		payloads[i], keys[i] = r.Payload, r.Key
	}
	outcomes, failure := s.client.PublishRecords(ctx, &s.name, payloads, keys, o.ackOr(AckPerBatch), o.delivery())
	var results []KeyedResult
	if len(outcomes) > 0 {
		results = make([]KeyedResult, len(outcomes))
	}
	for i, r := range outcomes {
		results[i].offset = r.Offset
		if r.Failure != nil {
			results[i].Err = newError(op, r.Failure)
		}
	}
	if failure != nil {
		return results, newError(op, failure)
	}
	return results, nil
}

// PublishIf sends payloads as [Stream.PublishBatch] does, only if they land at
// expected, the shard's next offset: that is, if nothing was written to the
// shard since the caller looked. It returns where the first record was written,
// or, when written is false, the shard's next offset now.
func (s *Stream) PublishIf(ctx context.Context, payloads [][]byte, expected uint64, opts ...ConditionalPublishOption) (offset uint64, written bool, err error) {
	op := "conditional publish to " + s.label
	o, err := begin(s, op, ConditionalPublishOption.applyConditional, opts, len(payloads))
	if err != nil {
		return 0, false, err
	}
	result, failure := s.client.PublishIf(ctx, &s.name, payloads, o.key, o.shard, expected)
	if failure != nil {
		return 0, false, newError(op, failure)
	}
	return result.Offset, result.Written, nil
}
