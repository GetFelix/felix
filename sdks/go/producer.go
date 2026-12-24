package felix

import (
	"context"
	"errors"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// Producer publishes batches that land once however often they are sent. It
// numbers its batches, and the broker answers one it already holds without
// writing it again.
//
// A publish that fails without a clear answer, such as one that matches
// [ErrOutcomeUnknown] or [ErrConnection], leaves its batch in doubt: it may have
// been written. Publish the same payloads with the same key again to settle it.
// Until then the producer refuses any other batch for that shard.
//
// It is different when the caller ends the wait, and the error matches the
// context's error or [ErrClosed] too. With [ErrCanceled] nothing was sent. With
// [ErrOutcomeUnknown] the producer goes on with the batch, so do not publish it
// again: that would be a new batch, written as well. If its answer is lost, the
// producer settles it before the shard's next batch. Only when the next publish
// is refused with "failed without a definite answer", publish the cancelled
// batch again then.
//
// When the broker refuses a batch, for example because it no longer knows this
// producer, every later publish to that stream fails with the same reason.
// Decide whether the last batch was written, then open another producer or call
// [Producer.Abandon].
//
// A Producer is safe for concurrent use, but concurrent publishes have no order
// between them. Its calls take a [Stream] of the client it was opened from, and
// keep working after that client is closed. They fail once
// [Client.FinishPublishing] has ended the client's publishing.
type Producer struct {
	client *native.Client // Whose streams it takes.
	native *native.Producer
}

// OpenProducer asks the broker for a producer id and opens a producer under it.
// Close it when done.
func (c *Client) OpenProducer(ctx context.Context) (*Producer, error) {
	p, failure := c.native.OpenProducer(ctx)
	if failure != nil {
		return nil, newError("open a producer", failure)
	}
	return &Producer{client: c.native, native: p}, nil
}

// producerError is newError for a call on a producer, which the library reports
// as closed once Shutdown was called.
func producerError(op string, failure *native.Failure) *Error {
	err := newError(op, failure)
	if err.Code == ErrSubscriptionEnded {
		err.Code, err.Err = ErrCanceled, ErrClosed
	}
	return err
}

func (p *Producer) check(op string, s *Stream) error {
	switch {
	case s.err != nil:
		return invalid(op, s.err.Error())
	case s.client != p.client:
		return invalid(op, "the stream belongs to another client")
	}
	return nil
}

func (p *Producer) begin(op string, s *Stream, opts []ProducerPublishOption, count int) (key []byte, err error) {
	if err := p.check(op, s); err != nil {
		return nil, err
	}
	o, err := begin(s, op, ProducerPublishOption.applyProducer, opts, count)
	return o.key, err
}

func (p *Producer) beginBatches(op string, s *Stream, batches [][][]byte) error {
	if err := p.check(op, s); err != nil {
		return err
	}
	if len(batches) == 0 {
		return invalid(op, "there are no batches")
	}
	for _, batch := range batches {
		if len(batch) == 0 {
			return invalid(op, "a batch is empty")
		}
	}
	return nil
}

// ID is the producer id the broker assigned.
func (p *Producer) ID() (uint64, error) { return p.id("read the producer id", nil) }

// StreamID is the id batches for s go out under. It is [Producer.ID] unless the
// stream was created again with another number of shards or given up with
// [Producer.Abandon], which number it afresh under an id of its own.
func (p *Producer) StreamID(s *Stream) (uint64, error) {
	op := "read the producer id for " + s.label
	if err := p.check(op, s); err != nil {
		return 0, err
	}
	return p.id(op, &s.name)
}

func (p *Producer) id(op string, name *native.StreamName) (uint64, error) {
	id, failure := p.native.ID(name)
	if failure != nil {
		return 0, producerError(op, failure)
	}
	return id, nil
}

// Publish sends one record.
func (p *Producer) Publish(ctx context.Context, s *Stream, payload []byte, opts ...ProducerPublishOption) (PublishResult, error) {
	return p.PublishBatch(ctx, s, [][]byte{payload}, opts...)
}

// PublishBatch sends records to one shard as a unit and returns the place of the
// first.
func (p *Producer) PublishBatch(ctx context.Context, s *Stream, payloads [][]byte, opts ...ProducerPublishOption) (PublishResult, error) {
	op := "publish once to " + s.label
	key, err := p.begin(op, s, opts, len(payloads))
	if err != nil {
		return PublishResult{}, err
	}
	offset, failure := p.native.PublishBatch(ctx, &s.name, payloads, key)
	if failure != nil {
		return PublishResult{}, producerError(op, failure)
	}
	return PublishResult{offset}, nil
}

// PublishBatches sends several batches to shard 0, in flight together when the
// broker allows it. After an error the batches the broker did not acknowledge
// are all in doubt. Call again with the same batches to settle them: only those
// are sent. A call that ctx ended is not to be repeated, as for [Producer].
func (p *Producer) PublishBatches(ctx context.Context, s *Stream, batches [][][]byte) error {
	op := "publish batches once to " + s.label
	if err := p.beginBatches(op, s, batches); err != nil {
		return err
	}
	if failure := p.native.PublishBatches(ctx, &s.name, batches); failure != nil {
		return producerError(op, failure)
	}
	return nil
}

// Abandon gives up on the batches for s that are in doubt, and numbers the
// stream afresh. It is for a stream that cannot settle them, because it was
// deleted and created again with another number of shards. A batch given up and
// then published again can be written twice.
func (p *Producer) Abandon(ctx context.Context, s *Stream) error {
	op := "abandon batches for " + s.label
	if err := p.check(op, s); err != nil {
		return err
	}
	if failure := p.native.Abandon(ctx, &s.name); failure != nil {
		return producerError(op, failure)
	}
	return nil
}

// HandOffBatch is [Producer.PublishBatch] without the wait for the broker: it
// returns once the producer has the batch, and [Handed.Wait] gives the answer.
// Batches handed off one after another are sent in that order, so one goroutine
// can keep several in flight.
//
// The batch is sent whether or not the answer is read. HandOffBatch waits while
// the producer's queue is full. When ctx ends that wait, an error that matches
// [ErrOutcomeUnknown] means that the producer can have the batch and may send it.
func (p *Producer) HandOffBatch(ctx context.Context, s *Stream, payloads [][]byte, opts ...ProducerPublishOption) (*Handed, error) {
	op := "hand off a batch for " + s.label
	key, err := p.begin(op, s, opts, len(payloads))
	if err != nil {
		return nil, err
	}
	handed, failure := p.native.HandOffBatch(ctx, &s.name, payloads, key)
	return newHanded(op, handed, failure)
}

// HandOffBatches is [Producer.PublishBatches] without the wait for the broker,
// as [Producer.HandOffBatch] is.
func (p *Producer) HandOffBatches(ctx context.Context, s *Stream, batches [][][]byte) (*Handed, error) {
	op := "hand off batches for " + s.label
	if err := p.beginBatches(op, s, batches); err != nil {
		return nil, err
	}
	handed, failure := p.native.HandOffBatches(ctx, &s.name, batches)
	return newHanded(op, handed, failure)
}

// HandOffAbandon is [Producer.Abandon] in the order of the other hand-offs.
func (p *Producer) HandOffAbandon(ctx context.Context, s *Stream) (*Handed, error) {
	op := "hand off abandoning batches for " + s.label
	if err := p.check(op, s); err != nil {
		return nil, err
	}
	handed, failure := p.native.HandOffAbandon(ctx, &s.name)
	return newHanded(op, handed, failure)
}

// Shutdown refuses new calls with an error that matches [ErrClosed], waits until
// everything the producer was given has been answered, and stops it. Call Close
// afterwards in every case.
//
// Only nil says that everything was answered. ctx bounds the wait. When it ends
// first, or has ended already, the error matches [ErrOutcomeUnknown] and the
// context's error, even if the producer had nothing left to send. Any batch
// without an answer is then in doubt for good:
//   - At ctx's deadline the producer is stopped. A batch already sent can still
//     be written, and the others are not sent. If a call on the producer was
//     still in progress, its batches can be sent too.
//   - When ctx is cancelled the producer goes on with what it has, and nobody
//     hears the outcome.
//
// To find out what was written, read the stream.
func (p *Producer) Shutdown(ctx context.Context) error {
	if failure := p.native.Finish(ctx); failure != nil {
		return producerError("shut down a producer", failure)
	}
	return nil
}

// Close closes the producer without waiting. Calls in progress return an error
// that matches [ErrClosed], and [ErrOutcomeUnknown] too for a batch that may
// have been sent. What was handed off may still be sent: call
// [Producer.Shutdown] first to wait for it.
//
// Once the [Client] is closed too, Close can take a few seconds: the library
// stops with the last thing that uses it. It always returns nil.
func (p *Producer) Close() error {
	p.native.Close()
	return nil
}

// Handed is a call a [Producer] has been given, and its answer to come. It is
// safe for concurrent use.
type Handed struct {
	op     string
	native *native.Handed
	turn   chan struct{} // Holds one wait at a time.
	done   chan struct{} // Closed once result and err are set.
	result PublishResult
	err    error
}

func newHanded(op string, handed *native.Handed, failure *native.Failure) (*Handed, error) {
	if failure != nil {
		return nil, producerError(op, failure)
	}
	return &Handed{op: op, native: handed, turn: make(chan struct{}, 1), done: make(chan struct{})}, nil
}

// Wait waits for the broker's answer. For [Producer.HandOffBatch] the result is
// the place of the batch's first record, and for the others it has no offset.
//
// ctx bounds the wait, not the batch. When ctx or [Handed.Close] ends the wait,
// the error matches [ErrOutcomeUnknown] and the context's error or [ErrClosed].
// The producer has the batch and goes on with it: do not send it again.
//
// An answer is lost when ctx ends while Wait is waiting for it, and later calls
// return the same as the first. If ctx had ended before the call, or while
// another Wait was in progress, the answer is still there: call Wait again.
func (h *Handed) Wait(ctx context.Context) (PublishResult, error) {
	// First, and on its own: a select with ctx would pick either when both are ready.
	select {
	case <-h.done:
		return h.result, h.err
	default:
	}
	select {
	case <-h.done:
		return h.result, h.err
	case h.turn <- struct{}{}:
		defer func() { <-h.turn }()
	case <-ctx.Done():
		select {
		case <-h.done: // Both became ready together.
			return h.result, h.err
		default:
		}
		return PublishResult{}, h.unread(ctx.Err())
	}
	select {
	case <-h.done: // While this waited for its turn.
		return h.result, h.err
	default:
	}
	offset, failure := h.native.Wait(ctx)
	if failure != nil {
		err := producerError(h.op, failure)
		if errors.Is(err, ErrCanceled) {
			return PublishResult{}, h.unread(err.Err) // The library was not asked. The answer is still there.
		}
		h.err = err
	}
	h.result = PublishResult{offset}
	close(h.done)
	h.native.Close()
	return h.result, h.err
}

// unread is the error of a wait that ended before it began. Not [ErrCanceled]:
// that says nothing was sent, and the producer has the batch.
func (h *Handed) unread(why error) *Error {
	return &Error{Op: h.op, Code: ErrOutcomeUnknown, Message: "the wait ended, and the producer goes on", Err: why}
}

// Close lets go of an answer that will not be read. The call goes on. It is not
// needed after Wait has returned an answer, and always returns nil.
func (h *Handed) Close() error {
	h.native.Close()
	return nil
}
