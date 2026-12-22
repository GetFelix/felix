package felix

import (
	"context"
	"errors"
	"iter"
	"time"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// SubscribeOption changes one subscribe.
type SubscribeOption interface{ applySubscribe(*subscribeOptions) }

type subscribeOptions struct {
	shard uint32
	where native.Range
}

type subscribeFunc func(*subscribeOptions)

func (f subscribeFunc) applySubscribe(o *subscribeOptions) { f(o) }

func startAt(kind int32, offset uint64) SubscribeOption {
	return subscribeFunc(func(o *subscribeOptions) { o.where.Start, o.where.Offset = kind, offset })
}

// StartLatest delivers records published after the subscription is made. It is
// the default.
func StartLatest() SubscribeOption { return startAt(0, 0) }

// StartEarliest delivers from the oldest record the stream still holds.
func StartEarliest() SubscribeOption { return startAt(1, 0) }

// StartAt delivers from offset. To resume, pass the offset of the last event
// handled plus one.
func StartAt(offset uint64) SubscribeOption { return startAt(2, offset) }

// EndBefore delivers records below offset and then ends with [EndedAtEnd]. It
// needs a durable stream.
//
// A subscription with an end is not followed to another broker and does not
// resubscribe after falling behind. It then fails, or ends for another reason,
// and the caller subscribes again from the event after its last.
func EndBefore(offset uint64) SubscribeOption {
	return subscribeFunc(func(o *subscribeOptions) { o.where.End, o.where.HasEnd = offset, true })
}

// Event is one delivered record. It belongs to the caller.
type Event struct {
	// Payload is the record's bytes, exactly as published.
	Payload []byte
	// Offset is the record's place in its shard's log. It means nothing
	// unless HasOffset is true, which it is on a durable stream.
	Offset    uint64
	HasOffset bool
	// SkippedBefore is how many offsets just below this one hold no event,
	// and SkipReason why. A larger jump from the previous event is a drop.
	SkippedBefore uint64
	SkipReason    SkipReason
	// Publisher is the principal that published the record. It is empty
	// unless [Config.Publishers] is set and the broker recorded one.
	Publisher string
	// Timestamp is when the broker wrote the record. It is zero unless
	// [Config.Timestamps] is set and the stream is durable.
	Timestamp time.Time
	// Key is the key stored with the record, nil when there is none. It is
	// not the routing key of [WithKey], which is not stored.
	Key []byte
	// Headers are the record's headers in the order they were published.
	Headers []Header
}

// Header is a name and value published with a record. Names can repeat.
type Header struct {
	Name  string
	Value []byte
}

// SkipReason is why offsets hold no event.
type SkipReason uint8

const (
	// SkipRemoved: retention or a trim removed them, or they never held a
	// record to deliver.
	SkipRemoved SkipReason = 0
	// SkipLostInReform: acknowledged records were lost there.
	SkipLostInReform SkipReason = 1
	// SkipSkippedByReform: they may have held records that were lost.
	SkipSkippedByReform SkipReason = 2
	// SkipUnknown: a newer broker gave a reason this library does not know.
	SkipUnknown SkipReason = 255
)

// Subscription reads one shard of a stream. It follows the shard to another
// broker, and on a durable stream it resumes after the last event when the
// connection is lost or it falls behind.
type Subscription struct {
	native      *native.Subscription
	op          string
	turn        chan struct{} // Holds one read at a time.
	start, live native.Offset
}

// Subscribe opens a subscription. Close it when done. ctx covers opening it,
// not reading from it.
func (s *Stream) Subscribe(ctx context.Context, opts ...SubscribeOption) (*Subscription, error) {
	op := "subscribe to " + s.label
	if s.err != nil {
		return nil, invalid(op, s.err.Error())
	}
	var o subscribeOptions
	for _, opt := range opts {
		opt.applySubscribe(&o)
	}
	sub, failure := s.client.Subscribe(ctx, &s.name, o.shard, o.where)
	if failure != nil {
		return nil, newError(op, failure)
	}
	info, failure := sub.Info()
	if failure != nil {
		sub.Close()
		return nil, newError(op, failure)
	}
	return &Subscription{
		native: sub,
		op:     "read from " + s.label,
		turn:   make(chan struct{}, 1),
		start:  info.StartOffset,
		live:   info.LiveOffset,
	}, nil
}

// Next waits for the next event. A read that ends with its context loses
// nothing: the next call returns the event. Concurrent calls take turns, and
// each event goes to one of them.
//
// When the subscription is over the error matches [ErrSubscriptionEnded]. After
// an error with [RetryNow] or [RetryAfterPause], calling Next again carries on
// after the last event.
func (s *Subscription) Next(ctx context.Context) (*Event, error) {
	select {
	case s.turn <- struct{}{}:
		defer func() { <-s.turn }()
	case <-ctx.Done():
		return nil, &Error{Op: s.op, Code: ErrCanceled, Err: ctx.Err()}
	}
	event, failure := s.native.Next(ctx)
	if failure != nil {
		return nil, s.readError(failure)
	}
	out := &Event{
		Payload:       event.Payload,
		Offset:        event.Offset.N,
		HasOffset:     event.Offset.Valid,
		SkippedBefore: event.SkippedBefore,
		SkipReason:    SkipReason(event.SkipReason),
		Publisher:     event.Publisher,
		Key:           event.Key,
	}
	if event.HasTimestamp {
		out.Timestamp = time.UnixMicro(int64(event.TimestampMicros))
	}
	for _, h := range event.Headers {
		out.Headers = append(out.Headers, Header(h))
	}
	return out, nil
}

func (s *Subscription) readError(failure *native.Failure) error {
	err := newError(s.op, failure)
	if err.Code == ErrSubscriptionEnded {
		info, failure := s.native.Info()
		if failure != nil {
			return newError(s.op, failure)
		}
		err.EndReason = EndReason(info.CloseReason)
	}
	return err
}

// Events iterates over events until the subscription ends, ctx ends or the
// loop breaks. It reads one event at a time, so breaking out loses none and a
// later call carries on.
//
// An error is yielded once, with a nil event, and ends the loop. Reaching the
// [EndBefore] offset ends the loop without an error.
func (s *Subscription) Events(ctx context.Context) iter.Seq2[*Event, error] {
	return func(yield func(*Event, error) bool) {
		for {
			event, err := s.Next(ctx)
			if err != nil {
				var e *Error
				if !errors.As(err, &e) || e.EndReason != EndedAtEnd {
					yield(nil, err)
				}
				return
			}
			if !yield(event, nil) {
				return
			}
		}
	}
}

// StartOffset is where the subscription began: no event below it is delivered.
// ok is false on a stream without a log.
func (s *Subscription) StartOffset() (offset uint64, ok bool) { return s.start.N, s.start.Valid }

// LiveOffset is the stream's next offset when the subscription was made. A
// reader that reaches it has caught up. ok is false on a stream without a log.
func (s *Subscription) LiveOffset() (offset uint64, ok bool) { return s.live.N, s.live.Valid }

// SubscriptionStats counts what a subscription has been through. The counts
// change as reads return, so they can trail a read in progress.
type SubscriptionStats struct {
	// Moves is how many times it followed its shard to another broker.
	Moves uint64
	// Reconnects is how many times it resumed after losing its connection.
	Reconnects uint64
	// BrokerQueueCapacity is the queue the broker granted, in batches, or 0
	// from a broker that does not say.
	BrokerQueueCapacity uint32
}

// Stats returns the current counts. It fails once the subscription is closed.
func (s *Subscription) Stats() (SubscriptionStats, error) {
	info, failure := s.native.Info()
	if failure != nil {
		return SubscriptionStats{}, newError("read stats", failure)
	}
	return SubscriptionStats{
		Moves:               info.Moves,
		Reconnects:          info.Reconnects,
		BrokerQueueCapacity: info.QueueCapacity,
	}, nil
}

// Close ends the subscription. A read in progress returns an error that
// matches [ErrClosed]. It always returns nil.
func (s *Subscription) Close() error {
	s.native.Close()
	return nil
}
