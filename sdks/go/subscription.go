package felix

import (
	"context"
	"fmt"
	"iter"
	"maps"
	"sync"
	"time"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// SubscribeOption changes a [Stream.Subscribe]: [StartLatest],
// [StartEarliest] or [ResumeAfter].
type SubscribeOption interface{ applySubscribe(*subscribeOptions) }

// ShardSubscribeOption changes a [Stream.SubscribeShard]: [StartLatest],
// [StartEarliest], [StartAt] or [EndBefore].
type ShardSubscribeOption interface{ applyShardSubscribe(*native.Range) }

type subscribeOptions struct {
	start int32
	after Positions
}

// Start is a place to start reading that means the same on every shard.
type Start struct{ kind int32 }

func (s Start) applySubscribe(o *subscribeOptions)  { o.start = s.kind }
func (s Start) applyShardSubscribe(r *native.Range) { r.Start, r.Offset = s.kind, 0 }
func (s Start) shardStart() (int32, uint64)         { return s.kind, 0 }

// ShardStart is a place to start reading one shard: [StartLatest],
// [StartEarliest] or [StartAt].
type ShardStart interface {
	ShardSubscribeOption
	shardStart() (kind int32, offset uint64)
}

type startAt uint64

func (o startAt) applyShardSubscribe(r *native.Range) { r.Start, r.Offset = o.shardStart() }
func (o startAt) shardStart() (int32, uint64)         { return 2, uint64(o) }

// StartLatest delivers records published after the subscription is made. It is
// the default.
func StartLatest() Start { return Start{0} }

// StartEarliest delivers from the oldest record the stream still holds.
func StartEarliest() Start { return Start{1} }

type shardSubscribeFunc func(*native.Range)

func (f shardSubscribeFunc) applyShardSubscribe(r *native.Range) { f(r) }

// StartAt delivers from offset. To resume, pass the offset of the last event
// handled plus one.
func StartAt(offset uint64) ShardStart { return startAt(offset) }

// EndBefore delivers records below offset and then ends with [EndedAtEnd]. It
// needs a durable stream.
//
// A subscription with an end does not follow its shard to another broker or
// resume after a failure. Any error is final: subscribe again from the event
// after the last one.
func EndBefore(offset uint64) ShardSubscribeOption {
	return shardSubscribeFunc(func(r *native.Range) { r.End, r.HasEnd = offset, true })
}

// Positions is how far a reader has got: for each shard, the offset of the last
// event it was given. A shard it was given nothing from is absent.
type Positions map[uint32]uint64

type resumeOption Positions

func (p resumeOption) applySubscribe(o *subscribeOptions) { o.after = Positions(p) }

// ResumeAfter starts each shard in positions after its offset. The other shards
// start where [StartLatest] or [StartEarliest] says: StartEarliest misses
// nothing on them, and can deliver events from before the first subscription.
func ResumeAfter(positions Positions) SubscribeOption { return resumeOption(positions) }

// Event is one delivered record. It belongs to the caller.
type Event struct {
	// Payload is the record's bytes, exactly as published.
	Payload []byte
	// Shard is the shard the record is in.
	Shard uint32
	// SkippedBefore is how many offsets just below this one hold no event,
	// and SkipReason why. A larger jump from the shard's previous event is a
	// drop.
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

	offset native.Offset
}

// Offset is the record's place in its shard's log. ok is false on an in-memory
// stream, which has no log.
func (e *Event) Offset() (offset uint64, ok bool) { return e.offset.N, e.offset.Valid }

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

// Subscription reads every shard of a stream. Events of one shard arrive in
// order. Between shards there is no order.
//
// On a durable stream each shard resumes after its last event when its broker
// or connection is lost, so nothing is missed. An in-memory stream has nothing
// to resume from: it misses what is published to a shard while that shard moves
// or reconnects.
type Subscription struct {
	reader
	native  *native.ShardedSubscription
	shards  uint32
	deleted bool

	mu        sync.Mutex
	positions Positions
}

// Subscribe opens a subscription to every shard. Close it when done. ctx covers
// opening it, not reading from it.
//
// It fails if any shard cannot be opened, or with [ErrUnsupported] on a broker
// too old to say how many shards the stream has.
func (s *Stream) Subscribe(ctx context.Context, opts ...SubscribeOption) (*Subscription, error) {
	op := "subscribe to " + s.label
	if s.err != nil {
		return nil, invalid(op, s.err.Error())
	}
	var o subscribeOptions
	for _, opt := range opts {
		opt.applySubscribe(&o)
	}
	positions := make(Positions, len(o.after))
	shards := make([]uint32, 0, len(o.after))
	offsets := make([]uint64, 0, len(o.after))
	for shard, offset := range o.after {
		positions[shard] = offset
		shards, offsets = append(shards, shard), append(offsets, offset)
	}
	sub, failure := s.client.SubscribeAll(ctx, &s.name, shards, offsets, o.start)
	if failure != nil {
		return nil, newError(op, failure)
	}
	count, failure := sub.Shards()
	if failure != nil {
		sub.Close()
		return nil, newError(op, failure)
	}
	return &Subscription{
		reader:    newReader("read from "+s.label, sub.Handle),
		native:    sub,
		shards:    count,
		positions: positions,
	}, nil
}

// Next waits for the next event from any shard. A read that ends with its
// context loses nothing: the next call returns the event. Concurrent calls take
// turns, and each event goes to one of them.
//
// When a shard's broker or connection is lost, one call returns an error of
// class [RetryNow] that says which shard. The client reconnects that shard for
// as long as it takes while the others go on, so call Next again. Bound the
// wait with ctx: a shard that never comes back is not reported twice.
//
// When the stream is deleted the error matches [ErrSubscriptionEnded], and
// every later call returns it again.
func (s *Subscription) Next(ctx context.Context) (*Event, error) {
	return read(ctx, &s.reader, func() (*Event, *Error) {
		for {
			item, failure := s.native.Next(ctx)
			if failure != nil {
				err := newError(s.op, failure)
				if err.Code == ErrSubscriptionEnded {
					err.over, err.EndReason = true, EndedByBroker
					if s.deleted {
						err.EndReason = EndedStreamDeleted
					}
				}
				return nil, err
			}
			switch item.Kind {
			case native.ShardRecord:
				event := newEvent(item.Event, item.Shard)
				if offset, ok := event.Offset(); ok {
					s.mu.Lock()
					s.positions[item.Shard] = max(offset, s.positions[item.Shard])
					s.mu.Unlock()
				}
				return event, nil
			case native.ShardLost:
				return nil, &Error{
					Op: fmt.Sprintf("%s, shard %d", s.op, item.Shard), Code: ErrShardUnavailable, Message: item.Message,
				}
			case native.ShardStreamDeleted:
				// The other shards can still hold events to read.
				s.deleted = true
			}
			// A shard that moved or came back needs nothing from the caller.
		}
	})
}

// Events iterates over events until the subscription ends, ctx ends or the
// loop breaks. It reads one event at a time, so breaking out loses none and a
// later call carries on.
//
// An error is yielded with a nil event. The loop goes on after one of class
// [RetryNow] or [RetryAfterPause], so a body that only logs errors keeps
// reading. Any other error is the last.
func (s *Subscription) Events(ctx context.Context) iter.Seq2[*Event, error] {
	return all(ctx, s.Next)
}

// Shards is how many shards the subscription reads.
func (s *Subscription) Shards() uint32 { return s.shards }

// Positions says where to resume with [ResumeAfter]. It covers every event
// [Subscription.Next] has returned, handled or not, and still works after
// Close. It is empty on an in-memory stream.
func (s *Subscription) Positions() Positions {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.positions)
}

// ShardSubscription reads one shard of a stream. It follows the shard to
// another broker, and on a durable stream it resumes after the last event when
// the connection is lost or it falls behind.
//
// An in-memory stream has nothing to resume from. A lost connection or a full
// queue ends the subscription with an error, and it misses what is published
// while the shard moves.
type ShardSubscription struct {
	reader
	native      *native.Subscription
	shard       uint32
	start, live native.Offset
}

// SubscribeShard opens a subscription to one shard, counted from 0. Close it
// when done. ctx covers opening it, not reading from it.
func (s *Stream) SubscribeShard(ctx context.Context, shard uint32, opts ...ShardSubscribeOption) (*ShardSubscription, error) {
	op := fmt.Sprintf("subscribe to %s, shard %d", s.label, shard)
	if s.err != nil {
		return nil, invalid(op, s.err.Error())
	}
	var where native.Range
	for _, opt := range opts {
		opt.applyShardSubscribe(&where)
	}
	sub, failure := s.client.Subscribe(ctx, &s.name, shard, where)
	if failure != nil {
		return nil, newError(op, failure)
	}
	info, failure := sub.Info()
	if failure != nil {
		sub.Close()
		return nil, newError(op, failure)
	}
	return &ShardSubscription{
		reader: newReader(fmt.Sprintf("read from %s, shard %d", s.label, shard), sub.Handle),
		native: sub,
		shard:  shard,
		start:  info.StartOffset,
		live:   info.LiveOffset,
	}, nil
}

// Next waits for the next event. A read that ends with its context loses
// nothing: the next call returns the event. Concurrent calls take turns, and
// each event goes to one of them.
//
// After an error of class [RetryNow] or [RetryAfterPause], calling Next again
// carries on after the last event. After one of class [RetrySubscribe] the
// subscription is over and events may have been missed: every later call
// returns the same error, so it cannot be taken for a normal end. A normal end
// matches [ErrSubscriptionEnded].
func (s *ShardSubscription) Next(ctx context.Context) (*Event, error) {
	return read(ctx, &s.reader, func() (*Event, *Error) {
		event, failure := s.native.Next(ctx)
		if failure == nil {
			return newEvent(event, s.shard), nil
		}
		err := newError(s.op, failure)
		if info, failure := s.native.Info(); failure == nil {
			err.over = info.CloseReason != native.CloseOpen
			if err.Code == ErrSubscriptionEnded {
				err.EndReason = EndReason(info.CloseReason)
			}
		}
		return nil, err
	})
}

// Events iterates over events until the subscription ends, ctx ends or the
// loop breaks. It reads one event at a time, so breaking out loses none and a
// later call carries on.
//
// An error is yielded with a nil event. The loop goes on after one of class
// [RetryNow] or [RetryAfterPause], so a body that only logs errors keeps
// reading. Any other error is the last. Reaching the [EndBefore] offset ends
// the loop without an error.
func (s *ShardSubscription) Events(ctx context.Context) iter.Seq2[*Event, error] {
	return all(ctx, s.Next)
}

// StartOffset is where the subscription began: no event below it is delivered.
// ok is false on a stream without a log.
func (s *ShardSubscription) StartOffset() (offset uint64, ok bool) {
	return s.start.N, s.start.Valid
}

// LiveOffset is the shard's next offset when the subscription was made. A
// reader that reaches it has caught up. ok is false on a stream without a log.
func (s *ShardSubscription) LiveOffset() (offset uint64, ok bool) { return s.live.N, s.live.Valid }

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
func (s *ShardSubscription) Stats() (SubscriptionStats, error) {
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

func newEvent(in *native.Event, shard uint32) *Event {
	out := &Event{
		Payload:       in.Payload,
		Shard:         shard,
		SkippedBefore: in.SkippedBefore,
		SkipReason:    SkipReason(in.SkipReason),
		Publisher:     in.Publisher,
		Key:           in.Key,
		offset:        in.Offset,
	}
	if in.HasTimestamp {
		out.Timestamp = time.UnixMicro(int64(in.TimestampMicros))
	}
	for _, h := range in.Headers {
		out.Headers = append(out.Headers, Header(h))
	}
	return out
}
