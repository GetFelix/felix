package felix

import (
	"context"
	"iter"
	"maps"
	"sync"
	"time"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// WatchOption changes a [Cache.WatchPrefix]: [WithState] or [ResumeWatch].
type WatchOption interface{ applyWatch(*watchOptions) }

// KeyWatchOption changes a [Cache.WatchKey]: [WithState] or [WatchFrom].
type KeyWatchOption interface{ applyKeyWatch(*watchOptions) }

type watchOptions struct {
	state     bool
	from      *uint64
	positions WatchPositions
}

// StateOption is what [WithState] returns.
type StateOption interface {
	WatchOption
	KeyWatchOption
}

type withState struct{}

func (withState) applyWatch(o *watchOptions)    { o.state = true }
func (withState) applyKeyWatch(o *watchOptions) { o.state = true }

// WithState delivers what the cache holds now before later changes. It cannot
// be combined with resuming.
func WithState() StateOption { return withState{} }

type watchFrom uint64

func (f watchFrom) applyKeyWatch(o *watchOptions) { from := uint64(f); o.from = &from }

// WatchFrom delivers the changes from offset on. To resume a watch on a key,
// pass the last change's offset plus one, or [Error.ResumeFrom] if there was
// none.
func WatchFrom(offset uint64) KeyWatchOption { return watchFrom(offset) }

// WatchPositions is where to resume a watch: for each shard, the first offset
// not delivered yet. It is a separate type from [Positions] because the offsets
// of a cache are not those of a stream.
type WatchPositions map[uint32]uint64

func (p WatchPositions) applyWatch(o *watchOptions) { o.positions = p }

// ResumeWatch carries on from [Watch.Positions] of an earlier watch.
func ResumeWatch(positions WatchPositions) WatchOption { return positions }

// ChangeKind is what a [Change] tells.
type ChangeKind int

const (
	// ChangePut: the key has a new value.
	ChangePut ChangeKind = 1
	// ChangeDelete: the key was deleted.
	ChangeDelete ChangeKind = 2
	// ChangeStateComplete: everything the cache held when a [Cache.WatchPrefix]
	// with [WithState] began has been delivered. It has no key.
	ChangeStateComplete ChangeKind = 3
)

// Change is one change to a cache.
type Change struct {
	Kind  ChangeKind
	Key   string
	Value []byte
	// Offset is the change's place in the log of the key's shard. Changes to
	// keys that are not watched take offsets too, so gaps are normal.
	Offset uint64
	// Shard is the key's shard. It is always 0 from [Cache.WatchKey], which
	// does not say.
	Shard uint32
	// ExpiresAt is when the value expires. It is zero for never.
	ExpiresAt time.Time
}

// Watch delivers changes to a cache as they happen. Changes to one key arrive
// in order. It follows a shard to another broker without missing changes, and
// can then deliver again what [WithState] had already delivered.
type Watch struct {
	reader
	native   *native.Watch
	retained native.Offset
	// WatchKey reads one shard and does not say which.
	everyShard bool

	closing sync.Once
	closed  chan struct{} // Closed once last and lastErr are set.
	last    WatchPositions
	lastErr error
}

// WatchKey watches one key. Close the watch when done. ctx covers opening it,
// not reading from it.
func (c *Cache) WatchKey(ctx context.Context, key string, opts ...KeyWatchOption) (*Watch, error) {
	op := "watch a key in " + c.label
	if err := c.check(op, key); err != nil {
		return nil, err
	}
	var o watchOptions
	for _, opt := range opts {
		opt.applyKeyWatch(&o)
	}
	watch, failure := c.client.WatchKey(ctx, &c.name, key, o.state, o.from)
	return c.newWatch(op, false, watch, failure)
}

// WatchPrefix watches every key that starts with prefix, on every shard. An
// empty prefix is every key. Close the watch when done. ctx covers opening it,
// not reading from it.
func (c *Cache) WatchPrefix(ctx context.Context, prefix string, opts ...WatchOption) (*Watch, error) {
	op := "watch " + c.label
	if err := c.check(op, prefix); err != nil {
		return nil, err
	}
	var o watchOptions
	for _, opt := range opts {
		opt.applyWatch(&o)
	}
	shards := make([]uint32, 0, len(o.positions))
	offsets := make([]uint64, 0, len(o.positions))
	for shard, offset := range o.positions {
		shards, offsets = append(shards, shard), append(offsets, offset)
	}
	watch, failure := c.client.WatchPrefix(ctx, &c.name, prefix, o.state, shards, offsets)
	return c.newWatch(op, true, watch, failure)
}

func (c *Cache) newWatch(op string, everyShard bool, watch *native.Watch, failure *native.Failure) (*Watch, error) {
	if failure != nil {
		return nil, newError(op, failure)
	}
	retained, failure := watch.Retained()
	if failure != nil {
		watch.Close()
		return nil, newError(op, failure)
	}
	return &Watch{
		reader:     newReader("read from a watch on "+c.label, watch.Handle),
		native:     watch,
		retained:   retained,
		everyShard: everyShard,
		closed:     make(chan struct{}),
	}, nil
}

// Next waits for the next change. A read that ends with its context loses
// nothing. Concurrent calls take turns.
//
// An error of class [RetrySubscribe] ends the watch, and every later call
// returns it again: the watch fell behind ([ErrLagged]), or a shard could not
// be followed to another broker ([ErrSubscriptionEnded]). Open a new one with
// [ResumeWatch] or [WatchFrom] and nothing is missed.
func (w *Watch) Next(ctx context.Context) (*Change, error) {
	return read(ctx, &w.reader, func() (*Change, *Error) {
		for {
			item, failure := w.native.Next(ctx)
			if failure != nil {
				err := newError(w.op, failure)
				if err.Code == ErrSubscriptionEnded {
					err.over, err.EndReason = true, EndedByBroker
				}
				return nil, err
			}
			switch item.Kind {
			case native.WatchChange:
				change := &Change{Kind: ChangeDelete, Key: item.Key, Offset: item.Offset, Shard: item.Shard}
				if item.Found {
					change.Kind, change.Value = ChangePut, item.Value
				}
				if item.ExpiresAtMillis > 0 {
					change.ExpiresAt = time.UnixMilli(int64(item.ExpiresAtMillis))
				}
				return change, nil
			case native.WatchStateComplete:
				return &Change{Kind: ChangeStateComplete}, nil
			// The other shards of a prefix watch go on after either of these. The
			// watch ends all the same: carrying on would hide the missing shard.
			case native.WatchLagged:
				err := &Error{Op: w.op, Code: ErrLagged, resumeFrom: item.ResumeFrom, over: true}
				return nil, w.on(err, item.Shard)
			case native.WatchShardClosed:
				err := &Error{
					Op: w.op, Code: ErrSubscriptionEnded, EndReason: EndedByBroker, Message: item.Message, over: true,
				}
				return nil, w.on(err, item.Shard)
			}
		}
	})
}

// on names the shard of an error, for a watch that reads more than one.
func (w *Watch) on(err *Error, shard uint32) *Error {
	if w.everyShard {
		err.on(shard)
	}
	return err
}

// Changes iterates over changes until the watch or ctx ends or the loop breaks.
// It reads one change at a time, so breaking out loses none and a later call
// carries on. The error that ended it is yielded last, with a nil change.
func (w *Watch) Changes(ctx context.Context) iter.Seq2[*Change, error] {
	return all(ctx, w.Next)
}

// Close ends the watch. A read in progress returns an error that matches
// [ErrClosed]. It always returns nil.
//
// Once the [Client] is closed too, Close can take a few seconds: the library
// stops with the last thing that uses it.
func (w *Watch) Close() error {
	w.closing.Do(func() {
		w.last, w.lastErr = w.Positions()
		close(w.closed)
	})
	return w.reader.Close()
}

// StateSize is how many entries [WithState] delivers before later changes. ok
// is false without that option.
func (w *Watch) StateSize() (entries uint64, ok bool) { return w.retained.N, w.retained.Valid }

// Positions says where to resume a [Cache.WatchPrefix] with [ResumeWatch]. It
// covers every change [Watch.Next] has returned, handled or not, and still works
// after Close. A Next that was in progress during Close can have returned one
// more change, which the resumed watch then delivers again. It fails for a
// [Cache.WatchKey], which resumes with [WatchFrom].
func (w *Watch) Positions() (WatchPositions, error) {
	positions, failure := w.native.Positions()
	if failure != nil && failure.HandleClosed {
		<-w.closed
		return maps.Clone(w.last), w.lastErr
	}
	if failure != nil {
		return nil, newError("read the positions of a watch", failure)
	}
	return positions, nil
}

// Reconnects is how often a [Cache.WatchKey] has been opened again after it lost
// its connection. It fails for a [Cache.WatchPrefix], and once the watch is
// closed.
func (w *Watch) Reconnects() (uint64, error) {
	n, failure := w.native.Reconnects()
	if failure != nil {
		return 0, newError("read the reconnects of a watch", failure)
	}
	return n, nil
}
