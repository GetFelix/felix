package felix

import (
	"context"
	"errors"
	"iter"
	"time"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// reader is the part of a subscription or watch that lets one read run at a
// time and remembers the error that ended it. The library reports a failed
// subscription once and then says it is closed, which reads as a normal end.
type reader struct {
	op     string
	handle *native.Handle
	turn   chan struct{} // Holds one read at a time, and guards over.
	over   *Error
}

func newReader(op string, handle *native.Handle) reader {
	return reader{op: op, handle: handle, turn: make(chan struct{}, 1)}
}

// read runs one read in turn. An error it returns with over set is final.
func read[T any](ctx context.Context, r *reader, next func() (T, *Error)) (T, error) {
	var none T
	select {
	case r.turn <- struct{}{}:
		defer func() { <-r.turn }()
	case <-ctx.Done():
		return none, &Error{Op: r.op, Code: ErrCanceled, Err: ctx.Err()}
	}
	if r.over != nil && !r.handle.Closed() {
		return none, r.over
	}
	item, err := next()
	if err == nil {
		return item, nil
	}
	if err.over {
		r.over = err
	}
	return none, err
}

// Close ends it. A read in progress returns an error that matches [ErrClosed].
// It always returns nil.
//
// Once the [Client] is closed too, Close can take a few seconds: the library
// stops with the last thing that uses it.
func (r *reader) Close() error {
	r.handle.Close()
	return nil
}

// all repeats next until the reader is over, ctx ends or the loop breaks.
func all[T any](ctx context.Context, next func(context.Context) (T, error)) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		for {
			item, err := next(ctx)
			if err == nil {
				if !yield(item, nil) {
					return
				}
				continue
			}
			var e *Error
			if errors.As(err, &e) && e.EndReason == EndedAtEnd {
				return
			}
			if !yield(item, err) || e == nil || e.Err != nil {
				return
			}
			switch class, pause := e.Retry(); class {
			case RetryNow, RetryAfterPause:
				if !sleep(ctx, pause) {
					yield(item, &Error{Op: e.Op, Code: ErrCanceled, Err: ctx.Err()})
					return
				}
			default:
				return
			}
		}
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
