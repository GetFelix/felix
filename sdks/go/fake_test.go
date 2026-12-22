//go:build felixfake

package felix

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// These run against the fake library in internal/native/fake.c, which aborts
// the process when the binding breaks the ABI's rules.

func libraryObjects() int { return native.FakeLive() }

func connect(t *testing.T) *Client {
	t.Helper()
	c, err := Connect(t.Context(), Config{Addrs: []string{"fake"}, Tenant: "t", Token: "k"})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func subscribe(t *testing.T, s *Stream, opts ...SubscribeOption) *Subscription {
	t.Helper()
	sub, err := s.Subscribe(t.Context(), opts...)
	if err != nil {
		t.Fatal(err)
	}
	return sub
}

func TestPublishAndSubscribe(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	echo := c.Stream("t", "n", "echo")
	sub := subscribe(t, echo)
	defer sub.Close()

	first, err := echo.Publish(t.Context(), []byte("one"), WithKey(nil))
	if err != nil || !first.HasOffset {
		t.Fatal(first, err)
	}
	if start, ok := sub.StartOffset(); !ok || start != first.Offset {
		t.Fatalf("start %d, %v; first %d", start, ok, first.Offset)
	}
	batch, err := echo.PublishBatch(t.Context(), [][]byte{[]byte("two"), nil, []byte("four")})
	if err != nil || len(batch) != 3 || batch[2].Offset != first.Offset+3 {
		t.Fatal(batch, err)
	}
	if _, err := echo.Publish(t.Context(), []byte("five"), WithShard(0)); err != nil {
		t.Fatal(err)
	}

	for i, want := range []string{"one", "two", "", "four", "five"} {
		ev, err := sub.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if string(ev.Payload) != want || ev.Payload == nil || !ev.HasOffset || ev.Offset != first.Offset+uint64(i) {
			t.Fatalf("event %d: %+v", i, ev)
		}
		if string(ev.Key) != "order-17" || ev.Publisher != "alice" || ev.SkippedBefore != 4 ||
			ev.SkipReason != SkipLostInReform || ev.Timestamp.UnixMicro() != 1700000000000001 {
			t.Fatalf("event %d: %+v", i, ev)
		}
		if len(ev.Headers) != 2 || ev.Headers[0].Name != "trace" || string(ev.Headers[0].Value) != "abc" ||
			ev.Headers[1].Name != "empty" || len(ev.Headers[1].Value) != 0 {
			t.Fatalf("headers %+v", ev.Headers)
		}
	}
	if stats, err := sub.Stats(); err != nil || stats != (SubscriptionStats{1, 2, 3}) {
		t.Fatal(stats, err)
	}
}

func TestErrorsCarryTheLibrarysExplanation(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()

	// Refused before it starts: the message is in the calling thread.
	for range 200 {
		_, err := c.Stream("t", "n", "refused").Publish(t.Context(), nil)
		var e *Error
		if !errors.As(err, &e) || e.Code != ErrInvalidArgument || e.Message != "the fake refuses this stream" {
			t.Fatal(err)
		}
	}
	// Failed in the callback.
	if _, err := c.Stream("t", "n", "missing").Publish(t.Context(), nil); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if _, err := c.Stream("t", "n", "echo").PublishBatch(t.Context(), [][]byte{{1}}, WithShard(9)); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if _, err := Connect(t.Context(), Config{Addrs: []string{"down"}, Tenant: "t", Token: "k"}); !errors.Is(err, ErrConnection) {
		t.Fatal(err)
	}
	// The cursor details are in the callback's thread.
	_, err := c.Stream("t", "n", "echo").Subscribe(t.Context(), StartAt(1<<40))
	var e *Error
	if !errors.As(err, &e) || e.Code != ErrCursor || e.Cursor == nil || !e.Cursor.InFuture ||
		e.Cursor.Requested != 1<<40 || string(e.Cursor.TrimHeaders) != "trimmed-by" {
		t.Fatalf("%v: %+v", err, e)
	}
}

func TestMisuseIsRefusedBeforeTheLibrary(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	echo := c.Stream("t", "n", "echo")
	for name, call := range map[string]func() error{
		"NUL in a name": func() error {
			_, err := c.Stream("t", "n", "echo\x00x").Publish(t.Context(), nil)
			return err
		},
		"NUL in a name, subscribing": func() error {
			_, err := c.Stream("t\x00", "n", "echo").Subscribe(t.Context())
			return err
		},
		"empty batch":   func() error { _, err := echo.PublishBatch(t.Context(), nil); return err },
		"key and shard": func() error { _, err := echo.Publish(t.Context(), nil, WithKey(nil), WithShard(0)); return err },
		"batch at least once": func() error {
			_, err := echo.PublishBatch(t.Context(), [][]byte{nil}, AtLeastOnce())
			return err
		},
	} {
		if err := call(); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestContextEndsACall(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	hang := c.Stream("t", "n", "hang")
	sub := subscribe(t, c.Stream("t", "n", "echo"))
	defer sub.Close()

	for name, tc := range map[string]struct {
		call func(context.Context) error
		code Code
	}{
		"publish":   {func(ctx context.Context) error { _, err := hang.Publish(ctx, nil); return err }, ErrOutcomeUnknown},
		"subscribe": {func(ctx context.Context) error { _, err := hang.Subscribe(ctx); return err }, ErrCanceled},
		"next":      {func(ctx context.Context) error { _, err := sub.Next(ctx); return err }, ErrCanceled},
		"connect": {func(ctx context.Context) error {
			_, err := Connect(ctx, Config{Addrs: []string{"hang"}, Tenant: "t", Token: "k"})
			return err
		}, ErrCanceled},
	} {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
		err := tc.call(ctx)
		cancel()
		if !errors.Is(err, tc.code) || !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrClosed) {
			t.Errorf("%s: got %v", name, err)
		}

		// A context that is already over sends nothing, so the outcome is known.
		ctx, cancel = context.WithCancel(t.Context())
		cancel()
		if err := tc.call(ctx); !errors.Is(err, ErrCanceled) || !errors.Is(err, context.Canceled) {
			t.Errorf("%s, already canceled: got %v", name, err)
		}
	}
}

func TestACanceledReadLosesNothing(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	echo := c.Stream("t", "n", "echo")
	sub := subscribe(t, echo)
	defer sub.Close()

	const count = 300
	var publisher sync.WaitGroup
	publisher.Go(func() {
		for range count {
			if _, err := echo.Publish(t.Context(), []byte("x")); err != nil {
				t.Error(err)
			}
		}
	})
	defer publisher.Wait()

	next, _ := sub.StartOffset()
	for end := next + count; next < end; {
		ctx, cancel := context.WithTimeout(t.Context(), time.Duration(rand.IntN(400))*time.Microsecond)
		ev, err := sub.Next(ctx)
		cancel()
		switch {
		case errors.Is(err, context.DeadlineExceeded):
		case err != nil:
			t.Fatal(err)
		case ev.Offset != next:
			t.Fatalf("got offset %d, want %d", ev.Offset, next)
		default:
			next++
		}
	}
}

func TestCloseDuringCalls(t *testing.T) {
	noLeaks(t)
	for range 30 {
		c := connect(t)
		echo, hang := c.Stream("t", "n", "echo"), c.Stream("t", "n", "hang")
		sub := subscribe(t, echo)

		var calls sync.WaitGroup
		run := func(allowed Code, call func() error) {
			calls.Go(func() {
				for {
					err := call()
					if err == nil {
						continue
					}
					if !errors.Is(err, ErrClosed) || !(errors.Is(err, ErrCanceled) || errors.Is(err, allowed)) {
						t.Errorf("got %v", err)
					}
					return
				}
			})
		}
		for range 4 {
			run(ErrOutcomeUnknown, func() error { _, err := hang.Publish(t.Context(), []byte("x")); return err })
			run(ErrOutcomeUnknown, func() error { _, err := echo.Publish(t.Context(), []byte("x")); return err })
			run(ErrCanceled, func() error { _, err := sub.Next(t.Context()); return err })
			run(ErrCanceled, func() error { _, err := sub.Stats(); return err })
			run(ErrCanceled, func() error {
				s, err := echo.Subscribe(t.Context())
				if err == nil {
					s.Close()
				}
				return err
			})
		}
		time.Sleep(time.Duration(rand.IntN(2000)) * time.Microsecond)
		for range 3 {
			calls.Go(func() { c.Close() })
			calls.Go(func() { sub.Close() })
		}
		calls.Wait()
	}
}

func TestASubscriptionOutlivesItsClient(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	echo := c.Stream("t", "n", "echo")
	sub := subscribe(t, echo)
	defer sub.Close()
	if _, err := echo.Publish(t.Context(), []byte("x")); err != nil {
		t.Fatal(err)
	}
	c.Close()
	if _, err := sub.Next(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := echo.Publish(t.Context(), nil); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

// The garbage collector frees what a program forgot to close, but not while a
// call on it is in progress.
func TestGarbageCollectedHandles(t *testing.T) {
	noLeaks(t)
	stop := make(chan struct{})
	var collector sync.WaitGroup
	collector.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				runtime.GC()
			}
		}
	})

	var calls sync.WaitGroup
	for range 20 {
		calls.Go(func() {
			// Nothing refers to the client but the call itself.
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer cancel()
			_, err := connect(t).Stream("t", "n", "hang").Publish(ctx, nil)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("publish: got %v", err)
			}
			_, err = subscribe(t, connect(t).Stream("t", "n", "echo")).Next(ctx)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("next: got %v", err)
			}
		})
	}
	calls.Wait()
	for deadline := time.Now().Add(10 * time.Second); native.Live().Handles > 0 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	close(stop)
	collector.Wait()
}

func TestEvents(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	echo := c.Stream("t", "n", "echo")
	sent, err := echo.PublishBatch(t.Context(), [][]byte{{0}, {1}, {2}, {3}})
	if err != nil {
		t.Fatal(err)
	}
	first := sent[0].Offset
	sub := subscribe(t, echo, StartAt(first), EndBefore(first+4))
	defer sub.Close()

	var got []byte
	for ev, err := range sub.Events(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, ev.Payload...)
		if len(got) == 2 {
			break
		}
	}
	// A second loop carries on where the first broke off, and the end offset
	// ends it without an error.
	for ev, err := range sub.Events(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, ev.Payload...)
	}
	if !bytes.Equal(got, []byte{0, 1, 2, 3}) {
		t.Fatal(got)
	}
	_, err = sub.Next(t.Context())
	if e := (*Error)(nil); !errors.As(err, &e) || e.Code != ErrSubscriptionEnded || e.EndReason != EndedAtEnd {
		t.Fatal(err)
	}

	// Any other ending is an error, so a loop cannot mistake it for the end.
	deleted := subscribe(t, c.Stream("t", "n", "deleted"))
	defer deleted.Close()
	var errs []error
	for _, err := range deleted.Events(t.Context()) {
		errs = append(errs, err)
	}
	e := (*Error)(nil)
	if len(errs) != 1 || !errors.As(errs[0], &e) || e.EndReason != EndedStreamDeleted {
		t.Fatal(errs)
	}
}

func TestReadersShareASubscription(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	echo := c.Stream("t", "n", "echo")
	sub := subscribe(t, echo)
	defer sub.Close()
	const count = 200
	for i := range count {
		if _, err := echo.Publish(t.Context(), fmt.Append(nil, i)); err != nil {
			t.Fatal(err)
		}
	}
	var seen sync.Map
	var readers sync.WaitGroup
	for range 8 {
		readers.Go(func() {
			for range count / 8 {
				ev, err := sub.Next(t.Context())
				if err != nil {
					t.Error(err)
					return
				}
				if _, twice := seen.LoadOrStore(ev.Offset, true); twice {
					t.Errorf("offset %d was delivered twice", ev.Offset)
				}
			}
		})
	}
	readers.Wait()
}
