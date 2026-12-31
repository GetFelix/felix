//go:build felixfake

package felix

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math/rand/v2"
	"runtime"
	"strings"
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

func subscribeShard(t *testing.T, s *Stream, opts ...ShardSubscribeOption) *ShardSubscription {
	t.Helper()
	sub, err := s.SubscribeShard(t.Context(), 0, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return sub
}

// publish writes payloads to shard 0 and returns the first one's offset.
func publish(t *testing.T, s *Stream, payloads ...string) uint64 {
	t.Helper()
	var first uint64
	for i, payload := range payloads {
		result, err := s.Publish(t.Context(), []byte(payload))
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first, _ = result.Offset()
		}
	}
	return first
}

func TestPublishAndSubscribe(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	echo := c.Stream("t", "n", "echo")
	sub := subscribeShard(t, echo)
	defer sub.Close()

	result, err := echo.Publish(t.Context(), []byte("one"), WithKey(nil))
	first, ok := result.Offset()
	if err != nil || !ok {
		t.Fatal(result, err)
	}
	if start, ok := sub.StartOffset(); !ok || start != first {
		t.Fatalf("start %d, %v; first %d", start, ok, first)
	}
	batch, err := echo.PublishBatch(t.Context(), [][]byte{[]byte("two"), nil, []byte("four")})
	if err != nil || len(batch) != 3 {
		t.Fatal(batch, err)
	}
	if last, ok := batch[2].Offset(); !ok || last != first+3 {
		t.Fatal(last, ok)
	}
	if _, err := echo.Publish(t.Context(), []byte("five"), WithShard(0)); err != nil {
		t.Fatal(err)
	}

	for i, want := range []string{"one", "two", "", "four", "five"} {
		ev, err := sub.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if string(ev.Payload) != want || ev.Payload == nil {
			t.Fatalf("event %d: %+v", i, ev)
		}
		if offset, ok := ev.Offset(); !ok || offset != first+uint64(i) {
			t.Fatalf("event %d is at %d, %v", i, offset, ok)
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
	_, err := c.Stream("t", "n", "echo").SubscribeShard(t.Context(), 0, StartAt(1<<40))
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
			_, err := echo.Publish(t.Context(), nil, WithAtLeastOnce(), WithShard(0))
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
	shard := subscribeShard(t, c.Stream("t", "n", "echo"))
	defer shard.Close()

	for name, tc := range map[string]struct {
		call func(context.Context) error
		code Code
	}{
		"publish":   {func(ctx context.Context) error { _, err := hang.Publish(ctx, nil); return err }, ErrOutcomeUnknown},
		"subscribe": {func(ctx context.Context) error { _, err := hang.Subscribe(ctx); return err }, ErrCanceled},
		"subscribe to a shard": {func(ctx context.Context) error {
			_, err := hang.SubscribeShard(ctx, 0)
			return err
		}, ErrCanceled},
		"next of a shard": {func(ctx context.Context) error { _, err := shard.Next(ctx); return err }, ErrCanceled},
		"next":            {func(ctx context.Context) error { _, err := sub.Next(ctx); return err }, ErrCanceled},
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
	last, started := uint64(0), false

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

	for seen := 0; seen < count; {
		ctx, cancel := context.WithTimeout(t.Context(), time.Duration(rand.IntN(400))*time.Microsecond)
		ev, err := sub.Next(ctx)
		cancel()
		switch {
		case errors.Is(err, context.DeadlineExceeded):
		case err != nil:
			t.Fatal(err)
		default:
			offset, _ := ev.Offset()
			if started && offset != last+1 {
				t.Fatalf("got offset %d after %d", offset, last)
			}
			last, started = offset, true
			seen++
		}
	}
}

func TestCloseDuringCalls(t *testing.T) {
	noLeaks(t)
	for range 30 {
		c := connect(t)
		echo, hang := c.Stream("t", "n", "echo"), c.Stream("t", "n", "hang")
		sub, shard := subscribe(t, echo), subscribeShard(t, echo)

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
			run(ErrCanceled, func() error { _, err := shard.Next(t.Context()); return err })
			run(ErrCanceled, func() error { _, err := shard.Stats(); return err })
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
			calls.Go(func() { shard.Close() })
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
	first := publish(t, echo, "\x00", "\x01", "\x02", "\x03")
	sub := subscribeShard(t, echo, StartAt(first), EndBefore(first+4))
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
	_, err := sub.Next(t.Context())
	if e := (*Error)(nil); !errors.As(err, &e) || e.Code != ErrSubscriptionEnded || e.EndReason != EndedAtEnd {
		t.Fatal(err)
	}

	// Any other ending is an error, so a loop cannot mistake it for the end.
	deleted := subscribeShard(t, c.Stream("t", "n", "deleted"))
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
				if _, twice := seen.LoadOrStore(string(ev.Payload), true); twice {
					t.Errorf("%s was delivered twice", ev.Payload)
				}
			}
		})
	}
	readers.Wait()
}

func classOf(err error) Retry {
	var e *Error
	if !errors.As(err, &e) {
		return -1
	}
	class, _ := e.Retry()
	return class
}

func TestTheBrokersAnswerDecidesTheRetry(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	for stream, want := range map[string]struct {
		code   Code
		class  Retry
		pause  time.Duration
		broker *BrokerError
	}{
		"ack-lost": {ErrOutcomeUnknown, RetryIfIdempotent, 0, nil},
		"down":     {ErrConnection, RetryNow, 0, nil},
		"busy":     {ErrOverloaded, RetryAfterPause, 250 * time.Millisecond, &BrokerError{Code: "overloaded", Reason: "tenant_rate"}},
		"too-big":  {ErrFailed, RetryFatal, 0, &BrokerError{Code: "limit_exceeded", LimitBytes: 1024}},
		// The status alone would say to send it again.
		"gone": {ErrShardUnavailable, RetryFatal, 0, &BrokerError{Code: "shard_unavailable"}},
	} {
		_, err := c.Stream("t", "n", stream).Publish(t.Context(), nil)
		var e *Error
		if !errors.As(err, &e) || e.Code != want.code {
			t.Errorf("%s: got %v", stream, err)
			continue
		}
		if class, pause := e.Retry(); class != want.class || pause != want.pause {
			t.Errorf("%s: retry %v after %v", stream, class, pause)
		}
		if (e.Broker == nil) != (want.broker == nil) {
			t.Errorf("%s: broker %+v", stream, e.Broker)
		} else if want.broker != nil && (e.Broker.Code != want.broker.Code ||
			e.Broker.Reason != want.broker.Reason || e.Broker.LimitBytes != want.broker.LimitBytes) {
			t.Errorf("%s: broker %+v", stream, e.Broker)
		}
		// A lost acknowledgement is not this program closing the client.
		if errors.Is(err, ErrClosed) {
			t.Errorf("%s: %v matches ErrClosed", stream, err)
		}
	}
	// The details belong to one failure and do not stick to the thread.
	for range 20 {
		_, err := c.Stream("t", "n", "down").Publish(t.Context(), nil)
		if e := (*Error)(nil); !errors.As(err, &e) || e.Broker != nil {
			t.Fatalf("%v carries %+v", err, e.Broker)
		}
	}
}

func TestGroupLostAnswerClassification(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()

	claim := GroupRecord{Shard: 0, Offset: 1, Attempts: 1}
	if err := c.Stream("t", "n", "ack-lost").Group("g").Ack(t.Context(), claim); !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, ErrClosed) {
		t.Fatalf("ack-lost Ack: got %v, want ErrOutcomeUnknown", err)
	}
	if _, err := c.Stream("t", "n", "down").Group("g").PollShard(t.Context(), 0, PollOptions{MaxRecords: 1}); !errors.Is(err, ErrConnection) || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("down PollShard: got %v, want ErrConnection (not ErrOutcomeUnknown)", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
	defer cancel()
	if err := c.Stream("t", "n", "hang").Group("g").Ack(ctx, claim); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("timed out Ack: got %v, want ErrOutcomeUnknown", err)
	}
	ctx2, cancel2 := context.WithTimeout(t.Context(), 5*time.Millisecond)
	defer cancel2()
	if _, err := c.Stream("t", "n", "hang").Group("g").PollShard(ctx2, 0, PollOptions{MaxRecords: 1}); !errors.Is(err, ErrCanceled) || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("timed out PollShard: got %v, want ErrCanceled (not ErrOutcomeUnknown)", err)
	}
}

// A failure that ends a subscription must not be followed by what looks like a
// normal end.
func TestAFailedSubscriptionStaysFailed(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	for name, tc := range map[string]struct {
		code Code
		opts []ShardSubscribeOption
	}{
		"mem-cut":  {ErrConnection, nil},
		"mem-drop": {ErrDropped, nil},
		"lag":      {ErrLagged, []ShardSubscribeOption{EndBefore(100)}},
	} {
		stream := c.Stream("t", "n", name)
		sub := subscribeShard(t, stream, tc.opts...)
		publish(t, stream, "a", "b")
		ev, err := sub.Next(t.Context())
		if err != nil {
			t.Fatal(name, err)
		}
		if _, ok := ev.Offset(); ok != (name == "lag") {
			t.Errorf("%s: an offset, %v", name, ok)
		}
		var first error
		for i := range 3 {
			_, err := sub.Next(t.Context())
			if i == 0 {
				first = err
			}
			if !errors.Is(err, tc.code) || classOf(err) != RetrySubscribe || errors.Is(err, ErrSubscriptionEnded) || err != first {
				t.Errorf("%s, read %d: got %v, %v", name, i, err, classOf(err))
			}
		}
		if e := (*Error)(nil); name == "lag" && errors.As(first, &e) {
			offset, _ := ev.Offset()
			if from, ok := e.ResumeFrom(); !ok || from != offset+1 {
				t.Errorf("resume from %d, %v", from, ok)
			}
		}
		// The loop ends too, with that error.
		var errs []error
		for _, err := range sub.Events(t.Context()) {
			errs = append(errs, err)
		}
		if len(errs) != 1 || errs[0] != first {
			t.Errorf("%s: the loop gave %v", name, errs)
		}
		sub.Close()
		if _, err := sub.Next(t.Context()); !errors.Is(err, ErrClosed) {
			t.Errorf("%s, closed: got %v", name, err)
		}
	}

	// One that the broker closed is over too, and can be opened again.
	ended := subscribeShard(t, c.Stream("t", "n", "ended"))
	defer ended.Close()
	if _, err := ended.Next(t.Context()); !errors.Is(err, ErrSubscriptionEnded) || classOf(err) != RetrySubscribe {
		t.Error(err)
	}
}

func TestALostConnectionIsReadAcross(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	cut := c.Stream("t", "n", "cut")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	shard, all := subscribeShard(t, cut), subscribe(t, cut)
	defer shard.Close()
	defer all.Close()
	publish(t, cut, "a", "b", "c")

	for name, events := range map[string]func(context.Context) iter.Seq2[*Event, error]{
		"one shard": shard.Events, "all shards": all.Events,
	} {
		var got string
		var errs []error
		for ev, err := range events(ctx) {
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if got += string(ev.Payload); len(got) == 3 {
				break
			}
		}
		if got != "abc" || len(errs) != 1 || classOf(errs[0]) != RetryNow {
			t.Errorf("%s: got %q and %v", name, got, errs)
		}
	}
}

// Why a shard was lost decides what the reader does, and records that are gone
// must not look like a failure that calling Next again repairs.
func TestALostShardSaysWhatItMissed(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	for name, tc := range map[string]struct {
		code   Code
		class  Retry
		missed *MissedRange
		rest   string
	}{
		"cut":       {ErrConnection, RetryNow, nil, "bcd"},
		"lag":       {ErrLagged, RetryNow, nil, "bcd"},
		"no-access": {ErrAuth, RetryFatal, nil, "bcd"},
		"trimmed":   {ErrDropped, RetryFatal, &MissedRange{}, "d"},
		"mem-cut":   {ErrDropped, RetryFatal, nil, "bcd"},
		"mem-drop":  {ErrDropped, RetryFatal, nil, "bcd"},
		"mem-moved": {ErrDropped, RetryFatal, nil, "bcd"},
	} {
		stream := c.Stream("t", "n", name)
		sub := subscribe(t, stream)
		publish(t, stream, "a", "b", "c", "d")
		if _, err := sub.Next(t.Context()); err != nil {
			t.Fatal(name, err)
		}
		before := sub.Positions()
		_, err := sub.Next(t.Context())
		var e *Error
		if !errors.As(err, &e) || e.Code != tc.code || classOf(err) != tc.class {
			t.Fatalf("%s: got %v, %v", name, err, classOf(err))
		}
		if shard, ok := e.Shard(); !ok || shard != 0 {
			t.Errorf("%s: does not say which shard: %d, %v", name, shard, ok)
		}
		if tc.missed != nil {
			tc.missed.First, tc.missed.End = before[0], before[0]+2
		}
		if (e.Missed == nil) != (tc.missed == nil) || e.Missed != nil && *e.Missed != *tc.missed {
			t.Errorf("%s: missed %v, want %v", name, e.Missed, tc.missed)
		}
		if after := sub.Positions(); tc.missed != nil && after[0] != tc.missed.End {
			t.Errorf("%s: resumes at %v after %v", name, after, *tc.missed)
		}
		if name == "no-access" && (e.Broker == nil || e.Broker.Code != "forbidden") {
			t.Errorf("%s: broker %v", name, e.Broker)
		}
		if name == "trimmed" && (e.Cursor == nil || e.Cursor.Available != tc.missed.End) {
			t.Errorf("%s: cursor %v", name, e.Cursor)
		}
		// The subscription goes on whatever the error was.
		var rest string
		for len(rest) < len(tc.rest) {
			ev, err := sub.Next(t.Context())
			if err != nil {
				t.Fatal(name, err)
			}
			rest += string(ev.Payload)
		}
		if rest != tc.rest {
			t.Errorf("%s: went on with %q", name, rest)
		}
		if _, known := sub.Positions()[0]; known == strings.HasPrefix(name, "mem") {
			t.Errorf("%s: positions %v", name, sub.Positions())
		}
		sub.Close()
	}
}

func TestSubscribeReadsEveryShard(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	wide := c.Stream("t", "n", fresh("wide"))
	sub := subscribe(t, wide)
	if sub.Shards() != 3 || !maps.Equal(sub.Positions(), Positions{0: 0, 1: 0, 2: 0}) {
		t.Fatal(sub.Shards(), sub.Positions())
	}
	send := func(payload string, shards ...uint32) {
		t.Helper()
		for _, shard := range shards {
			if _, err := wide.Publish(t.Context(), []byte(payload), WithShard(shard)); err != nil {
				t.Fatal(err)
			}
		}
	}
	collect := func(sub *Subscription, n int) map[uint32]string {
		t.Helper()
		got := map[uint32]string{}
		for range n {
			ev, err := sub.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			got[ev.Shard] += string(ev.Payload)
		}
		return got
	}
	defer sub.Close()
	send("a", 0, 1)
	send("b", 1)
	if got := collect(sub, 3); got[0] != "a" || got[1] != "ab" {
		t.Fatal(got)
	}
	sub.Close()

	// Each shard resumes on its own, and Positions outlives the subscription.
	positions := sub.Positions()
	if positions[2] != 0 || len(positions) != 3 {
		t.Fatal(positions)
	}
	send("c", 0, 1, 2)
	// Shard 2 delivered nothing, and its record was published while nobody was
	// subscribed. StartLatest must not skip it.
	sub = subscribe(t, wide, ResumeFrom(positions), StartLatest())
	defer sub.Close()
	if got := collect(sub, 3); got[0] != "c" || got[1] != "c" || got[2] != "c" {
		t.Fatal(got)
	}
	if after := sub.Positions(); after[0] != positions[0]+1 || after[1] != positions[1]+1 || after[2] != 1 {
		t.Fatal(positions, after)
	}
}

// A durable shard resumes at its offset on the new broker, so nothing was missed.
func TestAMovedDurableShardIsNotAnError(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	stream := c.Stream("t", "n", "moved")
	sub := subscribe(t, stream)
	defer sub.Close()
	publish(t, stream, "a", "b")
	for _, want := range []string{"a", "b"} {
		ev, err := sub.Next(t.Context())
		if err != nil || string(ev.Payload) != want {
			t.Fatalf("got %v, %v, want %s", ev, err, want)
		}
	}
}

// Positions and a position built by hand both name the next event, so resuming
// neither repeats the handled one nor skips the one after it.
func TestResumeFromDeliversExactlyTheNextEvent(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	stream := c.Stream("t", "n", fresh("resume"))
	sub := subscribe(t, stream)
	defer sub.Close()
	publish(t, stream, "a", "b", "c")
	handled, err := sub.Next(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	offset, _ := handled.Offset()
	for name, positions := range map[string]Positions{
		"Positions": sub.Positions(),
		"by hand":   {handled.Shard: offset + 1},
	} {
		resumed := subscribe(t, stream, ResumeFrom(positions))
		ev, err := resumed.Next(t.Context())
		if err != nil {
			t.Fatal(name, err)
		}
		if next, _ := ev.Offset(); string(ev.Payload) != "b" || next != offset+1 {
			t.Errorf("%s: resumed with %s at %d after offset %d", name, ev.Payload, next, offset)
		}
		resumed.Close()
	}
}

// One refused offset among several says which entry of the positions to change.
func TestARefusedResumeNamesItsShard(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	stream := c.Stream("t", "n", fresh("wide-refused"))
	for range 3 {
		for shard := range uint32(3) {
			if _, err := stream.Publish(t.Context(), []byte{byte(shard)}, WithShard(shard)); err != nil {
				t.Fatal(err)
			}
		}
	}
	positions := Positions{0: 3, 1: 1, 2: 3}
	_, err := stream.Subscribe(t.Context(), ResumeFrom(positions))
	var e *Error
	if !errors.As(err, &e) || e.Code != ErrCursor || e.Cursor == nil {
		t.Fatal(err)
	}
	shard, ok := e.Shard()
	if !ok || shard != 1 || e.Cursor.Requested != 1 {
		t.Fatalf("shard %d, %v: %+v", shard, ok, e.Cursor)
	}
	positions[shard] = e.Cursor.Available
	sub := subscribe(t, stream, ResumeFrom(positions))
	defer sub.Close()
	ev, err := sub.Next(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if offset, _ := ev.Offset(); ev.Shard != 1 || offset != 2 {
		t.Fatalf("resumed at offset %d of shard %d", offset, ev.Shard)
	}

	// An error of a whole call names no shard, and one of a single shard does.
	_, err = c.Stream("t", "n", "missing").Subscribe(t.Context())
	if !errors.As(err, &e) {
		t.Fatal(err)
	}
	if shard, ok := e.Shard(); ok {
		t.Errorf("%v names shard %d", err, shard)
	}
	_, err = stream.SubscribeShard(t.Context(), 2, StartAt(99))
	if !errors.As(err, &e) {
		t.Fatal(err)
	}
	if shard, ok := e.Shard(); !ok || shard != 2 {
		t.Errorf("%v names shard %d, %v", err, shard, ok)
	}
}

func TestAPauseBeforeARetryEndsWithItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	busy := &Error{Op: "read", Code: ErrOverloaded, Broker: &BrokerError{retry: RetryAfterPause, pause: time.Hour}}
	var errs []error
	for _, err := range all(ctx, func(context.Context) (int, error) { return 0, busy }) {
		errs = append(errs, err)
		cancel()
	}
	if len(errs) != 2 || errs[0] != error(busy) || !errors.Is(errs[1], context.Canceled) || !errors.Is(errs[1], ErrCanceled) {
		t.Fatal(errs)
	}
}

func TestADeletedStreamEndsAfterItsEvents(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	stream := c.Stream("t", "n", "wide-deleted")
	sub := subscribe(t, stream)
	defer sub.Close()
	publish(t, stream, "a", "b")
	var got string
	var last error
	for ev, err := range sub.Events(t.Context()) {
		if last = err; err == nil {
			got += string(ev.Payload)
		}
	}
	var e *Error
	if got != "ab" || !errors.As(last, &e) || e.EndReason != EndedStreamDeleted || classOf(last) != RetryFatal {
		t.Fatal(got, last)
	}
}

func TestFinishPublishingKeepsUnacknowledgedRecords(t *testing.T) {
	noLeaks(t)
	for _, flush := range []bool{true, false} {
		c := connect(t)
		stream := c.Stream("t", "n", fmt.Sprint("flush-", flush))
		sub := subscribe(t, stream)
		for _, payload := range []string{"a", "b"} {
			result, err := stream.Publish(t.Context(), []byte(payload), WithAck(AckNone))
			if _, ok := result.Offset(); err != nil || ok {
				t.Fatal(result, err)
			}
		}
		if flush {
			if err := c.FinishPublishing(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := stream.Publish(t.Context(), nil); !errors.Is(err, ErrFailed) {
				t.Errorf("publish after a flush: got %v", err)
			}
		}
		c.Close()
		var got string
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		for len(got) < 2 {
			ev, err := sub.Next(ctx)
			if err != nil {
				break
			}
			got += string(ev.Payload)
		}
		cancel()
		if want := map[bool]string{true: "ab", false: ""}[flush]; got != want {
			t.Errorf("flush %v: got %q", flush, got)
		}
		sub.Close()
		if err := c.FinishPublishing(t.Context()); !errors.Is(err, ErrClosed) {
			t.Error(err)
		}
	}
}
