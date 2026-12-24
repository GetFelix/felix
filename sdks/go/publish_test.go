//go:build felixfake

package felix

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// payloads reads n events of shard 0 from offset on.
func payloads(t *testing.T, s *Stream, from uint64, n int) (out []string) {
	t.Helper()
	sub := subscribeShard(t, s, StartAt(from))
	defer sub.Close()
	for range n {
		ev, err := sub.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, string(ev.Payload))
	}
	return out
}

func TestPublishWithHeaders(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	s := c.Stream("t", "n", fresh("headed"))
	record := Record{
		Payload: []byte("paid"), Key: []byte("order-1"),
		Headers: []Header{{"trace", []byte("abc")}, {"trace", nil}},
	}
	first, err := s.PublishWithHeaders(t.Context(), record)
	if err != nil {
		t.Fatal(err)
	}
	if offset, ok := first.Offset(); !ok || offset != 0 {
		t.Fatal(offset, ok)
	}
	batch, err := s.PublishBatchWithHeaders(t.Context(), []Record{record, {}, {Payload: []byte("plain")}}, WithAck(AckPerBatch))
	if err != nil || len(batch) != 3 {
		t.Fatal(batch, err)
	}
	const stored = "paid|order-1|trace=abc|trace="
	if got := payloads(t, s, 0, 4); !slices.Equal(got, []string{stored, stored, "", "plain"}) {
		t.Fatalf("stored %q", got)
	}
	for _, name := range []string{"", "felix.kept"} {
		refused := Record{Headers: []Header{{Name: name}}}
		if _, err := s.PublishWithHeaders(t.Context(), refused); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("header %q: got %v", name, err)
		}
		if _, err := s.PublishBatchWithHeaders(t.Context(), []Record{record, refused}); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("header %q in a batch: got %v", name, err)
		}
	}
}

func TestPublishKeyedReportsEachRecord(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	// The fake's shard is the sum of the key's bytes, modulo 3.
	records := []KeyedRecord{{[]byte{0}, []byte("a")}, {[]byte{2}, []byte("b")}, {[]byte{3}, []byte("c")}, {nil, []byte("d")}}
	s := c.Stream("t", "n", fresh("wide-keyed"))
	results, err := s.PublishKeyed(t.Context(), records, WithAtLeastOnce(), WithAck(AckPerMessage))
	if err != nil || len(results) != 4 {
		t.Fatal(results, err)
	}
	for i, want := range []uint64{0, 0, 1, 2} {
		if offset, ok := results[i].Offset(); !ok || offset != want || results[i].Err != nil {
			t.Errorf("record %d: offset %d, %v, %v", i, offset, ok, results[i].Err)
		}
	}
	if got := payloads(t, s, 0, 3); !slices.Equal(got, []string{"a", "c", "d"}) {
		t.Errorf("shard 0 has %q", got)
	}

	// One shard refuses and the others go on.
	partial := c.Stream("t", "n", "wide-partial")
	results, err = partial.PublishKeyed(t.Context(), []KeyedRecord{{[]byte{0}, []byte("a")}, {[]byte{1}, []byte("b")}, {[]byte{2}, []byte("c")}})
	if !errors.Is(err, ErrShardUnavailable) || len(results) != 3 {
		t.Fatal(results, err)
	}
	if results[0].Err != nil || results[2].Err != nil {
		t.Error(results)
	}
	var e *Error
	if !errors.As(results[1].Err, &e) || e.Message != "shard 1 has no leader" {
		t.Fatal(results[1].Err)
	}
	if class, pause := e.Retry(); class != RetryAfterPause || pause != 40*time.Millisecond {
		t.Error(class, pause)
	}

	// Each refusing shard has its own reason.
	refusing := c.Stream("t", "n", "wide-refusing")
	results, err = refusing.PublishKeyed(t.Context(), []KeyedRecord{{[]byte{0}, nil}, {[]byte{1}, nil}, {[]byte{2}, nil}, {[]byte{4}, nil}})
	if len(results) != 4 || results[0].Err != nil || err == nil {
		t.Fatal(results, err)
	}
	for i, want := range map[int]BrokerError{
		1: {Code: "shard_unavailable", retry: RetryAfterPause, pause: 40 * time.Millisecond},
		2: {Code: "overloaded", Reason: "tenant_rate", retry: RetryAfterPause, pause: 250 * time.Millisecond},
		3: {Code: "shard_unavailable", retry: RetryAfterPause, pause: 40 * time.Millisecond},
	} {
		if !errors.As(results[i].Err, &e) || e.Broker == nil || *e.Broker != want {
			t.Errorf("record %d: got %#v", i, results[i].Err)
		}
	}

	// A cancel that comes with the answers changes none of them.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
	defer cancel()
	results, err = c.Stream("t", "n", "wide-cancelled").PublishKeyed(ctx, []KeyedRecord{{[]byte{1}, nil}, {[]byte{0}, nil}})
	if len(results) != 2 || !errors.Is(err, ErrShardUnavailable) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(results, err)
	}
	if err := results[1].Err; !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, context.DeadlineExceeded) {
		t.Error(err)
	}

	// No record has an outcome of its own.
	if results, err := c.Stream("t", "n", "missing").PublishKeyed(t.Context(), records); results != nil || !errors.Is(err, ErrNotFound) {
		t.Error(results, err)
	}
}

func TestPublishIf(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	s := c.Stream("t", "n", fresh("wide-if"))
	two := [][]byte{[]byte("a"), []byte("b")}
	for i, tc := range []struct {
		expected uint64
		opts     []ConditionalPublishOption
		offset   uint64
		written  bool
	}{
		{0, nil, 0, true},
		{0, nil, 2, false},
		{2, []ConditionalPublishOption{WithKey([]byte{3})}, 2, true}, // Shard 0 too.
		{2, []ConditionalPublishOption{WithKey([]byte{1})}, 0, false},
		{0, []ConditionalPublishOption{WithKey([]byte{1})}, 0, true},
		{0, []ConditionalPublishOption{WithShard(2)}, 0, true},
	} {
		offset, written, err := s.PublishIf(t.Context(), two, tc.expected, tc.opts...)
		if err != nil || offset != tc.offset || written != tc.written {
			t.Errorf("%d: got %d, %v, %v", i, offset, written, err)
		}
	}
}

func TestAPublishTakesOnlyTheOptionsItUses(t *testing.T) {
	publishes := map[string]reflect.Type{
		"one":         reflect.TypeFor[PublishOption](),
		"batch":       reflect.TypeFor[BatchPublishOption](),
		"headers":     reflect.TypeFor[HeadersPublishOption](),
		"keyed":       reflect.TypeFor[KeyedPublishOption](),
		"conditional": reflect.TypeFor[ConditionalPublishOption](),
		"producer":    reflect.TypeFor[ProducerPublishOption](),
	}
	for _, option := range []struct {
		result reflect.Type
		takes  []string
	}{
		{reflect.TypeOf(WithKey).Out(0), []string{"one", "batch", "conditional", "producer"}},
		{reflect.TypeOf(WithShard).Out(0), []string{"one", "batch", "conditional"}},
		{reflect.TypeOf(WithAck).Out(0), []string{"one", "batch", "headers", "keyed"}},
		{reflect.TypeOf(WithAtLeastOnce).Out(0), []string{"one", "keyed"}},
	} {
		for name, publish := range publishes {
			if got := option.result.Implements(publish); got != slices.Contains(option.takes, name) {
				t.Errorf("a publish of kind %q takes a %v: %v", name, option.result, got)
			}
		}
	}
}

// A setting left out must not turn a publish into one nobody answers.
func TestAnUnsetAckIsTheDefault(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	var unset Ack
	result, err := c.Stream("t", "n", "echo").Publish(t.Context(), nil, WithAck(unset))
	if _, ok := result.Offset(); err != nil || !ok {
		t.Fatal(result, err)
	}
	for ack, abi := range map[Ack]int32{unset: 1, AckNone: 0, AckPerMessage: 1, AckPerBatch: 2} {
		if got := (&publishOptions{ack: ack}).ackOr(AckPerMessage); got != abi {
			t.Errorf("Ack %d is %d in the library, want %d", ack, got, abi)
		}
	}
}

func TestPublishesThatMakeNoSenseAreRefused(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	other := connect(t)
	defer other.Close()
	p := openProducer(t, c)
	defer p.Close()
	s, batch := c.Stream("t", "n", "echo"), [][]byte{nil}
	ctx := t.Context()
	for name, err := range map[string]error{
		"at least once on a shard":   second(s.Publish(ctx, nil, WithAtLeastOnce(), WithShard(0))),
		"a shard and a key":          second(s.PublishBatch(ctx, batch, WithShard(0), WithKey(nil))),
		"no records with headers":    second(s.PublishBatchWithHeaders(ctx, nil)),
		"no keyed records":           second(s.PublishKeyed(ctx, nil)),
		"an empty conditional batch": third(s.PublishIf(ctx, nil, 0)),
		"an empty producer batch":    second(p.PublishBatch(ctx, s, nil)),
		"no batches":                 p.PublishBatches(ctx, s, nil),
		"an empty batch of several":  second(p.HandOffBatches(ctx, s, [][][]byte{batch, {}})),
		"another client's stream":    second(p.Publish(ctx, other.Stream("t", "n", "echo"), nil)),
		"a NUL in a producer stream": p.Abandon(ctx, c.Stream("t", "n", "a\x00b")),
	} {
		if !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func third[T, U any](_ T, _ U, err error) error { return err }

func openProducer(t *testing.T, c *Client) *Producer {
	t.Helper()
	p, err := c.OpenProducer(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestProducerSettlesABatchInDoubt(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	p := openProducer(t, c)
	defer p.Close()
	s := c.Stream("t", "n", "doubt")
	before := tailOf(t, s)
	if _, err := p.Publish(t.Context(), s, []byte("once"), WithKey([]byte("k"))); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatal(err)
	}
	// Another payload, or the same one under another key, is another batch.
	for _, err := range []error{
		second(p.Publish(t.Context(), s, []byte("other"), WithKey([]byte("k")))),
		second(p.Publish(t.Context(), s, []byte("once"))),
	} {
		if !errors.Is(err, ErrFailed) {
			t.Fatal(err)
		}
	}
	result, err := p.Publish(t.Context(), s, []byte("once"), WithKey([]byte("k")))
	if offset, ok := result.Offset(); err != nil || !ok || offset != before {
		t.Fatal(offset, ok, err)
	}
	if after := tailOf(t, s); after != before+1 {
		t.Fatalf("the shard grew from %d to %d", before, after)
	}
}

// tailOf is the next offset of a shard, asked with a condition that is not met.
func tailOf(t *testing.T, s *Stream) uint64 {
	t.Helper()
	offset, written, err := s.PublishIf(t.Context(), [][]byte{nil}, 1<<40)
	if err != nil || written {
		t.Fatal(offset, written, err)
	}
	return offset
}

// cancelSent starts a publish of one record, ends it once the producer has
// written the record, and returns its error.
func cancelSent(t *testing.T, s *Stream, publish func(context.Context) error) error {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	before, ended := tailOf(t, s), make(chan error, 1)
	go func() { ended <- publish(ctx) }()
	for tailOf(t, s) == before {
		select {
		case err := <-ended:
			t.Fatalf("the publish ended by itself: %v", err)
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	return <-ended
}

func TestAProducerGoesOnWithACancelledBatch(t *testing.T) {
	batch := [][]byte{[]byte("a")}
	for name, start := range map[string]func(context.Context, *Producer, *Stream) error{
		"publish":  func(ctx context.Context, p *Producer, s *Stream) error { return second(p.PublishBatch(ctx, s, batch)) },
		"hand off": func(ctx context.Context, p *Producer, s *Stream) error { return second(p.HandOffBatch(ctx, s, batch)) },
	} {
		t.Run(name, func(t *testing.T) {
			noLeaks(t)
			c := connect(t)
			defer c.Close()
			p := openProducer(t, c)
			defer p.Close()

			// Nothing is in doubt afterwards: another batch is taken, and the same one
			// again is a new one.
			s := c.Stream("t", "n", fresh("held"))
			err := cancelSent(t, s, func(ctx context.Context) error { return start(ctx, p, s) })
			if !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			for _, text := range []string{"b", "a"} {
				if _, err := p.Publish(t.Context(), s, []byte(text)); err != nil {
					t.Fatal(text, err)
				}
			}
			if got := payloads(t, s, 0, 3); !slices.Equal(got, []string{"a", "b", "a"}) {
				t.Errorf("the stream has %q", got)
			}

			// The producer settles a batch whose answer it lost too.
			s = c.Stream("t", "n", fresh("held-lost"))
			if err := cancelSent(t, s, func(ctx context.Context) error { return start(ctx, p, s) }); !errors.Is(err, ErrOutcomeUnknown) {
				t.Fatal(err)
			}
			if _, err := p.Publish(t.Context(), s, []byte("b")); !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "this one was not sent") {
				t.Fatal(err)
			}
			if _, err := p.Publish(t.Context(), s, []byte("b")); err != nil {
				t.Fatal(err)
			}
			if got := payloads(t, s, 0, 2); !slices.Equal(got, []string{"a", "b"}) || tailOf(t, s) != 2 {
				t.Errorf("the stream has %q", got)
			}
		})
	}
}

// The producer waits for a batch in doubt to be published again, so an error that
// says "canceled" of one would leave both sides waiting.
func TestADoubtIsNotReportedAsACancel(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	p := openProducer(t, c)
	defer p.Close()
	s := c.Stream("t", "n", "late-doubt")
	handed, err := p.HandOffBatch(t.Context(), s, [][]byte{nil})
	must(t, err)
	defer handed.Close()
	for name, call := range map[string]func(context.Context) error{
		"publish": func(ctx context.Context) error { return second(p.Publish(ctx, s, nil)) },
		"wait":    func(ctx context.Context) error { return second(handed.Wait(ctx)) },
	} {
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(5*time.Millisecond, cancel)
		err := call(ctx)
		if !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, context.Canceled) || errors.Is(err, ErrClosed) ||
			!strings.Contains(err.Error(), "no majority") {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestProducerNumbersAStreamAfreshAfterAbandon(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	p := openProducer(t, c)
	defer p.Close()
	s := c.Stream("t", "n", "doubt")
	own, err := p.ID()
	if err != nil || own == 0 {
		t.Fatal(own, err)
	}
	if id, err := p.StreamID(s); err != nil || id != own {
		t.Fatal(id, err)
	}
	if _, err := p.Publish(t.Context(), s, []byte("a")); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatal(err)
	}
	if err := p.Abandon(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	if id, err := p.StreamID(s); err != nil || id == own {
		t.Fatal(id, err)
	}
	if _, err := p.Publish(t.Context(), s, []byte("b")); err != nil {
		t.Fatal(err)
	}
	handed, err := p.HandOffAbandon(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handed.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestHandOffsAreSentInOrder(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	p := openProducer(t, c)
	defer p.Close()
	s := c.Stream("t", "n", fresh("handed"))
	reader := subscribeShard(t, s)
	defer reader.Close()
	c.Close() // The producer goes on without it.

	var want []string
	var pending []*Handed
	for i := range 20 {
		text := fmt.Sprint(i)
		handed, err := p.HandOffBatch(t.Context(), s, [][]byte{[]byte(text)})
		if err != nil {
			t.Fatal(err)
		}
		want, pending = append(want, text), append(pending, handed)
	}
	for i, handed := range pending {
		for range 2 { // The answer can be read again.
			result, err := handed.Wait(t.Context())
			if offset, ok := result.Offset(); err != nil || !ok || offset != uint64(i) {
				t.Fatal(i, offset, ok, err)
			}
		}
		handed.Close()
	}
	if err := p.PublishBatches(t.Context(), s, [][][]byte{{[]byte("x"), []byte("y")}, {[]byte("z")}}); err != nil {
		t.Fatal(err)
	}
	batches, err := p.HandOffBatches(t.Context(), s, [][][]byte{{[]byte("w")}})
	if err != nil {
		t.Fatal(err)
	}
	if result, err := batches.Wait(t.Context()); err != nil || result != (PublishResult{}) {
		t.Fatal(result, err)
	}
	for _, text := range append(want, "x", "y", "z", "w") {
		ev, err := reader.Next(t.Context())
		if err != nil || string(ev.Payload) != text {
			t.Fatal(ev, err)
		}
	}
}

func TestAHandedAnswerIsLostWithItsWait(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	p := openProducer(t, c)
	defer p.Close()
	handed, err := p.HandOffBatch(t.Context(), c.Stream("t", "n", "hang"), [][]byte{nil})
	if err != nil {
		t.Fatal(err)
	}
	// A context that is already over does not reach the library. The producer has
	// the batch all the same, so the error must not say that nothing was sent.
	over, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := handed.Wait(over); !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, context.Canceled) || errors.Is(err, ErrCanceled) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
	defer cancel()
	_, first := handed.Wait(ctx)
	if !errors.Is(first, ErrOutcomeUnknown) || !errors.Is(first, context.DeadlineExceeded) {
		t.Fatal(first)
	}
	if _, again := handed.Wait(t.Context()); again != first {
		t.Fatal(again)
	}

	// The library can drop a wait it took, and has no answer for the next.
	handed, err = p.HandOffBatch(t.Context(), c.Stream("t", "n", "dropped"), [][]byte{nil})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := handed.Wait(t.Context()); !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, ErrCanceled) {
			t.Fatal(err)
		}
	}

	// Closing ends a wait in progress.
	handed, err = p.HandOffBatch(t.Context(), c.Stream("t", "n", "hang"), [][]byte{nil})
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(time.Millisecond, func() { handed.Close() })
	if _, err := handed.Wait(t.Context()); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

// An answer that is already here does not depend on the context.
func TestAStoredAnswerOutlivesTheContext(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	p := openProducer(t, c)
	defer p.Close()
	over, cancel := context.WithCancel(t.Context())
	cancel()
	for _, stream := range []string{"echo", "dropped"} {
		handed, err := p.HandOffBatch(t.Context(), c.Stream("t", "n", stream), [][]byte{nil})
		if err != nil {
			t.Fatal(err)
		}
		want, wantErr := handed.Wait(t.Context())
		if (wantErr == nil) != (stream == "echo") {
			t.Fatal(stream, wantErr)
		}
		// Many times, since a wrong choice between the two would be random.
		for range 100 {
			if got, err := handed.Wait(over); got != want || err != wantErr {
				t.Fatalf("%s: got %v, %v after %v, %v", stream, got, err, want, wantErr)
			}
		}
	}
}

func TestShutdownStopsAProducer(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	p := openProducer(t, c)
	defer p.Close()
	s := c.Stream("t", "n", "echo")
	if err := p.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	for name, err := range map[string]error{
		"publish":  second(p.Publish(t.Context(), s, nil)),
		"hand off": second(p.HandOffBatch(t.Context(), s, [][]byte{nil})),
		"abandon":  p.Abandon(t.Context(), s),
		"id":       second(p.ID()),
		"shutdown": p.Shutdown(t.Context()),
	} {
		if !errors.Is(err, ErrClosed) || !errors.Is(err, ErrCanceled) || errors.Is(err, ErrSubscriptionEnded) ||
			!strings.Contains(err.Error(), "closed") {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestShutdownIsBoundedByItsContext(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	hang := c.Stream("t", "n", "hang")
	soon := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(t.Context(), 5*time.Millisecond)
	}
	cancelled := func() (context.Context, context.CancelFunc) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		time.AfterFunc(5*time.Millisecond, cancel)
		return ctx, cancel
	}
	ended := func(limit time.Duration) func() (context.Context, context.CancelFunc) {
		return func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithTimeout(t.Context(), limit)
			cancel()
			return ctx, cancel
		}
	}
	for name, tc := range map[string]struct {
		wait    func() (context.Context, context.CancelFunc)
		pending bool // A publish is in progress, as opposed to handed off.
		ends    error
		says    string
	}{
		// The words are the library's own: it kept the deadline, and stopped.
		"a deadline":                 {soon, false, context.DeadlineExceeded, "had not finished, so it was stopped"},
		"a deadline during a call":   {soon, true, context.DeadlineExceeded, "had calls pending, so it was stopped"},
		"a cancel":                   {cancelled, false, context.Canceled, ""},
		"a deadline that is over":    {ended(0), false, context.DeadlineExceeded, "so it was stopped"},
		"a context cancelled before": {ended(time.Hour), false, context.Canceled, ""},
	} {
		t.Run(name, func(t *testing.T) {
			p := openProducer(t, c)
			var calls sync.WaitGroup
			defer calls.Wait()
			defer p.Close()
			if tc.pending {
				before := libraryObjects()
				calls.Go(func() {
					if _, err := p.Publish(context.WithoutCancel(t.Context()), hang, nil); !errors.Is(err, ErrClosed) {
						t.Error(err)
					}
				})
				// Its token and the call. The end is for when before had a call on its way out.
				for end := time.Now().Add(time.Second); libraryObjects() < before+2 && time.Now().Before(end); {
					time.Sleep(time.Millisecond)
				}
			} else {
				handed, err := p.HandOffBatch(t.Context(), hang, [][]byte{nil})
				if err != nil {
					t.Fatal(err)
				}
				handed.Close()
			}
			ctx, cancel := tc.wait()
			defer cancel()
			err := p.Shutdown(ctx)
			if !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, tc.ends) || !strings.Contains(err.Error(), tc.says) {
				t.Error(err)
			}
			if _, err := p.ID(); !errors.Is(err, ErrClosed) {
				t.Error("the producer takes calls:", err)
			}
		})
	}
}

// However the end of the context and the call to the library fall together.
func TestShutdownAlwaysStopsTheProducer(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	// Windows sleeps for so long that the fake gets through few rounds there.
	for i, end := 0, time.Now().Add(5*time.Second); i < 2000 && time.Now().Before(end); i++ {
		p := openProducer(t, c)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		// It had nothing to send, but may not have been able to say so in time.
		err := p.Shutdown(ctx)
		if err != nil && (!errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, context.Canceled)) {
			t.Fatalf("round %d: got %v", i, err)
		}
		if _, open := p.ID(); !errors.Is(open, ErrClosed) {
			t.Fatalf("round %d: Shutdown returned %v and the producer still takes calls: %v", i, err, open)
		}
		p.Close()
	}
}

func TestProducerCallsDuringClose(t *testing.T) {
	noLeaks(t)
	for range 30 {
		c := connect(t)
		p := openProducer(t, c)
		echo, hang := c.Stream("t", "n", fresh("echo")), c.Stream("t", "n", "hang")
		var calls sync.WaitGroup
		for range 3 {
			for _, call := range []func() error{
				func() error { return second(p.Publish(t.Context(), echo, []byte("x"))) },
				func() error { return second(p.Publish(t.Context(), hang, []byte("x"))) },
				func() error { return p.PublishBatches(t.Context(), echo, [][][]byte{{nil}}) },
				func() error { return second(p.StreamID(echo)) },
				func() error {
					handed, err := p.HandOffBatch(t.Context(), echo, [][]byte{nil})
					if err != nil {
						return err
					}
					defer handed.Close()
					if rand.IntN(2) == 0 {
						_, err = handed.Wait(t.Context())
					}
					return err
				},
			} {
				calls.Go(func() {
					for {
						err := call()
						if err == nil {
							continue
						}
						if !errors.Is(err, ErrClosed) {
							t.Errorf("got %v", err)
						}
						return
					}
				})
			}
		}
		time.Sleep(time.Duration(rand.IntN(2000)) * time.Microsecond)
		calls.Go(func() { c.Close() })
		for range 2 {
			calls.Go(func() { p.Close() })
		}
		calls.Wait()
	}
}
