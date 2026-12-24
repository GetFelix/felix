//go:build felixfake

package felix

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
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
	results, err := s.PublishKeyed(t.Context(), records, AtLeastOnce(), WithAck(AckPerMessage))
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
		opts     []PublishOption
		offset   uint64
		written  bool
	}{
		{0, nil, 0, true},
		{0, nil, 2, false},
		{2, []PublishOption{WithKey([]byte{3})}, 2, true}, // Shard 0 too.
		{2, []PublishOption{WithKey([]byte{1})}, 0, false},
		{0, []PublishOption{WithKey([]byte{1})}, 0, true},
		{0, []PublishOption{WithShard(2)}, 0, true},
	} {
		offset, written, err := s.PublishIf(t.Context(), two, tc.expected, tc.opts...)
		if err != nil || offset != tc.offset || written != tc.written {
			t.Errorf("%d: got %d, %v, %v", i, offset, written, err)
		}
	}
}

func TestPublishOptionsThatWouldBeIgnoredAreRefused(t *testing.T) {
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
		"at least once in a batch":   second(s.PublishBatch(ctx, batch, AtLeastOnce())),
		"at least once on a shard":   second(s.Publish(ctx, nil, AtLeastOnce(), WithShard(0))),
		"a key with headers":         second(s.PublishWithHeaders(ctx, Record{}, WithKey(nil))),
		"a shard with headers":       second(s.PublishBatchWithHeaders(ctx, []Record{{}}, WithShard(0))),
		"no records with headers":    second(s.PublishBatchWithHeaders(ctx, nil)),
		"a key for keyed records":    second(s.PublishKeyed(ctx, []KeyedRecord{{}}, WithKey(nil))),
		"no keyed records":           second(s.PublishKeyed(ctx, nil)),
		"an ack for a conditional":   third(s.PublishIf(ctx, batch, 0, WithAck(AckNone))),
		"an empty conditional batch": third(s.PublishIf(ctx, nil, 0)),
		"a shard for a producer":     second(p.Publish(ctx, s, nil, WithShard(0))),
		"an ack for a hand-off":      second(p.HandOffBatch(ctx, s, batch, WithAck(AckNone))),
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

func second[T any](_ T, err error) error        { return err }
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
	tail := func() uint64 {
		offset, _, err := s.PublishIf(t.Context(), [][]byte{nil}, 1<<40)
		if err != nil {
			t.Fatal(err)
		}
		return offset
	}

	before := tail()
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
	if after := tail(); after != before+1 {
		t.Fatalf("the shard grew from %d to %d", before, after)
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
	// A context that is already over does not reach the library.
	over, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := handed.Wait(over); !errors.Is(err, ErrCanceled) || !errors.Is(err, context.Canceled) {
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
