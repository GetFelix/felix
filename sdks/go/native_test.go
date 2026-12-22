//go:build !felixfake

package felix

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// These run against the real library. Those that call loadFixture also need a
// broker from `felix-cluster client-fixture`; they are skipped without one.

func libraryObjects() int { return 0 }

func TestConnectFailures(t *testing.T) {
	noLeaks(t)
	notPEM := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(notPEM, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	quick := ReconnectConfig{Attempts: 1}
	// Nothing answers on this port, so only a timeout ends an attempt.
	nobody := Tuning{ConnectTimeout: 200 * time.Millisecond}
	for name, tc := range map[string]struct {
		cfg  Config
		want Code
	}{
		"a CA file that is not PEM": {Config{Addrs: []string{"127.0.0.1:9"}, CAFile: notPEM}, ErrInvalidArgument},
		"a certificate and no key":  {Config{Addrs: []string{"127.0.0.1:9"}, ClientCertFile: notPEM}, ErrInvalidArgument},
		"an address with no port":   {Config{Addrs: []string{"127.0.0.1"}}, ErrInvalidArgument},
		"nobody there":              {Config{Addrs: []string{"127.0.0.1:9"}, Reconnect: quick, Tuning: nobody}, ErrConnection},
		"a name with no address":    {Config{Addrs: []string{"no-such-host.invalid:9"}, Reconnect: quick}, ErrConnection},
	} {
		tc.cfg.Tenant, tc.cfg.Token = "t", "k"
		_, err := Connect(t.Context(), tc.cfg)
		var e *Error
		if !errors.As(err, &e) || e.Code != tc.want || e.Message == "" {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestContextEndsAConnect(t *testing.T) {
	noLeaks(t)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	began := time.Now()
	_, err := Connect(ctx, Config{Addrs: []string{"127.0.0.1:9"}, Tenant: "t", Token: "k"})
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrCanceled) {
		t.Error(err)
	}
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("the connect outlived its context by %v", took)
	}
}

type fixture struct {
	Addrs             []string `json:"addrs"`
	Tenant            string   `json:"tenant_id"`
	Namespace         string   `json:"namespace"`
	Token             string   `json:"token"`
	CAFile            string   `json:"ca_file"`
	Stream            string   `json:"durable_stream"`
	MissingStream     string   `json:"missing_stream"`
	UnauthorizedToken string   `json:"unauthorized_token"`
}

func loadFixture(t *testing.T) *fixture {
	t.Helper()
	path := os.Getenv("FELIX_FIXTURE")
	if path == "" {
		t.Skip("FELIX_FIXTURE is not set; it names the fixture.json of `felix-cluster client-fixture`")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	f := new(fixture)
	if err := json.Unmarshal(data, f); err != nil {
		t.Fatal(err)
	}
	return f
}

// connect opens a client with the fixture's token and the stream under test.
func (f *fixture) connect(t *testing.T) (*Client, *Stream) {
	t.Helper()
	c, err := Connect(t.Context(), Config{
		Addrs: f.Addrs, Tenant: f.Tenant, Token: f.Token, CAFile: f.CAFile,
		Publishers: true, Timestamps: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c, c.Stream(f.Tenant, f.Namespace, f.Stream)
}

func subscribeShard(t *testing.T, s *Stream, opts ...ShardSubscribeOption) *ShardSubscription {
	t.Helper()
	sub, err := s.SubscribeShard(t.Context(), 0, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sub.Close() })
	return sub
}

func publish(t *testing.T, s *Stream, payload string, opts ...PublishOption) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	result, err := s.Publish(ctx, []byte(payload), opts...)
	if err != nil {
		t.Fatal(err)
	}
	offset, ok := result.Offset()
	if !ok {
		t.Fatal("a durable stream reported no offset")
	}
	return offset
}

func offsetOf(t *testing.T, ev *Event) uint64 {
	t.Helper()
	offset, ok := ev.Offset()
	if !ok {
		t.Fatal("an event of a durable stream has no offset")
	}
	return offset
}

func next(t *testing.T, sub interface {
	Next(context.Context) (*Event, error)
}) *Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ev, err := sub.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func TestFixtureRoundTrip(t *testing.T) {
	noLeaks(t)
	_, stream := loadFixture(t).connect(t)
	sub := subscribeShard(t, stream)
	run := rand.Text()

	first := publish(t, stream, run+"\x00\xff")
	batch, err := stream.PublishBatch(t.Context(), [][]byte{[]byte("a"), {}, []byte(run)})
	if err != nil || len(batch) != 3 {
		t.Fatal(batch, err)
	}
	last := publish(t, stream, "named shard", WithShard(0))

	for i, want := range []string{run + "\x00\xff", "a", "", run, "named shard"} {
		ev := next(t, sub)
		if at := offsetOf(t, ev); string(ev.Payload) != want || at != first+uint64(i) {
			t.Fatalf("event %d: got %q at %d, want %q at %d", i, ev.Payload, at, want, first+uint64(i))
		}
		if since := time.Since(ev.Timestamp).Abs(); since > time.Hour {
			t.Errorf("event %d: timestamp %v", i, ev.Timestamp)
		}
	}
	if last != first+4 {
		t.Errorf("offsets %d to %d", first, last)
	}
	if stats, err := sub.Stats(); err != nil || stats.Moves != 0 {
		t.Error(stats, err)
	}
}

func TestFixtureResumeAndRange(t *testing.T) {
	noLeaks(t)
	_, stream := loadFixture(t).connect(t)
	first := publish(t, stream, "r0")
	for i := 1; i < 5; i++ {
		publish(t, stream, fmt.Sprintf("r%d", i))
	}

	if ev := next(t, subscribeShard(t, stream, StartAt(first+2))); offsetOf(t, ev) != first+2 || string(ev.Payload) != "r2" {
		t.Errorf("resumed at %d with %q", offsetOf(t, ev), ev.Payload)
	}
	if start, ok := subscribeShard(t, stream, StartEarliest()).StartOffset(); !ok || start > first {
		t.Errorf("earliest is %d, %v", start, ok)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var got string
	for ev, err := range subscribeShard(t, stream, StartAt(first+1), EndBefore(first+4)).Events(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		got += string(ev.Payload)
	}
	if got != "r1r2r3" {
		t.Errorf("the range delivered %q", got)
	}
}

func TestFixtureTypedErrors(t *testing.T) {
	noLeaks(t)
	f := loadFixture(t)
	c, stream := f.connect(t)

	_, err := c.Stream(f.Tenant, f.Namespace, f.MissingStream).Publish(t.Context(), []byte("x"))
	if !errors.Is(err, ErrNotFound) && !errors.Is(err, ErrShardUnavailable) {
		t.Errorf("a missing stream: got %v", err)
	}

	_, err = stream.SubscribeShard(t.Context(), 0, StartAt(1<<40))
	var e *Error
	if !errors.As(err, &e) || e.Code != ErrCursor || e.Cursor == nil || !e.Cursor.InFuture || e.Cursor.Requested != 1<<40 {
		t.Errorf("an offset past the end: got %v", err)
	}

	denied, err := Connect(t.Context(), Config{Addrs: f.Addrs, Tenant: f.Tenant, Token: f.UnauthorizedToken, CAFile: f.CAFile})
	if err != nil {
		t.Fatal(err)
	}
	defer denied.Close()
	_, err = denied.Stream(f.Tenant, f.Namespace, f.Stream).Publish(t.Context(), []byte("x"))
	if !errors.As(err, &e) || e.Code != ErrAuth || e.Broker == nil || e.Broker.Code == "" {
		t.Fatalf("an unauthorized token: got %v", err)
	}
	if class, _ := e.Retry(); class != RetryFatal {
		t.Errorf("an unauthorized token: retry %v", class)
	}
}

func TestFixtureCancelAndClose(t *testing.T) {
	noLeaks(t)
	c, stream := loadFixture(t).connect(t)
	sub := subscribeShard(t, stream)

	for range 20 {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Millisecond)
		_, err := sub.Next(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	}
	offset := publish(t, stream, "after")
	if got := offsetOf(t, next(t, sub)); got != offset {
		t.Fatalf("got %d, want %d", got, offset)
	}

	// A subscription outlives its client, and closing it ends a pending read.
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Publish(t.Context(), nil); !errors.Is(err, ErrClosed) {
		t.Errorf("publish on a closed client: got %v", err)
	}
	read := make(chan error)
	go func() {
		_, err := sub.Next(t.Context())
		read <- err
	}()
	time.Sleep(20 * time.Millisecond)
	sub.Close()
	sub.Close()
	select {
	case err := <-read:
		if !errors.Is(err, ErrClosed) {
			t.Errorf("a read on a closed subscription: got %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Error("closing the subscription did not end the read")
	}
}

func TestFixtureFlush(t *testing.T) {
	noLeaks(t)
	f := loadFixture(t)
	_, stream := f.connect(t)
	sub := subscribeShard(t, stream)

	c, writer := f.connect(t)
	const count = 50
	for i := range count {
		if _, err := writer.Publish(t.Context(), []byte{byte(i)}, WithAck(AckNone)); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Publish(t.Context(), nil); err == nil {
		t.Error("a flushed client still publishes")
	}
	c.Close()
	for i := range count {
		if ev := next(t, sub); string(ev.Payload) != string([]byte{byte(i)}) {
			t.Fatalf("record %d is %q", i, ev.Payload)
		}
	}
}

func TestFixtureSubscribeReadsEveryShard(t *testing.T) {
	noLeaks(t)
	_, stream := loadFixture(t).connect(t)
	run := rand.Text()
	send := func(from, to int) {
		t.Helper()
		for i := from; i < to; i++ {
			publish(t, stream, fmt.Sprint(run, i), WithKey(fmt.Append(nil, "key-", i)))
		}
	}
	// read returns the events of this run, by payload, and the shards they were on.
	read := func(sub *Subscription, count int) (payloads []string, shards map[uint32]bool) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		shards = map[uint32]bool{}
		for ev, err := range sub.Events(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			if text, ok := strings.CutPrefix(string(ev.Payload), run); ok {
				payloads, shards[ev.Shard] = append(payloads, text), true
			}
			if len(payloads) == count {
				break
			}
		}
		slices.Sort(payloads)
		return payloads, shards
	}

	sub, err := stream.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	send(0, 8)
	got, shards := read(sub, 8)
	if want := []string{"0", "1", "2", "3", "4", "5", "6", "7"}; !slices.Equal(got, want) || len(shards) < 2 || sub.Shards() < 2 {
		t.Fatalf("got %v from shards %v of %d", got, shards, sub.Shards())
	}
	sub.Close()

	send(8, 10)
	resumed, err := stream.Subscribe(t.Context(), ResumeAfter(sub.Positions()), StartEarliest())
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	if got, _ := read(resumed, 2); !slices.Equal(got, []string{"8", "9"}) {
		t.Fatalf("resumed with %v", got)
	}
}
