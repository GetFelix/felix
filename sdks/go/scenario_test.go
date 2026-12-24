//go:build !felixfake

package felix

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Scenarios of felix-conformance's catalogue that need nothing of the fixture
// but its brokers.

// connectWith opens a client with the fixture's token after change.
func (f *fixture) connectWith(t *testing.T, change func(*Config)) (*Client, *Stream) {
	t.Helper()
	cfg := Config{Addrs: f.Addrs, Tenant: f.Tenant, Token: f.Token, CAFile: f.CAFile, Publishers: true, Timestamps: true}
	change(&cfg)
	c, err := Connect(t.Context(), cfg)
	must(t, err)
	t.Cleanup(func() { c.Close() })
	return c, c.Stream(f.Tenant, f.Namespace, f.Stream)
}

// severalBrokers skips a test about a request that reaches the wrong broker.
func (f *fixture) severalBrokers(t *testing.T) {
	t.Helper()
	if len(f.Addrs) < 2 {
		t.Skip("the fixture has one broker")
	}
}

func seed(addrs ...string) func(*Config) { return func(cfg *Config) { cfg.Addrs = addrs } }

// shardTail is the shard's next offset.
func shardTail(t *testing.T, s *Stream, shard uint32) uint64 {
	t.Helper()
	tail, written, err := s.PublishIf(within(t), [][]byte{nil}, math.MaxInt64, WithShard(shard))
	if err != nil || written {
		t.Fatal(tail, written, err)
	}
	return tail
}

func TestFixtureOneSeed(t *testing.T) {
	scenario(t, "reconnect.discovers_brokers_from_one_seed")
	noLeaks(t)
	f := loadFixture(t)
	f.severalBrokers(t)
	c, _ := f.connectWith(t, seed(f.Addrs[0]))
	if known, err := c.Endpoints(within(t)); err != nil || len(known) < len(f.Addrs) {
		t.Errorf("from one of %d brokers the client learned %q, %v", len(f.Addrs), known, err)
	}
}

func TestFixtureEveryBrokerServesEveryShard(t *testing.T) {
	scenario(t,
		"redirect.follows_to_the_shard_owner",
		"redirect.is_not_reported_as_a_failure",
		"redirect.carries_the_start_offset_through_every_hop",
	)
	noLeaks(t)
	f := loadFixture(t)
	f.severalBrokers(t)
	_, stream := f.connect(t)
	run := rand.Text()
	var history []string
	for i := range 6 {
		history = append(history, fmt.Sprint(run, " ", i))
	}
	first := publish(t, stream, history[0])
	for _, payload := range history[1:] {
		publish(t, stream, payload)
	}

	// A shard has one owner, so the others have to send the client on.
	for _, addr := range f.Addrs {
		_, stream := f.connectWith(t, seed(addr))
		sub := subscribeShard(t, stream, StartAt(first))
		if start, ok := sub.StartOffset(); !ok || start != first {
			t.Errorf("through %s the subscription began at %d, not %d", addr, start, first)
		}
		for i, want := range history {
			if ev := next(t, sub); string(ev.Payload) != want || offsetOf(t, ev) != first+uint64(i) {
				t.Fatalf("through %s record %d is %q at %d", addr, i, ev.Payload, offsetOf(t, ev))
			}
		}
		live := run + " through " + addr
		publish(t, stream, live)
		if ev := next(t, sub); string(ev.Payload) != live {
			t.Fatalf("through %s: got %q", addr, ev.Payload)
		}
		history = append(history, live)
	}
}

func TestFixtureADeadBrokerIsPassedOver(t *testing.T) {
	scenario(t, "retry.transport_failures_are_retried_against_another_broker")
	noLeaks(t)
	f := loadFixture(t)
	_, stream := f.connectWith(t, func(cfg *Config) {
		cfg.Addrs = []string{"127.0.0.1:9", f.Addrs[0]} // Nobody answers on the first.
		cfg.Reconnect.Attempts = 1
		cfg.Tuning.ConnectTimeout = time.Second
	})
	publish(t, stream, "past the dead one")
}

func TestFixtureConcurrentCalls(t *testing.T) {
	scenario(t, "client.concurrent_calls")
	noLeaks(t)
	ctx := within(t)
	_, stream := loadFixture(t).connect(t)
	sub := subscribeShard(t, stream)
	run := rand.Text()
	const workers, each = 8, 10
	var mu sync.Mutex
	at := map[string]uint64{}
	var calls sync.WaitGroup
	for w := range workers {
		calls.Go(func() {
			for i := range each {
				payload := fmt.Sprint(run, " ", w, " ", i)
				result, err := stream.Publish(ctx, []byte(payload))
				offset, ok := result.Offset()
				if err != nil || !ok {
					t.Error(payload, ok, err)
					return
				}
				mu.Lock()
				at[payload] = offset
				mu.Unlock()
			}
		})
	}
	calls.Wait()
	if len(at) != workers*each {
		t.Fatalf("%d publishes succeeded", len(at))
	}
	for len(at) > 0 {
		ev := next(t, sub)
		payload := string(ev.Payload)
		if offset, ok := at[payload]; !ok || offset != offsetOf(t, ev) {
			t.Fatalf("%q arrived at %d: it was not published there, or came twice", payload, offsetOf(t, ev))
		}
		delete(at, payload)
	}
}

func TestFixtureAcks(t *testing.T) {
	scenario(t,
		"ack.none_does_not_wait_for_the_broker",
		"ack.default_commits_durable",
		"ack.at_least_once_may_duplicate_and_says_so",
		"retry.ambiguous_outcomes_are_not_silently_retried",
	)
	noLeaks(t)
	ctx := within(t)
	c, stream := loadFixture(t).connect(t)
	sub := subscribeShard(t, stream)
	run := rand.Text()

	// The offset comes with the acknowledgement, without asking for it.
	once := publish(t, stream, run+" once")
	if again, err := stream.Publish(ctx, []byte(run+" twice at most"), WithAtLeastOnce()); err != nil {
		t.Fatal(again, err)
	}
	last := publish(t, stream, run+" last")
	copies := 0
	for {
		ev := next(t, sub)
		if string(ev.Payload) == run+" once" {
			copies++
			if offsetOf(t, ev) != once {
				t.Errorf("acknowledged at %d, delivered at %d", once, offsetOf(t, ev))
			}
		}
		if offsetOf(t, ev) == last {
			break
		}
	}
	if copies != 1 {
		t.Errorf("a plain publish was written %d times", copies)
	}

	// Loose enough for a slow machine, and tight enough to catch a wait.
	began := time.Now()
	for i := range 20 {
		result, err := stream.Publish(ctx, fmt.Append(nil, run, i), WithAck(AckNone))
		if _, ok := result.Offset(); err != nil || ok {
			t.Fatal(result, err)
		}
	}
	if took := time.Since(began); took > 2*time.Second {
		t.Errorf("20 publishes without an acknowledgement took %v", took)
	}
	must(t, c.Flush(ctx))
}

func TestFixtureNamedShard(t *testing.T) {
	scenario(t,
		"explicit_shard.commit_lands_on_the_named_shard",
		"explicit_shard.out_of_range_is_refused",
		"sharded.reports_the_shard_count",
	)
	noLeaks(t)
	ctx, f := within(t), loadFixture(t)
	c, stream := f.connect(t)
	count, err := stream.Shards(ctx)
	if err != nil || count < 2 {
		t.Fatal(count, err)
	}
	// Not one shard, which a reader would take for the whole stream.
	missing := c.Stream(f.Tenant, f.Namespace, f.MissingStream)
	if n, err := missing.Shards(ctx); !errors.Is(err, ErrNotFound) {
		t.Errorf("a missing stream has %d shards, %v", n, err)
	}
	if _, err := missing.Subscribe(ctx); err == nil {
		t.Error("a missing stream was subscribed to")
	}

	last := count - 1
	key, event := rand.Text(), rand.Text()
	at, err := stream.Commit(ctx, EntityOnShard(last, nil), Commit{Event: []byte(event), Changes: []StateChange{PutState(key, []byte("v"))}})
	must(t, err)
	sub, err := stream.SubscribeShard(ctx, last, StartAt(at))
	must(t, err)
	defer sub.Close()
	if ev := next(t, sub); string(ev.Payload) != event || offsetOf(t, ev) != at {
		t.Errorf("shard %d has %q at %d", last, ev.Payload, at)
	}
	state, err := stream.State(ctx, EntityOnShard(last, nil), key)
	if version, ok := state.Version(); err != nil || string(state.Value) != "v" || !ok || version != at {
		t.Error(state, err)
	}

	// Not wrapped onto shard 0, or cut to the last one.
	before := []uint64{shardTail(t, stream, 0), shardTail(t, stream, last)}
	for name, err := range map[string]error{
		"publish": second(stream.PublishBatch(ctx, [][]byte{nil}, WithShard(count))),
		"commit":  second(stream.Commit(ctx, EntityOnShard(count, nil), Commit{})),
	} {
		var e *Error
		if !errors.As(err, &e) || e.Broker == nil || e.Broker.Code != "invalid_request" {
			t.Errorf("a %s to a shard past the last: got %v", name, err)
		}
	}
	if after := []uint64{shardTail(t, stream, 0), shardTail(t, stream, last)}; !slices.Equal(before, after) {
		t.Errorf("the refused writes moved the tails from %d to %d", before, after)
	}
}

// The other clients refuse a commit without an event, with two, or with a
// change to another stream. A Go Commit has one event, and its changes have no
// stream, so there is nothing to refuse.
func TestFixtureACommitIsOneEventOnOneStream(t *testing.T) {
	scenario(t,
		"commit.exactly_one_event",
		"commit.another_stream_is_refused",
	)
	noLeaks(t)
	ctx := within(t)
	_, stream := loadFixture(t).connect(t)

	var fields []string
	for _, field := range reflect.VisibleFields(reflect.TypeFor[Commit]()) {
		fields = append(fields, field.Name+" "+field.Type.String())
	}
	if want := []string{"Event []uint8", "Changes []felix.StateChange"}; !slices.Equal(fields, want) {
		t.Errorf("a commit is made of %q", fields)
	}
	for _, field := range reflect.VisibleFields(reflect.TypeFor[StateChange]()) {
		if field.IsExported() {
			t.Errorf("a change can be given a %s", field.Name)
		}
	}

	before := shardTail(t, stream, 0)
	at, err := stream.Commit(ctx, EntityOnShard(0, nil), Commit{Changes: []StateChange{PutState("a", nil), DeleteState("a")}})
	if err != nil || at != before {
		t.Fatal(at, err)
	}
	if after := shardTail(t, stream, 0); after != before+1 {
		t.Errorf("one commit moved the tail from %d to %d", before, after)
	}
	ev := next(t, subscribeShard(t, stream, StartAt(at)))
	if offsetOf(t, ev) != at || len(ev.Payload) != 0 {
		t.Errorf("the event is %q at %d", ev.Payload, offsetOf(t, ev))
	}
}

func TestFixturePages(t *testing.T) {
	scenario(t, "stream.read_returns_committed_pages")
	noLeaks(t)
	ctx := within(t)
	_, stream := loadFixture(t).connect(t)
	var want, got []string
	var batch [][]byte
	for i := range 10 {
		want = append(want, fmt.Sprint(rand.Text(), i))
		batch = append(batch, []byte(want[i]))
	}
	results, err := stream.PublishBatch(ctx, batch, WithShard(0))
	must(t, err)
	from, _ := results[0].Offset()
	end := from + uint64(len(want))
	publish(t, stream, "past the end")
	for from < end {
		page, err := stream.ReadShard(ctx, 0, from, WithMaxRecords(3), EndBefore(end))
		must(t, err)
		if len(page.Records) == 0 || len(page.Records) > 3 || page.Next <= from {
			t.Fatalf("from %d: %+v", from, page)
		}
		for _, r := range page.Records {
			got = append(got, string(r.Payload))
		}
		from = page.Next
	}
	if !slices.Equal(got, want) {
		t.Errorf("read %q, want %q", got, want)
	}
}

func TestFixtureOffsetForTime(t *testing.T) {
	scenario(t, "stream.offset_for_time_finds_the_first_record_at_or_after")
	noLeaks(t)
	ctx := within(t)
	_, stream := loadFixture(t).connect(t)
	oldest, ok := subscribeShard(t, stream, StartEarliest()).StartOffset()
	if !ok {
		t.Fatal("the stream has no oldest offset")
	}
	publish(t, stream, "before")
	time.Sleep(100 * time.Millisecond)
	between := time.Now() // The brokers run on this machine's clock.
	time.Sleep(100 * time.Millisecond)
	after := publish(t, stream, "after")
	for name, tc := range map[string]struct {
		at     time.Time
		offset uint64
		ok     bool
	}{
		"between two records": {between, after, true},
		"before all":          {time.Unix(1, 0), oldest, true},
		"in the future":       {time.Now().Add(time.Hour), 0, false},
	} {
		if offset, ok, err := stream.OffsetForTime(ctx, 0, tc.at); err != nil || offset != tc.offset || ok != tc.ok {
			t.Errorf("%s: got %d, %v, %v, want %d, %v", name, offset, ok, err, tc.offset, tc.ok)
		}
	}
}

func TestFixtureGroupOnEveryShard(t *testing.T) {
	scenario(t,
		"queue.group_stream_forms_cover_every_shard",
		"queue.group_nack_after_delays_redelivery",
	)
	noLeaks(t)
	ctx, f := within(t), loadFixture(t)
	_, stream := f.connect(t)
	count, err := stream.Shards(ctx)
	must(t, err)
	group, operator := f.makeGroup(t, "go-"+rand.Text())
	defer operator.Delete(ctx)
	place := func(name string, do func(context.Context, Start) ([]GroupPosition, error), start Start, moved bool) []GroupPosition {
		t.Helper()
		positions, err := do(ctx, start)
		if err != nil || len(positions) != int(count) {
			t.Fatalf("%s: %+v, %v", name, positions, err)
		}
		for shard, p := range positions {
			if p.Moved != moved {
				t.Errorf("%s, shard %d: %+v", name, shard, p)
			}
		}
		return positions
	}
	tails := place("creating it again", operator.Create, StartEarliest(), false)
	place("seeking the start", operator.Seek, StartEarliest(), true)
	place("seeking the end", operator.Seek, StartLatest(), true)
	infos, err := operator.Describe(ctx)
	if err != nil || len(infos) != int(count) {
		t.Fatal(infos, err)
	}
	for shard, info := range infos {
		if at, ok := info.Committed(); !ok || at < tails[shard].Offset {
			t.Errorf("shard %d is at %d, %v, and began at %d", shard, at, ok, tails[shard].Offset)
		}
	}

	// A delayed nack.
	publish(t, stream, "later", WithShard(0))
	poll := func(wait time.Duration) []GroupRecord {
		t.Helper()
		records, err := group.PollShard(ctx, 0, PollOptions{MaxRecords: 1, Wait: wait})
		must(t, err)
		return records
	}
	var held []GroupRecord
	for len(held) == 0 {
		held = poll(2 * time.Second)
	}
	const delay = 3 * time.Second
	began := time.Now()
	must(t, group.Nack(ctx, held[0], delay))
	if early := poll(500 * time.Millisecond); len(early) != 0 {
		t.Fatalf("delivered %v after a nack that asked for %v: %+v", time.Since(began), delay, early)
	}
	var again []GroupRecord
	for len(again) == 0 {
		again = poll(2 * time.Second)
	}
	if again[0].Offset != held[0].Offset || again[0].Attempts != held[0].Attempts+1 {
		t.Errorf("got %+v again as %+v", held[0], again[0])
	}
	must(t, group.Ack(ctx, again[0]))
}

func TestFixtureWatchThatFallsBehindSaysSo(t *testing.T) {
	scenario(t, "watch.lag_is_reported_rather_than_silent")
	noLeaks(t)
	ctx, f := within(t), loadFixture(t)
	c, _ := f.connect(t)
	cache, key := c.Cache(f.Tenant, f.Namespace, f.OneShardCache), "go-"+rand.Text()
	watch, err := cache.WatchPrefix(ctx, key)
	must(t, err)
	defer watch.Close()
	const puts = 200
	for i := range puts {
		must(t, cache.Put(ctx, fmt.Sprint(key, i), nil, time.Minute))
	}
	// Whether it falls behind is up to the broker. It gets every change, or the
	// error that says where to go on.
	for seen := range puts {
		change, err := watch.Next(ctx)
		var e *Error
		if errors.As(err, &e) && e.Code == ErrLagged {
			from, ok := e.ResumeFrom()
			if class, _ := e.Retry(); !ok || class != RetrySubscribe {
				t.Errorf("fell behind after %d changes, resume from %d, %v, %v", seen, from, ok, class)
			}
			return
		}
		must(t, err)
		if change.Key != fmt.Sprint(key, seen) {
			t.Fatalf("change %d is to %q", seen, change.Key)
		}
	}
}

// countingProvider counts the calls of a provider, and how many overlapped.
type countingProvider struct {
	calls, running, overlap atomic.Int32
	fetch                   func(context.Context) (string, error)
}

func (p *countingProvider) token(ctx context.Context) (string, error) {
	p.calls.Add(1)
	if now := p.running.Add(1); now > 1 {
		p.overlap.Store(now)
	}
	defer p.running.Add(-1)
	return p.fetch(ctx)
}

func (p *countingProvider) want(t *testing.T, calls int32) {
	t.Helper()
	if got := p.calls.Load(); got != calls || p.overlap.Load() != 0 {
		t.Errorf("the provider was called %d times, %d at once, want %d", got, p.overlap.Load(), calls)
	}
}

func (f *fixture) provider() *countingProvider {
	return &countingProvider{fetch: func(context.Context) (string, error) { return f.Token, nil }}
}

func TestFixtureTokenProvider(t *testing.T) {
	scenario(t,
		"token.lazy",
		"token.single_flight",
		"token.refused_retry_once",
		"token.failure_message",
	)
	noLeaks(t)
	ctx, f := within(t), loadFixture(t)
	oneBroker := f.Addrs[:1] // Each broker that refuses a token costs a fetch.

	// A token that is still good is not replaced.
	idle := f.provider()
	_, stream := f.connectWith(t, func(cfg *Config) { cfg.TokenProvider = idle.token })
	publish(t, stream, "a")
	subscribeShard(t, stream).Close()
	time.Sleep(300 * time.Millisecond)
	idle.want(t, 0)

	// Without one, calls that start together wait for the same fetch.
	slow := f.provider()
	slow.fetch = func(context.Context) (string, error) {
		time.Sleep(500 * time.Millisecond)
		return f.Token, nil
	}
	c, stream := f.connectWith(t, func(cfg *Config) { cfg.Token, cfg.TokenProvider = "", slow.token })
	var calls sync.WaitGroup
	for range 4 {
		calls.Go(func() {
			if _, err := stream.Publish(ctx, nil); err != nil {
				t.Error(err)
			}
		})
	}
	calls.Go(func() {
		if _, _, err := c.Cache(f.Tenant, f.Namespace, f.Cache).Get(ctx, "go-single-flight"); err != nil {
			t.Error(err)
		}
	})
	calls.Wait()
	slow.want(t, 1)

	refused := f.provider()
	_, stream = f.connectWith(t, func(cfg *Config) {
		cfg.Addrs, cfg.Token, cfg.TokenProvider = oneBroker, "not-a-token", refused.token
	})
	publish(t, stream, "a")
	refused.want(t, 1)

	const says = "the vault said: compte été suspendu (7)"
	for held, fetch := range map[string]func(context.Context) (string, error){
		"":            func(context.Context) (string, error) { return "", errors.New(says) },
		"not-a-token": func(context.Context) (string, error) { return "not-a-token", nil },
	} {
		p := &countingProvider{fetch: fetch}
		_, err := Connect(ctx, Config{Addrs: oneBroker, Tenant: f.Tenant, Token: held, CAFile: f.CAFile, TokenProvider: p.token})
		if !errors.Is(err, ErrAuth) || held == "" && !strings.Contains(err.Error(), says) {
			t.Errorf("with the token %q: got %v", held, err)
		}
		p.want(t, 1)
	}
}

func TestFixtureClientCertificate(t *testing.T) {
	noLeaks(t)
	f := loadFixture(t)
	if f.MutualTLSAddr == "" {
		t.Skip("the fixture has no broker that asks for a certificate")
	}
	connect := func(cert, key string) error {
		c, err := Connect(within(t), Config{
			Addrs: []string{f.MutualTLSAddr}, Tenant: f.Tenant, Token: "token", CAFile: f.CAFile,
			ClientCertFile: cert, ClientKeyFile: key, Reconnect: ReconnectConfig{Attempts: 1},
		})
		if err == nil {
			c.Close()
		}
		return err
	}
	must(t, connect(f.ClientCertFile, f.ClientKeyFile))
	if err := connect("", ""); err == nil {
		t.Error("the broker took a client without a certificate")
	}
	for name, err := range map[string]error{
		"a missing file":     connect("no-such-client.pem", f.ClientKeyFile),
		"not a key":          connect(f.ClientCertFile, f.ClientCertFile),
		"a key and no other": connect("", f.ClientKeyFile),
	} {
		if !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}
