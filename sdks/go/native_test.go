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

func TestAProviderWithNoBroker(t *testing.T) {
	noLeaks(t)
	for says, provider := range map[string]TokenProvider{
		"":                    func(context.Context) (string, error) { return "not.a.token", nil },
		"the vault is sealed": func(context.Context) (string, error) { return "", errors.New("the vault is sealed") },
	} {
		_, err := Connect(t.Context(), Config{
			Addrs: []string{"127.0.0.1:9"}, Tenant: "t", TokenProvider: provider,
			Reconnect: ReconnectConfig{Attempts: 1}, Tuning: Tuning{ConnectTimeout: 200 * time.Millisecond},
		})
		t.Log(err)
		if err == nil || !strings.Contains(err.Error(), says) {
			t.Errorf("got %v, want %q", err, says)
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
	GroupToken        string   `json:"group_operator_token"`
	Cache             string   `json:"cache"`
	InspectorToken    string   `json:"inspector_token"`
	TrimStream        string   `json:"trim_stream"`
	TrimmerToken      string   `json:"trimmer_token"`
	LeaseCache        string   `json:"lease_cache"`
	LeaseNodeToken    string   `json:"lease_node_token"`
	LeaseKeys         []string `json:"lease_keys"`
	OneShardCache     string   `json:"single_shard_cache"`
	MutualTLSAddr     string   `json:"mtls_addr"`
	ClientCertFile    string   `json:"client_cert_file"`
	ClientKeyFile     string   `json:"client_key_file"`

	// For fault_test.go.
	ControlURL    string      `json:"control_url"`
	LinkAddr      string      `json:"link_addr"`
	LinkStream    string      `json:"link_stream"`
	MovableStream string      `json:"movable_stream"`
	QuorumStream  string      `json:"quorum_stream"`
	OldBrokers    []string    `json:"no_commit_addrs"`
	Faults        []linkFault `json:"faults"`
}

func loadFixture(t *testing.T) *fixture {
	t.Helper()
	path := os.Getenv("FELIX_FIXTURE")
	if path == "" {
		t.Skip("FELIX_FIXTURE is not set; it names the fixture.json of `felix-cluster client-fixture`")
	}
	f, err := readFixture(path)
	must(t, err)
	return f
}

func readFixture(path string) (*fixture, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	f := new(fixture)
	return f, json.Unmarshal(data, f)
}

// connect opens a client with the fixture's token and the stream under test.
func (f *fixture) connect(t *testing.T) (*Client, *Stream) {
	t.Helper()
	return f.connectAs(t, f.Token)
}

func (f *fixture) connectAs(t *testing.T, token string) (*Client, *Stream) {
	t.Helper()
	c, err := Connect(t.Context(), Config{
		Addrs: f.Addrs, Tenant: f.Tenant, Token: token, CAFile: f.CAFile,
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
	scenario(t,
		"pubsub.roundtrip",
		"pubsub.order",
		"pubsub.offsets_are_contiguous",
		"ack.per_message_means_the_broker_accepted_it",
		"ack.carries_the_offset",
	)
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

func TestFixtureTuning(t *testing.T) {
	noLeaks(t)
	f := loadFixture(t)
	c, err := Connect(t.Context(), Config{
		Addrs: f.Addrs, Tenant: f.Tenant, Token: f.Token, CAFile: f.CAFile,
		Tuning: Tuning{
			AckOnCommit: true, QueuePolicy: QueueBlock, ClientQueueCapacity: 64, BrokerQueueCapacity: 8,
			PublishSharding: ShardingRoundRobin, PublishConnPool: 2, PublishStreamsPerConn: 2, PublishQueueDepth: 32,
			NoPublishShardStreams: true, PublishInflightBytes: 2 << 20,
			CacheConnPool: 2, CacheStreamsPerConn: 2, EventConnPool: 2, EventRouterMaxPending: 4096,
			ClusterConnPool: 4, ClusterStreamsPerConn: 512, MaxFrameBytes: 8 << 20,
			EventConnRecvWindow: 64 << 20, EventStreamRecvWindow: 16 << 20, EventSendWindow: 64 << 20,
			CacheConnRecvWindow: 64 << 20, CacheStreamRecvWindow: 16 << 20, CacheSendWindow: 64 << 20,
			ConnectTimeout: 8 * time.Second, FinishTimeout: 30 * time.Second,
		},
	})
	must(t, err)
	defer c.Close()
	stream := c.Stream(f.Tenant, f.Namespace, f.Stream)
	sub := subscribeShard(t, stream)
	run := rand.Text()
	at := publish(t, stream, run)
	if ev := next(t, sub); string(ev.Payload) != run || offsetOf(t, ev) != at {
		t.Errorf("got %q, want %q at %d", ev.Payload, run, at)
	}
	if stats, err := sub.Stats(); err != nil || stats != (SubscriptionStats{BrokerQueueCapacity: 8}) {
		t.Errorf("%+v, %v", stats, err)
	}

	_, plain := f.connect(t)
	if stats, err := subscribeShard(t, plain).Stats(); err != nil || stats.BrokerQueueCapacity != 0 {
		t.Errorf("nothing was asked for: %+v, %v", stats, err)
	}
}

func TestFixtureResumeAndRange(t *testing.T) {
	scenario(t,
		"pubsub.resume_from_offset",
		"pubsub.start_earliest",
		"pubsub.range_ends_at_its_end",
	)
	noLeaks(t)
	_, stream := loadFixture(t).connect(t)
	first := publish(t, stream, "r0")
	for i := 1; i < 5; i++ {
		publish(t, stream, fmt.Sprintf("r%d", i))
	}

	if ev := next(t, subscribeShard(t, stream, StartAt(first+2))); offsetOf(t, ev) != first+2 || string(ev.Payload) != "r2" {
		t.Errorf("resumed at %d with %q", offsetOf(t, ev), ev.Payload)
	}
	// The log's first offsets can hold no record.
	oldest := subscribeShard(t, stream, StartEarliest())
	if start, ok := oldest.StartOffset(); !ok || start > first {
		t.Errorf("earliest is %d, %v", start, ok)
	} else if at := offsetOf(t, next(t, oldest)); at < start || at > first {
		t.Errorf("earliest is %d, and its first record is at %d", start, at)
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

	// A range past the tail, which later publishes fill, and an empty one.
	tail := first + 5
	ahead := subscribeShard(t, stream, StartAt(tail), EndBefore(tail+2))
	for i := 5; i < 8; i++ {
		publish(t, stream, fmt.Sprintf("r%d", i))
	}
	for want, sub := range map[string]*ShardSubscription{
		"r5r6": ahead,
		"":     subscribeShard(t, stream, StartAt(tail), EndBefore(tail)),
	} {
		var got string
		var e *Error
		for {
			ev, err := sub.Next(ctx)
			if errors.As(err, &e) && e.EndReason == EndedAtEnd {
				break
			}
			must(t, err)
			got += string(ev.Payload)
		}
		if got != want {
			t.Errorf("the range delivered %q, want %q", got, want)
		}
	}
}

func TestFixtureTypedErrors(t *testing.T) {
	scenario(t,
		"error.unknown_stream_is_typed",
		"error.unauthorized_is_typed",
		"retry.terminal_failures_are_not_retried",
	)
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
	began := time.Now()
	_, err = denied.Stream(f.Tenant, f.Namespace, f.Stream).Publish(t.Context(), []byte("x"))
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("the refusal took %v, so it was retried", took)
	}
	if !errors.As(err, &e) || e.Code != ErrAuth || e.Broker == nil || e.Broker.Code == "" {
		t.Fatalf("an unauthorized token: got %v", err)
	}
	if class, _ := e.Retry(); class != RetryFatal {
		t.Errorf("an unauthorized token: retry %v", class)
	}
}

func TestFixtureCancelAndClose(t *testing.T) {
	scenario(t,
		"client.close_is_idempotent",
		"client.subscription_ends_cleanly",
	)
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
	for range 2 {
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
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
	if err := c.FinishPublishing(t.Context()); err != nil {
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
	scenario(t,
		"sharded.delivers_every_shard",
		"sharded.resumes_per_shard",
	)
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
	resumed, err := stream.Subscribe(t.Context(), ResumeFrom(sub.Positions()), StartLatest())
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	if got, _ := read(resumed, 2); !slices.Equal(got, []string{"8", "9"}) {
		t.Fatalf("resumed with %v", got)
	}
}

// within bounds a fixture test, which must not hang on a record that never comes.
func within(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// makeGroup creates a group at the tail and deletes it with the test.
func (f *fixture) makeGroup(t *testing.T, name string) (member, operator *Group) {
	t.Helper()
	_, stream := f.connect(t)
	_, managed := f.connectAs(t, f.GroupToken)
	operator = managed.Group(name)
	positions, err := operator.Create(within(t), StartLatest())
	must(t, err)
	for shard, p := range positions {
		if !p.Moved {
			t.Errorf("shard %d already had the group", shard)
		}
	}
	return stream.Group(name), operator
}

func TestFixtureGroup(t *testing.T) {
	scenario(t,
		"queue.poll_returns_claimed_records",
		"queue.acknowledged_records_are_not_redelivered",
		"queue.unacknowledged_records_are_redelivered",
		"queue.dead_letters_are_listable_and_redrivable",
		"queue.group_create_starts_at_the_chosen_position",
		"queue.group_seek_replays_from_the_new_position",
		"queue.group_describe_and_delete",
		"queue.group_extend_keeps_a_claim",
		"queue.group_dead_letter_gives_up_a_record",
	)
	noLeaks(t)
	ctx, f := within(t), loadFixture(t)
	_, stream := f.connect(t)
	publish(t, stream, "before the group", WithShard(0))
	group, operator := f.makeGroup(t, "go-"+rand.Text())
	none := func() {
		t.Helper()
		if records, err := group.PollShard(ctx, 0, PollOptions{MaxRecords: 1, Wait: 200 * time.Millisecond}); err != nil || len(records) != 0 {
			t.Fatal(records, err)
		}
	}
	none()
	if again, err := operator.Create(ctx, StartEarliest()); err != nil || again[0].Moved {
		t.Fatal(again, err)
	}
	if _, err := group.Create(ctx, StartLatest()); !errors.Is(err, ErrAuth) {
		t.Errorf("creating without the permission: got %v", err)
	}
	first := publish(t, stream, "a", WithShard(0))
	for _, payload := range []string{"b", "c"} {
		publish(t, stream, payload, WithShard(0))
	}
	poll := func(count int) (got []GroupRecord) {
		t.Helper()
		for len(got) < count {
			records, err := group.PollShard(ctx, 0, PollOptions{MaxRecords: uint32(count - len(got)), Wait: 2 * time.Second})
			must(t, err)
			got = append(got, records...)
		}
		return got
	}
	got := poll(3)
	for i, r := range got {
		if string(r.Payload) != string("abc"[i]) || r.Offset != first+uint64(i) || r.Attempts != 1 {
			t.Fatalf("record %d: %+v", i, r)
		}
	}

	must(t, group.Nack(ctx, got[0], 0))
	again := poll(1)[0]
	if again.Offset != first || again.Attempts != 2 {
		t.Fatalf("%+v", again)
	}
	if held, err := group.Extend(ctx, again, 30*time.Second); err != nil || held <= 0 {
		t.Fatal(held, err)
	}
	must(t, group.Ack(ctx, again))
	must(t, group.Ack(ctx, got[1]))

	must(t, group.DeadLetter(ctx, got[2]))
	if dead, err := group.DeadLetters(ctx, 0); err != nil || !slices.Equal(dead, []uint64{first + 2}) {
		t.Fatal(dead, err)
	}
	none()
	if infos, err := group.Describe(ctx); err != nil || infos[0].DeadLetters != 1 || len(infos) < 2 {
		t.Fatal(infos, err)
	}
	must(t, operator.Redrive(ctx, 0, first+2))
	redriven := poll(1)[0]
	must(t, group.DeadLetter(ctx, redriven))
	must(t, operator.Discard(ctx, 0, first+2))
	if dead, err := group.DeadLetters(ctx, 0); err != nil || len(dead) != 0 {
		t.Fatal(dead, err)
	}

	if position, err := operator.SeekShard(ctx, 0, StartAt(first)); err != nil || position.Offset != first {
		t.Fatal(position, err)
	}
	info, err := group.DescribeShard(ctx, 0)
	if at, ok := info.Committed(); err != nil || !ok || at != first {
		t.Fatal(info, err)
	}
	for _, want := range []bool{true, false} {
		if existed, err := operator.DeleteShard(ctx, 1); err != nil || existed != want {
			t.Fatal(existed, err)
		}
	}
	if replayed := poll(1)[0]; string(replayed.Payload) != "a" {
		t.Fatalf("%+v", replayed)
	}
	for _, want := range []bool{true, false} {
		if existed, err := operator.Delete(ctx); err != nil || existed != want {
			t.Fatal(existed, err)
		}
	}
	info, err = group.DescribeShard(ctx, 0)
	if at, ok := info.Committed(); err != nil || ok || info.InFlight != 0 {
		t.Fatal(at, info, err)
	}
}

func TestFixtureGroupReader(t *testing.T) {
	noLeaks(t)
	ctx, f := within(t), loadFixture(t)
	group, operator := f.makeGroup(t, "go-"+rand.Text())
	defer operator.Delete(ctx)
	reader, err := group.Open(ctx)
	must(t, err)
	defer reader.Close()
	if reader.Shards() < 2 {
		t.Fatal(reader.Shards())
	}
	_, stream := f.connect(t)
	for shard := range reader.Shards() {
		publish(t, stream, fmt.Sprint(shard), WithShard(shard))
	}
	seen := map[uint32]bool{}
	for len(seen) < int(reader.Shards()) {
		records, err := reader.Poll(ctx, 10)
		must(t, err)
		for _, r := range records {
			if string(r.Payload) != fmt.Sprint(r.Shard) || seen[r.Shard] {
				t.Errorf("%+v", r)
			}
			seen[r.Shard] = true
			must(t, group.Ack(ctx, r))
		}
		if len(records) == 0 {
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func TestFixtureCommit(t *testing.T) {
	scenario(t,
		"commit.returns_the_offset",
		"commit.state_get_returns_the_version",
		"commit.expected_offset_refuses_a_stale_write",
	)
	noLeaks(t)
	ctx := within(t)
	_, stream := loadFixture(t).connect(t)
	entity, status := EntityKey([]byte(rand.Text())), rand.Text()
	event := []byte(rand.Text())
	sub, err := stream.Subscribe(ctx)
	must(t, err)
	defer sub.Close()

	at, err := stream.Commit(ctx, entity, Commit{Event: event, Changes: []StateChange{PutState(status, []byte("new"))}})
	must(t, err)
	state, err := stream.State(ctx, entity, status)
	must(t, err)
	if version, ok := state.Version(); !state.Found || string(state.Value) != "new" || !ok || version != at {
		t.Fatalf("committed at %d, read %+v", at, state)
	}
	var shard uint32
	for ev, err := range sub.Events(ctx) {
		must(t, err)
		if string(ev.Payload) == string(event) {
			if offsetOf(t, ev) != at {
				t.Fatalf("committed at %d, delivered at %d", at, offsetOf(t, ev))
			}
			shard = ev.Shard
			break
		}
	}

	remove := Commit{Event: []byte("gone"), Changes: []StateChange{DeleteState(status)}}
	next, written, err := stream.CommitIf(ctx, entity, remove, at)
	if err != nil || written || next <= at {
		t.Fatal(next, written, err)
	}
	if at, written, err = stream.CommitIf(ctx, EntityOnShard(shard, nil), remove, next); err != nil || !written || at != next {
		t.Fatal(at, written, err)
	}
	if state, err := stream.State(ctx, EntityOnShard(shard, nil), status); err != nil || state.Found {
		t.Fatalf("%+v, %v", state, err)
	}
}

func TestFixtureCache(t *testing.T) {
	scenario(t,
		"cache.put_get",
		"cache.miss_is_absent",
		"cache.delete_returns_previous",
		"cache.ttl_expires",
		"counter.add_returns_sum",
		"counter.get_absent_is_none",
	)
	noLeaks(t)
	ctx, f := within(t), loadFixture(t)
	c, _ := f.connect(t)
	cache, key := c.Cache(f.Tenant, f.Namespace, f.Cache), "go-"+rand.Text()

	if _, ok, err := cache.Get(ctx, key); err != nil || ok {
		t.Fatal(ok, err)
	}
	must(t, cache.Put(ctx, key, nil, time.Hour))
	if value, ok, err := cache.Get(ctx, key); err != nil || !ok || len(value) != 0 {
		t.Fatal(value, ok, err)
	}
	if write, err := cache.PutIfAbsent(ctx, key, []byte("x"), 0); err != nil || write.Applied {
		t.Fatal(write, err)
	}
	_, version, _, err := cache.GetVersion(ctx, key)
	must(t, err)
	if write, err := cache.PutIfVersion(ctx, key, []byte("two"), 0, version); err != nil || !write.Applied {
		t.Fatal(write, err)
	}
	if write, err := cache.DeleteIfVersion(ctx, key, version); err != nil || write.Applied {
		t.Fatal(write, err)
	}
	if value, ok, err := cache.Delete(ctx, key); err != nil || !ok || string(value) != "two" {
		t.Fatal(value, ok, err)
	}
	if _, ok, err := cache.Delete(ctx, key); err != nil || ok {
		t.Fatal(ok, err)
	}

	brief := key + "-brief"
	must(t, cache.Put(ctx, brief, []byte("\x00\xff"), 2*time.Second))
	if value, ok, err := cache.Get(ctx, brief); err != nil || !ok || string(value) != "\x00\xff" {
		t.Fatal(value, ok, err)
	}
	time.Sleep(3 * time.Second)
	if value, ok, err := cache.Get(ctx, brief); err != nil || ok {
		t.Fatal(value, ok, err)
	}

	hits := key + "-hits"
	if _, ok, err := cache.Counter(ctx, hits); err != nil || ok {
		t.Fatal(ok, err)
	}
	for _, step := range [][2]int64{{5, 5}, {-5, 0}} {
		if value, err := cache.AddCounter(ctx, hits, step[0]); err != nil || value != step[1] {
			t.Fatal(value, err)
		}
	}
	if value, ok, err := cache.Counter(ctx, hits); err != nil || !ok || value != 0 {
		t.Fatal(value, ok, err)
	}
}

func TestFixtureWatch(t *testing.T) {
	scenario(t,
		"watch.delivers_changes_for_the_filter",
		"watch.deletes_arrive_as_changes_without_values",
		"watch.resumes_from_an_offset",
		"watch.retained_delivers_state_before_changes",
		"watch.sharded_retained_marks_state_complete",
		"watch.sharded_prefix_covers_every_shard",
	)
	noLeaks(t)
	ctx, f := within(t), loadFixture(t)
	c, _ := f.connect(t)
	cache, prefix := c.Cache(f.Tenant, f.Namespace, f.Cache), "go-"+rand.Text()+"-"
	put := func(from, to int) {
		t.Helper()
		for i := from; i < to; i++ {
			must(t, cache.Put(ctx, fmt.Sprint(prefix, i), []byte("v"), 0))
		}
	}
	read := func(w *Watch, count int) (keys []string) {
		t.Helper()
		for change, err := range w.Changes(ctx) {
			must(t, err)
			text := "state"
			if change.Kind != ChangeStateComplete {
				text = strings.TrimPrefix(change.Key, prefix)
			}
			if keys = append(keys, text); len(keys) == count {
				break
			}
		}
		slices.Sort(keys)
		return keys
	}
	put(0, 4)
	watch, err := cache.WatchPrefix(ctx, prefix, WithState())
	must(t, err)
	defer watch.Close()
	if size, ok := watch.StateSize(); !ok || size != 4 {
		t.Fatal(size, ok)
	}
	if got := read(watch, 5); !slices.Equal(got, []string{"0", "1", "2", "3", "state"}) {
		t.Fatal(got)
	}
	put(4, 5)
	if got := read(watch, 1); !slices.Equal(got, []string{"4"}) {
		t.Fatal(got)
	}
	positions, err := watch.Positions()
	must(t, err)
	if shards, err := cache.Shards(ctx); err != nil || shards < 2 || len(positions) != int(shards) {
		t.Errorf("%d shards, and where to resume is %v, %v", shards, positions, err)
	}
	watch.Close()
	if _, err := cache.WatchPrefix(ctx, prefix, WithState(), ResumeWatch(positions)); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("a watch with state and positions: got %v", err)
	}
	put(5, 25)
	resumed, err := cache.WatchPrefix(ctx, prefix, ResumeWatch(positions))
	must(t, err)
	defer resumed.Close()
	var missed []string
	for i := 5; i < 25; i++ {
		missed = append(missed, fmt.Sprint(i))
	}
	slices.Sort(missed)
	if got := read(resumed, 20); !slices.Equal(got, missed) {
		t.Fatal(got)
	}

	key := prefix + "0"
	one, err := cache.WatchKey(ctx, key)
	must(t, err)
	defer one.Close()
	// Neither a neighbour nor a key that starts with this one arrives.
	must(t, cache.Put(ctx, prefix+"1", []byte("other"), 0))
	must(t, cache.Put(ctx, key+"-longer", []byte("other"), 0))
	must(t, cache.Put(ctx, key, []byte("w"), 0))
	_, _, err = cache.Delete(ctx, key)
	must(t, err)
	changed, err := one.Next(ctx)
	if err != nil || changed.Kind != ChangePut || string(changed.Value) != "w" {
		t.Fatal(changed, err)
	}
	from, err := cache.WatchKey(ctx, key, WatchFrom(changed.Offset+1))
	must(t, err)
	defer from.Close()
	for _, w := range []*Watch{one, from} {
		if deleted, err := w.Next(ctx); err != nil || deleted.Kind != ChangeDelete || deleted.Value != nil || deleted.Offset <= changed.Offset {
			t.Fatal(deleted, err)
		}
	}
}
