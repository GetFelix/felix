//go:build !felixfake

package felix

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	mathrand "math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// More tests that need the broker of `felix-cluster client-fixture`.

func TestFixtureHeaders(t *testing.T) {
	noLeaks(t)
	ctx := within(t)
	_, stream := loadFixture(t).connect(t)
	sub := subscribeShard(t, stream)
	body := rand.Text()
	record := Record{
		Payload: []byte(body), Key: []byte("k-1"),
		Headers: []Header{{"trace", []byte("t-1")}, {"trace", nil}, {"kind", []byte("order")}},
	}
	result, err := stream.PublishWithHeaders(ctx, record)
	must(t, err)
	ev := next(t, sub)
	if at, ok := result.Offset(); !ok || offsetOf(t, ev) != at || string(ev.Payload) != body || string(ev.Key) != "k-1" {
		t.Errorf("published at %d, got %+v", at, ev)
	}
	var headers []string
	for _, h := range ev.Headers {
		headers = append(headers, h.Name+"="+string(h.Value))
	}
	if !slices.Equal(headers, []string{"trace=t-1", "trace=", "kind=order"}) {
		t.Errorf("got the headers %q", headers)
	}
	if publish(t, stream, "plain", WithShard(0)); next(t, sub).Key != nil {
		t.Error("a plain event has a key")
	}
	if _, err := stream.PublishWithHeaders(ctx, Record{Headers: []Header{{Name: "felix.x"}}}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("a reserved header: got %v", err)
	}

	batch, err := stream.PublishBatchWithHeaders(ctx, []Record{record, {Payload: []byte("b")}, {Payload: []byte("c")}})
	must(t, err)
	first, ok := batch[0].Offset()
	if last, _ := batch[2].Offset(); !ok || last != first+2 {
		t.Fatal(batch)
	}
	page, err := stream.ReadShard(ctx, 0, first, WithMaxRecords(3))
	must(t, err)
	if len(page.Records) != 3 || page.Records[0].Offset != first || string(page.Records[2].Payload) != "c" || page.Next != first+3 {
		t.Errorf("%+v", page)
	}
	page, err = stream.ReadShard(ctx, 0, first, EndBefore(first+1))
	must(t, err)
	if len(page.Records) != 1 || time.Since(page.Records[0].Timestamp).Abs() > time.Hour {
		t.Errorf("%+v", page)
	}
}

func TestFixtureKeyedAndConditional(t *testing.T) {
	scenario(t,
		"publish.records_land_on_their_keys_shards",
		"publish_if.lands_at_the_expected_offset",
		"publish_if.refused_with_the_tail",
	)
	noLeaks(t)
	ctx := within(t)
	_, stream := loadFixture(t).connect(t)
	sub, err := stream.Subscribe(ctx)
	must(t, err)
	defer sub.Close()
	run := rand.Text()
	var records []KeyedRecord
	var want []string
	for i := range 20 {
		text := run + string(rune('a'+i))
		want = append(want, text)
		records = append(records, KeyedRecord{Key: []byte{'k', byte(i)}, Payload: []byte(text)})
	}
	results, err := stream.PublishKeyed(ctx, records)
	must(t, err)
	at := map[string]uint64{}
	for i, r := range results {
		offset, ok := r.Offset()
		if r.Err != nil || !ok {
			t.Fatalf("%+v", r)
		}
		at[want[i]] = offset
	}
	shardOf, last := map[string]uint32{}, map[uint32]uint64{}
	for range want {
		ev := next(t, sub)
		if at[string(ev.Payload)] != offsetOf(t, ev) {
			t.Errorf("%s was not published at %d", ev.Payload, offsetOf(t, ev))
		}
		shardOf[string(ev.Payload)] = ev.Shard
	}
	for i, text := range want {
		shard, offset := shardOf[text], at[text]
		if before, ok := last[shard]; ok && offset <= before {
			t.Errorf("shard %d has record %d at %d, after %d", shard, i, offset, before)
		}
		last[shard] = offset
		// Its key alone goes to the same shard.
		again, err := stream.Publish(ctx, nil, WithKey(records[i].Key))
		must(t, err)
		next, _ := again.Offset()
		if page, err := stream.ReadShard(ctx, shard, next, WithMaxRecords(1)); err != nil || len(page.Records) != 1 || page.Records[0].Offset != next {
			t.Errorf("the key of record %d is not on shard %d: %+v, %v", i, shard, page, err)
		}
	}
	if len(last) < 2 {
		t.Error("20 keys are all on one shard")
	}

	for _, where := range []ConditionalPublishOption{WithShard(0), WithKey([]byte(run))} {
		tail, written, err := stream.PublishIf(ctx, [][]byte{nil}, math.MaxInt64, where)
		if err != nil || written {
			t.Fatal(tail, written, err)
		}
		if offset, written, err := stream.PublishIf(ctx, [][]byte{nil, nil}, tail, where); err != nil || !written || offset != tail {
			t.Fatal(offset, written, err)
		}
		if now, written, err := stream.PublishIf(ctx, [][]byte{nil}, tail, where); err != nil || written || now <= tail {
			t.Fatal(now, written, err)
		}
	}
}

func TestFixtureProducer(t *testing.T) {
	noLeaks(t)
	ctx := within(t)
	c, stream := loadFixture(t).connect(t)
	producer, err := c.OpenProducer(ctx)
	must(t, err)
	defer producer.Close()
	sub := subscribeShard(t, stream)
	_, err = producer.Publish(ctx, stream, []byte("one"))
	must(t, err)
	must(t, producer.PublishBatches(ctx, stream, [][][]byte{{[]byte("two"), []byte("three")}, {[]byte("four")}}))
	own, err := producer.ID()
	must(t, err)
	if id, err := producer.StreamID(stream); err != nil || id != own {
		t.Error(id, own, err)
	}
	var pending []*Handed
	for _, text := range []string{"five", "six", "seven"} {
		handed, err := producer.HandOffBatch(ctx, stream, [][]byte{[]byte(text)})
		must(t, err)
		pending = append(pending, handed)
	}
	last := uint64(0)
	for _, handed := range pending {
		result, err := handed.Wait(ctx)
		must(t, err)
		offset, ok := result.Offset()
		if !ok || offset <= last {
			t.Errorf("offset %d after %d", offset, last)
		}
		last = offset
	}
	for _, want := range strings.Fields("one two three four five six seven") {
		if ev := next(t, sub); string(ev.Payload) != want {
			t.Fatalf("got %q, want %q", ev.Payload, want)
		}
	}
	batches, err := producer.HandOffBatches(ctx, stream, [][][]byte{{nil}, {nil}})
	must(t, err)
	_, err = batches.Wait(ctx)
	must(t, err)
	must(t, producer.Abandon(ctx, stream)) // Nothing is in doubt.
	must(t, producer.Shutdown(ctx))
	if _, err := producer.HandOffBatch(ctx, stream, [][]byte{nil}); !errors.Is(err, ErrClosed) {
		t.Error(err)
	}
}

func TestFixtureProducerGoesOnAfterACancel(t *testing.T) {
	noLeaks(t)
	ctx := within(t)
	c, stream := loadFixture(t).connect(t)
	producer, err := c.OpenProducer(ctx)
	must(t, err)
	defer producer.Close()
	sub := subscribeShard(t, stream)
	run := rand.Text()

	// Cancels a publish, a hand-off and the wait for one, each at any moment.
	const unknown, accepted, unsent = "unknown", "accepted", "unsent"
	outcomes, sent := map[string]string{}, []string{}
	try := func(kind string, call func(ctx context.Context, batch [][]byte) error) {
		text := fmt.Sprintf("%s %04d %s", run, len(sent), kind)
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		time.AfterFunc(time.Duration(mathrand.IntN(2000))*time.Microsecond, cancel)
		err := call(ctx, [][]byte{[]byte(text)})
		sent = append(sent, text)
		switch {
		case err == nil:
			outcomes[text] = accepted
		case errors.Is(err, ErrOutcomeUnknown) && errors.Is(err, context.Canceled):
			outcomes[text] = unknown
		case errors.Is(err, ErrCanceled):
			outcomes[text] = unsent
		default:
			t.Fatalf("%s: %v", text, err)
		}
	}
	for range 60 {
		try("publish", func(ctx context.Context, batch [][]byte) error {
			return second(producer.PublishBatch(ctx, stream, batch))
		})
		try("hand off", func(ctx context.Context, batch [][]byte) error {
			handed, err := producer.HandOffBatch(ctx, stream, batch)
			if err == nil {
				handed.Close()
			}
			return err
		})
		try("wait", func(waiting context.Context, batch [][]byte) error {
			handed, err := producer.HandOffBatch(ctx, stream, batch)
			must(t, err)
			defer handed.Close()
			if _, err = handed.Wait(waiting); errors.Is(err, ErrCanceled) {
				return nil // The producer has it, and Wait was not asked yet.
			}
			return err
		})
	}
	// The numbering survived, or the broker would refuse this one.
	_, err = producer.Publish(ctx, stream, []byte(run+" last"))
	must(t, err)

	landed, order := map[string]bool{}, 0
	for {
		text := string(next(t, sub).Payload)
		if text == run+" last" {
			break
		}
		if !strings.HasPrefix(text, run) {
			continue
		}
		at := slices.Index(sent, text)
		if landed[text] || at < order || outcomes[text] == unsent {
			t.Errorf("%q landed out of turn, twice or after an error that says it was not sent", text)
		}
		landed[text], order = true, at
	}
	cancelledAndLanded := map[string]bool{}
	for text, outcome := range outcomes {
		kind := text[len(run)+6:]
		if (outcome == accepted || kind == "wait") && !landed[text] {
			t.Errorf("%q was given to the producer and did not land", text)
		}
		if outcome == unknown && landed[text] {
			cancelledAndLanded[kind] = true
		}
	}
	if !cancelledAndLanded["publish"] || !cancelledAndLanded["wait"] {
		t.Errorf("no cancel came between the hand-over and the answer: %v", cancelledAndLanded)
	}
}

func TestFixtureIdentity(t *testing.T) {
	noLeaks(t)
	ctx := within(t)
	f := loadFixture(t)
	var fetches atomic.Int32
	provider := func(context.Context) (string, error) {
		fetches.Add(1)
		return f.Token, nil
	}
	c, err := Connect(ctx, Config{Addrs: f.Addrs, Tenant: f.Tenant, CAFile: f.CAFile, TokenProvider: provider})
	must(t, err)
	defer c.Close()
	fixed, err := c.WithIdentity(ctx, Identity{Tenant: f.Tenant, Token: f.Token})
	must(t, err)
	defer fixed.Close()
	renewing, err := c.WithIdentity(ctx, Identity{Tenant: f.Tenant, TokenProvider: provider})
	must(t, err)
	defer renewing.Close()
	if n := fetches.Load(); n < 2 {
		t.Errorf("the provider ran %d times", n)
	}
	for _, id := range []Identity{
		{Tenant: f.Tenant, Token: "not-a-token"},
		{Tenant: f.Tenant, TokenProvider: func(context.Context) (string, error) { return "not-a-token", nil }},
	} {
		if _, err := c.WithIdentity(ctx, id); !errors.Is(err, ErrAuth) {
			t.Errorf("a refused token: got %v", err)
		}
	}
	c.Close()
	for _, acting := range []*Client{fixed, renewing} {
		stream := acting.Stream(f.Tenant, f.Namespace, f.Stream)
		sub := subscribeShard(t, stream)
		offset := publish(t, stream, "on behalf", WithShard(0))
		if got := offsetOf(t, next(t, sub)); got != offset {
			t.Errorf("got %d, want %d", got, offset)
		}
		sub.Close()
	}
}

func TestFixtureLease(t *testing.T) {
	noLeaks(t)
	ctx := within(t)
	f := loadFixture(t)
	if len(f.LeaseKeys) < 2 {
		t.Fatal("the fixture has no lease keys")
	}
	key, other := f.LeaseKeys[0], f.LeaseKeys[1]
	node, _ := f.connectAs(t, f.LeaseNodeToken)
	cache := node.Cache(f.Tenant, f.Namespace, f.LeaseCache)
	var won LeaseWrite
	for !won.Applied { // An earlier run can still hold it.
		var err error
		won, err = cache.PutIfAbsentLease(ctx, key, []byte("node"), 2*time.Second)
		must(t, err)
		time.Sleep(20 * time.Millisecond)
	}
	if won.Lease == nil || time.Until(won.Lease.ExpiresAt) > time.Minute {
		t.Fatal(won)
	}
	lost, err := cache.PutIfAbsentLease(ctx, key, []byte("node"), 2*time.Second)
	if err != nil || lost.Applied || lost.Lease != nil {
		t.Error(lost, err)
	}
	holder, err := node.WithIdentity(ctx, Identity{Tenant: f.Tenant, Token: won.Lease.Token})
	must(t, err)
	defer holder.Close()
	output := func(c *Client, key string) error {
		_, err := c.Stream(f.Tenant, f.Namespace, "wl."+key+".out").Publish(ctx, []byte("held"))
		return err
	}
	must(t, output(holder, key))
	// The lease is for its own key, and the node has it only through the lease.
	for name, err := range map[string]error{"another key": output(holder, other), "no lease": output(node, key)} {
		if err == nil {
			t.Errorf("%s: the publish was accepted", name)
		}
	}
}

func TestFixtureTrim(t *testing.T) {
	scenario(t,
		"head_trim.lands_at_the_expected_offset",
		"head_trim.refused_with_the_tail",
		"head_trim.requires_permission",
		"error.bad_offset_is_typed",
	)
	noLeaks(t)
	ctx := within(t)
	f := loadFixture(t)
	c, _ := f.connectAs(t, f.TrimmerToken)
	stream := c.Stream(f.Tenant, f.Namespace, f.TrimStream)
	stale, err := stream.TrimBefore(ctx, 0, 0, math.MaxInt64, nil)
	if err != nil || stale.Trimmed {
		t.Fatal(stale, err)
	}
	_, written, err := stream.PublishIf(ctx, [][]byte{nil, nil, nil}, stale.Tail, WithShard(0))
	if err != nil || !written {
		t.Fatal(written, err)
	}
	tail := stale.Tail + 3
	done, err := stream.TrimBefore(ctx, 0, tail-1, tail, []byte("who"))
	if at, ok := done.Offset(); err != nil || !done.Trimmed || done.Oldest != tail-1 || !ok || at != tail {
		t.Fatal(done, err)
	}
	// As after a lost answer: the floor is in force already.
	again, err := stream.TrimBefore(ctx, 0, tail-1, tail, []byte("who"))
	if _, wrote := again.Offset(); err != nil || !again.Trimmed || again.Oldest != tail-1 || wrote {
		t.Error(again, err)
	}
	_, err = stream.ReadShard(ctx, 0, tail-2)
	var e *Error
	if !errors.As(err, &e) || e.Code != ErrCursor || e.Cursor == nil || e.Cursor.Available != tail-1 || string(e.Cursor.TrimHeaders) != "who" {
		t.Errorf("a read below the trim: got %v", err)
	}

	_, plain := f.connect(t)
	if _, err := plain.TrimBefore(ctx, 0, 0, math.MaxInt64, nil); !errors.Is(err, ErrAuth) {
		t.Errorf("a trim without the permission: got %v", err)
	}

	hour := time.Now().Add(-time.Hour)
	publish(t, plain, "recent", WithShard(0))
	if _, ok, err := plain.OffsetForTime(ctx, 0, hour); err != nil || !ok {
		t.Error(ok, err)
	}
	if _, ok, err := plain.OffsetForTime(ctx, 0, hour.Add(2*time.Hour)); err != nil || ok {
		t.Error(ok, err)
	}
}

func TestFixtureCluster(t *testing.T) {
	noLeaks(t)
	ctx := within(t)
	f := loadFixture(t)
	c, stream := f.connect(t)
	cache := c.Cache(f.Tenant, f.Namespace, f.Cache)
	supports, err := c.Supports(ctx)
	if err != nil || !supports.Inspect || !supports.Topology || !supports.StreamShards || !supports.CacheShards || !supports.ShardOwners {
		t.Errorf("%+v, %v", supports, err)
	}
	routing, err := stream.Routing(ctx)
	must(t, err)
	shards, err := stream.Shards(ctx)
	must(t, err)
	owners, err := stream.ShardOwners(ctx)
	must(t, err)
	if shards == 0 || routing.Shards != shards || len(owners) != int(shards) {
		t.Errorf("%d shards, %+v, %+v", shards, routing, owners)
	}
	if n, err := cache.Shards(ctx); err != nil || n == 0 {
		t.Error(n, err)
	}
	if owners, err := cache.ShardOwners(ctx); err != nil || len(owners) == 0 {
		t.Error(owners, err)
	}
	if n, err := c.RefreshTopology(ctx); err != nil || n == 0 {
		t.Error(n, err)
	}
	brokers, err := c.Topology(ctx)
	if err != nil || len(brokers) == 0 || brokers[0].Addr == "" {
		t.Error(brokers, err)
	}
	endpoints, err := c.Endpoints(ctx)
	if err != nil || len(endpoints) == 0 || !strings.Contains(endpoints[0], ":") {
		t.Error(endpoints, err)
	}
	connections, err := c.Connections(ctx)
	if err != nil || len(connections) == 0 {
		t.Error(connections, err)
	}
	if _, err := stream.InspectShard(ctx, 0); err == nil {
		t.Error("a tenant's token may inspect a shard")
	}
	if _, err := c.ListSubscriptions(ctx, SubscriptionFilter{Stream: f.Stream}, PageRequest{}); err == nil {
		t.Error("a tenant's token may list subscriptions")
	}

	i := slices.IndexFunc(owners, func(o ShardOwner) bool { return o.Shard == 0 && o.Addr != "" })
	if i < 0 {
		t.Fatalf("nobody owns shard 0: %+v", owners)
	}
	at := func(token string) *Client {
		client, err := Connect(ctx, Config{Addrs: []string{owners[i].Addr}, Tenant: f.Tenant, Token: token, CAFile: f.CAFile})
		must(t, err)
		t.Cleanup(func() { client.Close() })
		return client
	}
	ops, subscriber := at(f.InspectorToken), at(f.Token)
	view, err := ops.Stream(f.Tenant, f.Namespace, f.Stream).InspectShard(ctx, 0)
	if err != nil || view.NodeID != owners[i].NodeID || view.Role != "leader" || view.Phase != "active" || !view.Serving || view.Tail == nil {
		t.Errorf("%+v, %v", view, err)
	}
	for range 3 {
		subscribeShard(t, subscriber.Stream(f.Tenant, f.Namespace, f.Stream))
	}
	filter := SubscriptionFilter{Tenant: f.Tenant, Namespace: f.Namespace, Stream: f.Stream, Shard: new(uint32(0))}
	request := PageRequest{Limit: 2}
	seen := map[uint64]bool{}
	pages := 0
	for {
		page, err := ops.ListSubscriptions(ctx, filter, request)
		must(t, err)
		pages++
		for _, s := range page.Subscriptions {
			if seen[s.SubscriberID] || s.Policy == "" || s.Capacity == 0 {
				t.Errorf("%+v", s)
			}
			seen[s.SubscriberID] = true
		}
		if request.Cursor = page.NextCursor; request.Cursor == "" {
			break
		}
	}
	if len(seen) < 3 || pages < 2 {
		t.Errorf("listed %d subscriptions on %d pages", len(seen), pages)
	}
}
