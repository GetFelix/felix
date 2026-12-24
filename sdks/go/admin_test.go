//go:build felixfake

package felix

import (
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestReadShard(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	s := c.Stream("t", "n", fresh("paged"))
	publish(t, s, "a", "", "c", "d", "e")

	var got []string
	next := uint64(0)
	for {
		page, err := s.ReadShard(t.Context(), 0, next)
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Records) == 0 {
			break
		}
		for i, r := range page.Records {
			got = append(got, string(r.Payload))
			if want := time.UnixMicro(1700000000000000 + int64(r.Offset)*1000); !r.Timestamp.Equal(want) {
				t.Errorf("record %d was written at %v", r.Offset, r.Timestamp)
			}
			if publisher := []string{"alice", ""}[min(i, 1)]; r.Publisher != publisher {
				t.Errorf("record %d is from %q", r.Offset, r.Publisher)
			}
		}
		next = page.Next
	}
	if all := strings.Join(got, ","); all != "a,,c,d,e" || next != 5 {
		t.Errorf("read %q up to %d", all, next)
	}

	page, err := s.ReadShard(t.Context(), 0, 1, EndBefore(3), WithMaxRecords(10))
	if err != nil || len(page.Records) != 2 || page.Next != 3 {
		t.Error(page, err)
	}
	if page, err = s.ReadShard(t.Context(), 0, 1, WithMaxRecords(1)); err != nil || len(page.Records) != 1 {
		t.Error(page, err)
	}
	_, err = s.ReadShard(t.Context(), 0, 9)
	var e *Error
	if !errors.As(err, &e) || e.Code != ErrCursor || e.Cursor == nil || !e.Cursor.InFuture || e.Cursor.Available != 5 {
		t.Error(err)
	}
}

func TestOffsetForTime(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	s := c.Stream("t", "n", fresh("timed"))
	publish(t, s, "a", "b")
	first := time.UnixMicro(1700000000000000) // The records are a millisecond apart.
	for name, tc := range map[string]struct {
		at     time.Time
		offset uint64
		ok     bool
	}{
		"long before":             {time.Unix(0, 0), 0, true},
		"the first":               {first, 0, true},
		"a nanosecond later":      {first.Add(1), 1, true},
		"the second":              {first.Add(time.Millisecond), 1, true},
		"later than all":          {first.Add(time.Second), 0, false},
		"a nanosecond after both": {first.Add(time.Millisecond + 1), 0, false},
	} {
		if offset, ok, err := s.OffsetForTime(t.Context(), 0, tc.at); err != nil || offset != tc.offset || ok != tc.ok {
			t.Errorf("%s: got %d, %v, %v", name, offset, ok, err)
		}
	}
	if _, _, err := s.OffsetForTime(t.Context(), 0, time.Time{}); !errors.Is(err, ErrInvalidArgument) {
		t.Error(err)
	}
}

func TestTrimBefore(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	s := c.Stream("t", "n", fresh("trimmed-head"))
	publish(t, s, "a", "b", "c")

	stale, err := s.TrimBefore(t.Context(), 0, 1, 2, nil)
	if _, wrote := stale.Offset(); err != nil || stale.Trimmed || stale.Tail != 3 || wrote {
		t.Error(stale, err)
	}
	done, err := s.TrimBefore(t.Context(), 0, 2, 3, []byte("why"))
	if at, wrote := done.Offset(); err != nil || !done.Trimmed || done.Oldest != 2 || at != 3 || !wrote {
		t.Error(done, err)
	}
	again, err := s.TrimBefore(t.Context(), 0, 1, 3, nil)
	if _, wrote := again.Offset(); err != nil || !again.Trimmed || again.Oldest != 2 || wrote {
		t.Error(again, err)
	}
	_, err = s.ReadShard(t.Context(), 0, 1)
	var e *Error
	if !errors.As(err, &e) || e.Cursor == nil || e.Cursor.Available != 2 || !e.Cursor.Trimmed || string(e.Cursor.TrimHeaders) != "why" {
		t.Error(err)
	}
	if _, err := s.TrimBefore(t.Context(), 0, 9, 3, nil); !errors.Is(err, ErrFailed) {
		t.Error(err)
	}
	if _, err := c.Stream("t", "n", "ack-lost").TrimBefore(t.Context(), 0, 0, 0, nil); !errors.Is(err, ErrOutcomeUnknown) {
		t.Error(err)
	}
}

func TestTheClusterIsDescribed(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	ctx := t.Context()
	wide, cache := c.Stream("t", "n", "wide"), c.Cache("t", "n", "wide")

	equal := func(what string, got any, err error, want any) {
		t.Helper()
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %+v, %v", what, got, err)
		}
	}
	supports, err := c.Supports(ctx)
	equal("supports", supports, err, Supports{Inspect: true, StreamShards: true})
	brokers, err := c.Topology(ctx)
	equal("topology", brokers, err, []Broker{{"b1", "127.0.0.1:5000"}})
	n, err := c.RefreshTopology(ctx)
	equal("refresh", n, err, 1)
	endpoints, err := c.Endpoints(ctx)
	equal("endpoints", endpoints, err, []string{"127.0.0.1:5000", "127.0.0.2:5000"})
	connections, err := c.Connections(ctx)
	equal("connections", connections, err, map[string]int{"127.0.0.1:5000": 1, "127.0.0.2:5000": 3})
	routing, err := wide.Routing(ctx)
	equal("routing", routing, err, Routing{3, RoutingJumpHash})
	shards, err := wide.Shards(ctx)
	equal("a stream's shards", shards, err, uint32(3))
	shards, err = cache.Shards(ctx)
	equal("a cache's shards", shards, err, uint32(3))

	for kind, ask := range map[string]struct {
		owners  func() ([]ShardOwner, error)
		inspect func() (ShardInspection, error)
	}{
		"stream": {func() ([]ShardOwner, error) { return wide.ShardOwners(ctx) },
			func() (ShardInspection, error) { return wide.InspectShard(ctx, 2) }},
		"cache": {func() ([]ShardOwner, error) { return cache.ShardOwners(ctx) },
			func() (ShardInspection, error) { return cache.InspectShard(ctx, 2) }},
	} {
		owners, err := ask.owners()
		equal(kind+" owners", owners, err, []ShardOwner{
			{Shard: 0, NodeID: kind, Addr: "127.0.0.1:5000", Generation: 2},
			{Shard: 1, Generation: 3, Unavailable: "no_leader"},
		})
		view, err := ask.inspect()
		equal(kind+" inspection", view, err, ShardInspection{
			NodeID: kind, Shards: 2, Role: "leader", Phase: "active", Serving: true,
			Generation: new(uint64(4)), Tail: new(uint64(math.MaxUint64)),
			Assignment: &ShardAssignment{Generation: 4, Leader: "b1", Replicas: []string{"b2"}},
			Lease:      &BrokerLease{Held: true, RemainingMS: 900},
			Replicas:   []ShardReplica{{NodeID: "b2", Role: "follower", Lag: new(uint64(0)), State: "shipping"}},
			Raft:       &ShardRaft{Role: "leader", Term: 9, Voters: []string{"b1", "b2"}},
		})
	}
}

func TestListSubscriptions(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	all, err := c.ListSubscriptions(t.Context(), SubscriptionFilter{}, PageRequest{})
	if err != nil || len(all.Subscriptions) != 1 || all.NodeID != "b1" {
		t.Fatal(all, err)
	}
	if s := all.Subscriptions[0]; s.Tenant != "any" || s.Stream != "any" || s.Shard != 99 || s.Policy != "block" || s.Position != nil {
		t.Errorf("no filter: %+v", s)
	}
	filter := SubscriptionFilter{
		Tenant: "t", Namespace: "n", Stream: "s", Shard: new(uint32(0)), Principal: "p", Dropping: true,
	}
	page, err := c.ListSubscriptions(t.Context(), filter, PageRequest{Limit: 7})
	want := SubscriptionInfo{
		Tenant: "t", Namespace: "n", Stream: "s", SubscriberID: 7, Principal: "p", Policy: "drop_new",
		Depth: 1, Capacity: 8, Dropped: 2, Tail: 5, AgeMS: 6,
	}
	if err != nil || len(page.Subscriptions) != 1 || !reflect.DeepEqual(page.Subscriptions[0], want) {
		t.Fatalf("%+v, %v", page, err)
	}
	next := PageRequest{Cursor: page.NextCursor, Limit: 7}
	if page, err = c.ListSubscriptions(t.Context(), filter, next); err != nil || len(page.Subscriptions) != 0 || page.NextCursor != "" {
		t.Error(page, err)
	}
	for _, err := range []error{
		second(c.ListSubscriptions(t.Context(), SubscriptionFilter{Principal: "a\x00b"}, PageRequest{})),
		second(c.ListSubscriptions(t.Context(), SubscriptionFilter{}, PageRequest{Cursor: "a\x00b"})),
	} {
		if !errors.Is(err, ErrInvalidArgument) {
			t.Error(err)
		}
	}
}

func TestQuestionsThatFail(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	ctx := t.Context()
	ask := func(name string) map[string]error {
		s, cache := c.Stream("t", "n", name), c.Cache("t", "n", name)
		_, _, timeErr := s.OffsetForTime(ctx, 0, time.Now())
		return map[string]error{
			"time":          timeErr,
			"page":          second(s.ReadShard(ctx, 0, 0)),
			"trim":          second(s.TrimBefore(ctx, 0, 0, 0, nil)),
			"shards":        second(s.Shards(ctx)),
			"cache shards":  second(cache.Shards(ctx)),
			"routing":       second(s.Routing(ctx)),
			"owners":        second(s.ShardOwners(ctx)),
			"cache owners":  second(cache.ShardOwners(ctx)),
			"inspect":       second(s.InspectShard(ctx, 0)),
			"cache inspect": second(cache.InspectShard(ctx, 0)),
			"list":          second(c.ListSubscriptions(ctx, SubscriptionFilter{Stream: name}, PageRequest{})),
		}
	}
	check := func(name string, want Code, calls ...string) {
		t.Helper()
		answers := ask(name)
		if len(calls) == 0 {
			for call := range answers {
				calls = append(calls, call)
			}
		}
		for _, call := range calls {
			if !errors.Is(answers[call], want) {
				t.Errorf("%s of %q: got %v", call, name, answers[call])
			}
		}
	}
	check("missing", ErrNotFound)
	check("a\x00b", ErrInvalidArgument)
	check("unknown", ErrNotFound, "shards", "cache shards", "routing")
	check("garbled", ErrFailed, "owners", "cache owners", "inspect", "cache inspect", "list")
	// Err is for the context's error and ErrClosed, so it has no JSON error.
	var e *Error
	if err := ask("garbled")["owners"]; !errors.As(err, &e) || e.Err != nil || !strings.Contains(e.Message, "JSON") {
		t.Errorf("a garbled answer: got %#v", err)
	}
	c.Close()
	check("echo", ErrCanceled)
	for name, err := range map[string]error{
		"supports":    second(c.Supports(ctx)),
		"topology":    second(c.Topology(ctx)),
		"refresh":     second(c.RefreshTopology(ctx)),
		"endpoints":   second(c.Endpoints(ctx)),
		"connections": second(c.Connections(ctx)),
	} {
		if !errors.Is(err, ErrClosed) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestWatchReconnects(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	cache := c.Cache("t", "n", "reconnects")
	key, err := cache.WatchKey(t.Context(), "k")
	if err != nil {
		t.Fatal(err)
	}
	if n, err := key.Reconnects(); n != 6 || err != nil {
		t.Error(n, err)
	}
	key.Close()
	if _, err := key.Reconnects(); !errors.Is(err, ErrClosed) {
		t.Error(err)
	}
	prefix, err := cache.WatchPrefix(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer prefix.Close()
	if _, err := prefix.Reconnects(); !errors.Is(err, ErrInvalidArgument) {
		t.Error(err)
	}
}
