//go:build felixfake

package felix

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var names atomic.Int64

// fresh makes a name no earlier test, or run of this one, has used: the fake
// keeps its streams and caches for as long as the process lives.
func fresh(prefix string) string { return fmt.Sprint(prefix, "-", names.Add(1)) }

func offsets(records []GroupRecord) (out []uint64) {
	for _, r := range records {
		out = append(out, r.Offset)
	}
	return out
}

func TestGroupSettlesRecords(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	stream := c.Stream("t", "n", fresh("queue"))
	group := stream.Group("workers")
	if positions, err := group.Create(t.Context(), StartEarliest()); err != nil || !slices.Equal(positions, []GroupPosition{{0, true}}) {
		t.Fatal(positions, err)
	}
	if position, err := group.CreateShard(t.Context(), 0, StartAt(7)); err != nil || position != (GroupPosition{0, false}) {
		t.Fatal(position, err)
	}
	publish(t, stream, "a", "", "c", "d", "e")
	records, err := group.PollShard(t.Context(), 0, PollOptions{MaxRecords: 5})
	if err != nil || !slices.Equal(offsets(records), []uint64{0, 1, 2, 3, 4}) {
		t.Fatal(records, err)
	}
	r := records[0]
	if string(r.Payload) != "a" || r.Attempts != 1 || r.SkippedBefore != 2 || r.SkipReason != SkipLostInReform ||
		r.Publisher != "alice" || r.Timestamp.UnixMicro() != 1700000000000001 || records[1].Payload == nil {
		t.Fatalf("%+v", records)
	}

	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(group.Ack(t.Context(), records[0]))
	must(group.Nack(t.Context(), records[1], time.Second))
	must(group.DeadLetter(t.Context(), records[2]))
	must(group.DeadLetter(t.Context(), records[3]))
	if held, err := group.Extend(t.Context(), records[4], 1500*time.Microsecond); err != nil || held != 2*time.Millisecond {
		t.Fatal(held, err)
	}
	if dead, err := group.DeadLetters(t.Context(), 0); err != nil || !slices.Equal(dead, []uint64{2, 3}) {
		t.Fatal(dead, err)
	}
	infos, err := group.Describe(t.Context())
	if err != nil || len(infos) != 1 {
		t.Fatal(infos, err)
	}
	if committed, ok := infos[0].Committed(); !ok || committed != 1 || infos[0].Tail != 5 ||
		infos[0].InFlight != 1 || infos[0].Owed != 1 || infos[0].DeadLetters != 2 {
		t.Fatalf("%+v", infos)
	}
	must(group.Discard(t.Context(), 0, 2))
	must(group.Redrive(t.Context(), 0, 3))

	// The nacked and the redriven record come back, and the old claim is over.
	again, err := group.PollShard(t.Context(), 0, PollOptions{MaxRecords: 9})
	if err != nil || !slices.Equal(offsets(again), []uint64{1, 3}) || again[0].Attempts != 2 {
		t.Fatal(again, err)
	}
	if err := group.Nack(t.Context(), records[1], 0); !errors.Is(err, ErrFailed) {
		t.Fatal(err)
	}
	if _, err := group.Extend(t.Context(), records[1], time.Second); !errors.Is(err, ErrFailed) {
		t.Fatal(err)
	}
	if none, err := group.PollShard(t.Context(), 0, PollOptions{}); err != nil || len(none) != 0 {
		t.Fatal(none, err)
	}
	if positions, err := group.Seek(t.Context(), StartLatest()); err != nil || positions[0] != (GroupPosition{5, true}) {
		t.Fatal(positions, err)
	}
	if position, err := group.SeekShard(t.Context(), 0, StartAt(4)); err != nil || position != (GroupPosition{4, true}) {
		t.Fatal(position, err)
	}
	for _, want := range []bool{true, false} {
		if existed, err := group.Delete(t.Context()); err != nil || existed != want {
			t.Fatal(existed, err)
		}
	}
	infos, err = group.Describe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := infos[0].Committed(); ok {
		t.Fatal("a deleted group has a position")
	}
}

func TestGroupOnOneShard(t *testing.T) {
	noLeaks(t)
	ctx := t.Context()
	c := connect(t)
	defer c.Close()
	stream := c.Stream("t", "n", fresh("wide-queue"))
	group := stream.Group("workers")
	if _, err := group.Create(ctx, StartEarliest()); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Publish(ctx, []byte("a"), WithShard(2)); err != nil {
		t.Fatal(err)
	}
	for shard, tail := range []uint64{0, 0, 1} {
		info, err := group.DescribeShard(ctx, uint32(shard))
		if _, ok := info.Committed(); err != nil || !ok || info.Tail != tail {
			t.Errorf("shard %d: %+v, %v", shard, info, err)
		}
	}
	for _, want := range []bool{true, false} {
		if existed, err := group.DeleteShard(ctx, 1); err != nil || existed != want {
			t.Error(existed, err)
		}
	}
	infos, err := group.Describe(ctx)
	if err != nil || len(infos) != 3 {
		t.Fatal(infos, err)
	}
	for shard, info := range infos {
		if _, has := info.Committed(); has != (shard != 1) {
			t.Errorf("shard %d has the group: %v", shard, has)
		}
	}
	if _, err := group.DescribeShard(ctx, 3); !errors.Is(err, ErrNotFound) {
		t.Error(err)
	}
}

func TestGroupReaderPollsEveryShard(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	stream := c.Stream("t", "n", fresh("wide-queue"))
	group := stream.Group("workers")
	if _, err := group.Create(t.Context(), StartEarliest()); err != nil {
		t.Fatal(err)
	}
	for shard := range uint32(3) {
		if _, err := stream.Publish(t.Context(), []byte{byte(shard)}, WithShard(shard)); err != nil {
			t.Fatal(err)
		}
	}
	reader, err := group.Open(t.Context())
	if err != nil || reader.Shards() != 3 {
		t.Fatal(reader, err)
	}
	seen := map[uint32]bool{}
	for {
		records, err := reader.Poll(t.Context(), 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(records) == 0 {
			break
		}
		for _, r := range records {
			if r.Payload[0] != byte(r.Shard) {
				t.Errorf("%+v is from another shard", r)
			}
			seen[r.Shard] = true
			if err := group.Ack(t.Context(), r); err != nil {
				t.Error(err)
			}
		}
	}
	if len(seen) != 3 {
		t.Error(seen)
	}
	// Like PollOptions.MaxRecords, 0 is 1.
	for range 2 {
		if _, err := stream.Publish(t.Context(), nil, WithShard(0)); err != nil {
			t.Fatal(err)
		}
	}
	if records, err := reader.Poll(t.Context(), 0); err != nil || len(records) != 1 {
		t.Error(records, err)
	}
	reader.Close()
	reader.Close()
	if _, err := reader.Poll(t.Context(), 1); !errors.Is(err, ErrClosed) {
		t.Error(err)
	}
}

func TestCommitsAndState(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	stream := c.Stream("t", "n", fresh("wide-orders"))
	sub := subscribe(t, stream)
	defer sub.Close()
	order := EntityKey([]byte("order-1"))

	if state, err := stream.State(t.Context(), order, "status"); err != nil || state.Found {
		t.Fatal(state, err)
	} else if _, ok := state.AsOf(); ok {
		t.Fatal("an empty shard has a position")
	}
	placed, err := stream.Commit(t.Context(), order, Commit{
		Event: []byte("placed"), Changes: []StateChange{PutState("status", []byte("new")), PutState("note", nil)},
	})
	if err != nil {
		t.Fatal(err)
	}
	ev, err := sub.Next(t.Context())
	if err != nil || string(ev.Payload) != "placed" {
		t.Fatal(ev, err)
	}
	state, err := stream.State(t.Context(), order, "status")
	if err != nil || !state.Found || string(state.Value) != "new" {
		t.Fatal(state, err)
	}
	if version, ok := state.Version(); !ok || version != placed {
		t.Fatal(version, ok)
	}
	if note, err := stream.State(t.Context(), order, "note"); err != nil || !note.Found || note.Value == nil || len(note.Value) != 0 {
		t.Fatal(note, err)
	}

	shipped := Commit{Event: []byte("shipped"), Changes: []StateChange{DeleteState("status")}}
	if next, written, err := stream.CommitIf(t.Context(), order, shipped, placed); err != nil || written || next != placed+1 {
		t.Fatal(next, written, err)
	}
	at, written, err := stream.CommitIf(t.Context(), EntityOnShard(ev.Shard, []byte("order-1")), shipped, placed+1)
	if err != nil || !written || at != placed+1 {
		t.Fatal(at, written, err)
	}
	if ev, err := sub.Next(t.Context()); err != nil || string(ev.Payload) != "shipped" {
		t.Fatal(ev, err)
	}
	state, err = stream.State(t.Context(), EntityOnShard(ev.Shard, nil), "status")
	if asOf, ok := state.AsOf(); err != nil || state.Found || !ok || asOf != at {
		t.Fatal(state, err)
	}
	if _, err := stream.Commit(t.Context(), EntityOnShard(9, nil), shipped); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}

func TestCacheAndCounters(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	cache := c.Cache("t", "n", fresh("cache"))
	ctx := t.Context()

	if value, ok, err := cache.Get(ctx, "k"); err != nil || ok || value != nil {
		t.Fatal(value, ok, err)
	}
	if err := cache.Put(ctx, "k", nil, 0); err != nil {
		t.Fatal(err)
	}
	if value, ok, err := cache.Get(ctx, "k"); err != nil || !ok || value == nil {
		t.Fatal("an empty value is not a missing one", value, ok, err)
	}
	if write, err := cache.PutIfAbsent(ctx, "k", []byte("x"), 0); err != nil || write.Applied {
		t.Fatal(write, err)
	}
	_, version, ok, err := cache.GetVersion(ctx, "k")
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	write, err := cache.PutIfVersion(ctx, "k", []byte("two"), time.Minute, version)
	next, known := write.Version()
	if err != nil || !write.Applied || !known || next == version {
		t.Fatal(write, err)
	}
	if write, err := cache.PutIfVersion(ctx, "k", []byte("three"), 0, version); err != nil || write.Applied {
		t.Fatal(write, err)
	} else if at, ok := write.Version(); !ok || at != next {
		t.Fatal(at, ok)
	}
	if write, err := cache.DeleteIfVersion(ctx, "k", version); err != nil || write.Applied {
		t.Fatal(write, err)
	}
	if write, err := cache.DeleteIfVersion(ctx, "k", next); err != nil || !write.Applied {
		t.Fatal(write, err)
	}
	if write, err := cache.PutIfAbsent(ctx, "k", []byte("four"), 0); err != nil || !write.Applied {
		t.Fatal(write, err)
	}
	if value, ok, err := cache.Delete(ctx, "k"); err != nil || !ok || string(value) != "four" {
		t.Fatal(value, ok, err)
	}
	if _, ok, err := cache.Delete(ctx, "k"); err != nil || ok {
		t.Fatal(ok, err)
	}

	if _, ok, err := cache.Counter(ctx, "hits"); err != nil || ok {
		t.Fatal(ok, err)
	}
	for _, step := range []struct{ delta, want int64 }{{5, 5}, {-7, -2}, {0, -2}} {
		if value, err := cache.AddCounter(ctx, "hits", step.delta); err != nil || value != step.want {
			t.Fatal(value, err)
		}
	}
	if value, ok, err := cache.Counter(ctx, "hits"); err != nil || !ok || value != -2 {
		t.Fatal(value, ok, err)
	}
}

// changes reads n changes and returns them as text.
func changes(t *testing.T, w *Watch, n int) (out []string) {
	t.Helper()
	for range n {
		change, err := w.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, map[ChangeKind]string{ChangePut: "+", ChangeDelete: "-", ChangeStateComplete: "."}[change.Kind]+
			change.Key+string(change.Value))
	}
	return out
}

func TestWatchKey(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	cache := c.Cache("t", "n", fresh("watched"))
	put := func(key, value string) {
		t.Helper()
		if err := cache.Put(t.Context(), key, []byte(value), time.Second); err != nil {
			t.Fatal(err)
		}
	}
	put("k", "1")
	put("k", "2")
	watch, err := cache.WatchKey(t.Context(), "k", WithState())
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()
	if size, ok := watch.StateSize(); !ok || size != 1 {
		t.Fatal(size, ok)
	}
	put("other", "x")
	change, err := watch.Next(t.Context())
	if err != nil || change.Kind != ChangePut || string(change.Value) != "2" || change.Offset != 1 ||
		change.ExpiresAt.UnixMilli() != 1700000001000 {
		t.Fatal(change, err)
	}
	if _, _, err := cache.Delete(t.Context(), "k"); err != nil {
		t.Fatal(err)
	}
	if got := changes(t, watch, 1); !slices.Equal(got, []string{"-k"}) {
		t.Fatal(got)
	}
	if _, err := watch.Positions(); !errors.Is(err, ErrInvalidArgument) {
		t.Fatal(err)
	}

	resumed, err := cache.WatchKey(t.Context(), "k", WatchFrom(change.Offset+1))
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	if _, ok := resumed.StateSize(); ok {
		t.Fatal("a watch without the state has a size for it")
	}
	if got := changes(t, resumed, 1); !slices.Equal(got, []string{"-k"}) {
		t.Fatal(got)
	}
	if _, err := cache.WatchKey(t.Context(), "k", WithState(), WatchFrom(1)); !errors.Is(err, ErrInvalidArgument) {
		t.Fatal(err)
	}
}

func TestWatchPrefixResumesEveryShard(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	cache := c.Cache("t", "n", fresh("wide-watched"))
	put := func(keys ...string) {
		t.Helper()
		for _, key := range keys {
			if err := cache.Put(t.Context(), key, nil, 0); err != nil {
				t.Fatal(err)
			}
		}
	}
	put("a1", "a2", "a3", "a4", "a5", "b1")
	watch, err := cache.WatchPrefix(t.Context(), "a", WithState())
	if err != nil {
		t.Fatal(err)
	}
	put("a6")
	got := changes(t, watch, 7)
	slices.Sort(got)
	if !slices.Equal(got, []string{"+a1", "+a2", "+a3", "+a4", "+a5", "+a6", "."}) {
		t.Fatal(got)
	}
	positions, err := watch.Positions()
	if err != nil || len(positions) != 3 {
		t.Fatal(positions, err)
	}
	watch.Close()
	watch.Close()
	if after, err := watch.Positions(); err != nil || !maps.Equal(after, positions) {
		t.Fatal(after, err)
	}

	put("a7", "b2", "a8", "a9")
	resumed, err := cache.WatchPrefix(t.Context(), "a", ResumeWatch(positions))
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	shards := map[uint32]bool{}
	got = nil
	for change, err := range resumed.Changes(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		got, shards[change.Shard] = append(got, change.Key), true
		if len(got) == 3 {
			break
		}
	}
	slices.Sort(got)
	if !slices.Equal(got, []string{"a7", "a8", "a9"}) || len(shards) < 2 {
		t.Fatal(got, shards)
	}
	if _, err := cache.WatchPrefix(t.Context(), "", WithState(), ResumeWatch(positions)); !errors.Is(err, ErrInvalidArgument) {
		t.Fatal(err)
	}
}

// A watch that lost a shard must not go on as if it covered them all.
func TestAFailedWatchStaysFailed(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	for name, tc := range map[string]struct {
		code Code
		all  bool
	}{
		"key-lag": {ErrLagged, false}, "wide-lag": {ErrLagged, true},
		"key-cut": {ErrSubscriptionEnded, false}, "wide-cut": {ErrSubscriptionEnded, true},
	} {
		cache := c.Cache("t", "n", fresh(name))
		var watch *Watch
		var err error
		if tc.all {
			watch, err = cache.WatchPrefix(t.Context(), "")
		} else {
			watch, err = cache.WatchKey(t.Context(), "k")
		}
		if err != nil {
			t.Fatal(err)
		}
		for range 3 {
			if err := cache.Put(t.Context(), "k", []byte("v"), 0); err != nil {
				t.Fatal(err)
			}
		}
		changes(t, watch, 1)
		_, first := watch.Next(t.Context())
		var e *Error
		if !errors.As(first, &e) || e.Code != tc.code || classOf(first) != RetrySubscribe {
			t.Errorf("%s: got %v", name, first)
			continue
		}
		if _, ok := e.Shard(); ok != tc.all {
			t.Errorf("%s: names a shard: %v", name, ok)
		}
		if tc.code == ErrLagged {
			if _, ok := e.ResumeFrom(); !ok {
				t.Errorf("%s does not say where to resume", name)
			}
		} else if e.Message != "no broker took the shard" || e.EndReason != EndedByBroker {
			t.Errorf("%s: got %+v", name, e)
		}
		if _, err := watch.Next(t.Context()); err != first {
			t.Errorf("%s: then got %v", name, err)
		}
		watch.Close()
	}
}

func TestStateCallsReportFailures(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	record := GroupRecord{Attempts: 1}
	event := Commit{Event: []byte("e")}
	type call = func(ctx context.Context, name string) error
	reads := map[string]call{
		"get": func(ctx context.Context, n string) error { _, _, err := c.Cache("t", "n", n).Get(ctx, "k"); return err },
		"counter": func(ctx context.Context, n string) error {
			_, _, err := c.Cache("t", "n", n).Counter(ctx, "k")
			return err
		},
		"state": func(ctx context.Context, n string) error {
			_, err := c.Stream("t", "n", n).State(ctx, EntityKey(nil), "k")
			return err
		},
		"describe": func(ctx context.Context, n string) error {
			_, err := c.Stream("t", "n", n).Group("g").Describe(ctx)
			return err
		},
		"describe shard": func(ctx context.Context, n string) error {
			_, err := c.Stream("t", "n", n).Group("g").DescribeShard(ctx, 0)
			return err
		},
		"dead letters": func(ctx context.Context, n string) error {
			_, err := c.Stream("t", "n", n).Group("g").DeadLetters(ctx, 0)
			return err
		},
		"open": func(ctx context.Context, n string) error {
			_, err := c.Stream("t", "n", n).Group("g").Open(ctx)
			return err
		},
		"poll": func(ctx context.Context, n string) error {
			_, err := c.Stream("t", "n", n).Group("g").PollShard(ctx, 0, PollOptions{})
			return err
		},
		"watch key": func(ctx context.Context, n string) error {
			_, err := c.Cache("t", "n", n).WatchKey(ctx, "k")
			return err
		},
		"watch prefix": func(ctx context.Context, n string) error {
			_, err := c.Cache("t", "n", n).WatchPrefix(ctx, "k")
			return err
		},
	}
	writes := map[string]call{
		"put": func(ctx context.Context, n string) error { return c.Cache("t", "n", n).Put(ctx, "k", nil, 0) },
		"put if": func(ctx context.Context, n string) error {
			_, err := c.Cache("t", "n", n).PutIfAbsent(ctx, "k", nil, 0)
			return err
		},
		"delete": func(ctx context.Context, n string) error {
			_, _, err := c.Cache("t", "n", n).Delete(ctx, "k")
			return err
		},
		"delete if": func(ctx context.Context, n string) error {
			_, err := c.Cache("t", "n", n).DeleteIfVersion(ctx, "k", 1)
			return err
		},
		"add": func(ctx context.Context, n string) error {
			_, err := c.Cache("t", "n", n).AddCounter(ctx, "k", 1)
			return err
		},
		"commit": func(ctx context.Context, n string) error {
			_, err := c.Stream("t", "n", n).Commit(ctx, EntityKey(nil), event)
			return err
		},
		"commit if": func(ctx context.Context, n string) error {
			_, _, err := c.Stream("t", "n", n).CommitIf(ctx, EntityKey(nil), event, 0)
			return err
		},
		"ack": func(ctx context.Context, n string) error { return c.Stream("t", "n", n).Group("g").Ack(ctx, record) },
		"extend": func(ctx context.Context, n string) error {
			_, err := c.Stream("t", "n", n).Group("g").Extend(ctx, record, time.Second)
			return err
		},
		"create": func(ctx context.Context, n string) error {
			_, err := c.Stream("t", "n", n).Group("g").Create(ctx, StartLatest())
			return err
		},
		"seek shard": func(ctx context.Context, n string) error {
			_, err := c.Stream("t", "n", n).Group("g").SeekShard(ctx, 0, StartLatest())
			return err
		},
		"delete shard": func(ctx context.Context, n string) error {
			_, err := c.Stream("t", "n", n).Group("g").DeleteShard(ctx, 0)
			return err
		},
		"delete group": func(ctx context.Context, n string) error {
			_, err := c.Stream("t", "n", n).Group("g").Delete(ctx)
			return err
		},
	}
	check := func(calls map[string]call, ended Code) {
		for name, call := range calls {
			if err := call(t.Context(), "missing"); !errors.Is(err, ErrNotFound) {
				t.Errorf("%s of a missing one: got %v", name, err)
			}
			if err := call(t.Context(), "a\x00b"); !errors.Is(err, ErrInvalidArgument) {
				t.Errorf("%s with a NUL: got %v", name, err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
			if err := call(ctx, "hang"); !errors.Is(err, ended) || !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("%s past its deadline: got %v", name, err)
			}
			cancel()
		}
	}
	check(reads, ErrCanceled)
	check(writes, ErrOutcomeUnknown)

	cache, group := c.Cache("t", "n", "cache"), c.Stream("t", "n", "queue").Group("g")
	for name, err := range map[string]error{
		"NUL in a key":      cache.Put(t.Context(), "a\x00", nil, 0),
		"a negative ttl":    cache.Put(t.Context(), "k", nil, -1),
		"a negative delay":  group.Nack(t.Context(), record, -1),
		"NUL in a group":    c.Stream("t", "n", "queue").Group("\x00").Ack(t.Context(), record),
		"NUL in a consumer": func() error { _, err := group.PollShard(t.Context(), 0, PollOptions{Consumer: "\x00"}); return err }(),
		"NUL in a state key": func() error {
			_, err := c.Stream("t", "n", "x").Commit(t.Context(), EntityKey(nil), Commit{Changes: []StateChange{PutState("\x00", nil)}})
			return err
		}(),
	} {
		if !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

// Readers are canceled, closed and collected while their calls are running.
func TestStateCallsDuringClose(t *testing.T) {
	noLeaks(t)
	for range 20 {
		c := connect(t)
		cache, stream := c.Cache("t", "n", "wide-busy"), c.Stream("t", "n", "wide-racing")
		group := stream.Group("g")
		watch, err := cache.WatchPrefix(t.Context(), "")
		if err != nil {
			t.Fatal(err)
		}
		reader, err := group.Open(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var calls sync.WaitGroup
		for worker := range 3 {
			for _, call := range []func(context.Context) error{
				func(ctx context.Context) error { return cache.Put(ctx, fmt.Sprint(worker), []byte("x"), 0) },
				func(ctx context.Context) error { _, err := watch.Next(ctx); return err },
				func(ctx context.Context) error {
					// Positions goes on working after Close, so Next ends this.
					if _, err := watch.Positions(); err != nil {
						return err
					}
					_, err := watch.Next(ctx)
					return err
				},
				func(ctx context.Context) error { _, err := reader.Poll(ctx, 2); return err },
				func(ctx context.Context) error {
					_, err := group.PollShard(ctx, 0, PollOptions{Wait: time.Second})
					return err
				},
				func(ctx context.Context) error {
					w, err := cache.WatchKey(ctx, "1")
					if err == nil {
						w.Close()
					}
					return err
				},
			} {
				calls.Go(func() {
					for {
						ctx, cancel := context.WithTimeout(t.Context(), time.Duration(rand.IntN(500))*time.Microsecond)
						err := call(ctx)
						cancel()
						if err == nil || errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrClosed) {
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
		for range 2 {
			calls.Go(func() { c.Close() })
			calls.Go(func() { watch.Close() })
			calls.Go(func() { reader.Close() })
		}
		calls.Wait()
	}
}
