//go:build felixfake

package felix

import (
	"context"
	"errors"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// whoami says who the broker takes c for.
func whoami(t *testing.T, c *Client) string {
	t.Helper()
	s := c.Stream("t", "n", "whoami")
	result, err := s.Publish(t.Context(), nil)
	offset, ok := result.Offset()
	if err != nil || !ok {
		t.Fatal(offset, ok, err)
	}
	return payloads(t, s, offset, 1)[0]
}

func provided(token string) TokenProvider {
	return func(context.Context) (string, error) { return token, nil }
}

func connectWith(ctx context.Context, provider TokenProvider) (*Client, error) {
	return Connect(ctx, Config{Addrs: []string{"fake"}, Tenant: "t", TokenProvider: provider})
}

func TestAProviderSuppliesTheToken(t *testing.T) {
	noLeaks(t)
	var calls atomic.Int32
	provider := func(ctx context.Context) (string, error) {
		calls.Add(1)
		if end, ok := ctx.Deadline(); !ok || time.Until(end) > 30*time.Second {
			t.Errorf("the deadline is %v, %v", end, ok)
		}
		return "fresh", nil
	}
	c, err := connectWith(t.Context(), provider)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if who := whoami(t, c); who != "t/fresh" {
		t.Error(who)
	}
	sub := subscribeShard(t, c.Stream("t", "n", "renew"))
	defer sub.Close()
	if n := calls.Load(); n != 2 {
		t.Errorf("the provider ran %d times", n)
	}
}

func TestAProviderThatFailsIsAnswered(t *testing.T) {
	noLeaks(t)
	for says, provider := range map[string]TokenProvider{
		"the vault is sealed": func(context.Context) (string, error) { return "ignored", errors.New("the vault is sealed") },
		"bad ? text?":         func(context.Context) (string, error) { return "", errors.New("bad \xff text\x00") },
		"provider failed":     func(context.Context) (string, error) { return "", errors.New("") },
		"empty token":         provided(""),
		"not text":            provided("a\x00b"),
		"is not text":         provided("a\xffb"),
		"panicked: boom":      func(context.Context) (string, error) { panic("boom") },
		"ended its goroutine": func(context.Context) (string, error) { runtime.Goexit(); return "", nil },
		"refused the token":   provided("refused"),
	} {
		_, err := connectWith(t.Context(), provider)
		if !errors.Is(err, ErrAuth) || !strings.Contains(err.Error(), says) {
			t.Errorf("%q: got %v", says, err)
		}
	}
}

func TestAProviderIsReleasedWhenTheLibraryRefusesTheCall(t *testing.T) {
	noLeaks(t)
	_, err := Connect(t.Context(), Config{Addrs: []string{"refused"}, Tenant: "t", TokenProvider: provided("k")})
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatal(err)
	}
}

// blocked is a provider that waits for its context.
func blocked() (provider TokenProvider, started chan context.Context) {
	started = make(chan context.Context, 1)
	return func(ctx context.Context) (string, error) {
		started <- ctx
		<-ctx.Done()
		return "", ctx.Err()
	}, started
}

func TestAFetchEndsWithItsConnect(t *testing.T) {
	noLeaks(t)
	provider, started := blocked()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		<-started
		cancel()
	}()
	if _, err := connectWith(ctx, provider); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestAProviderThatNeverReturnsIsLetGo(t *testing.T) {
	noLeaks(t)
	returned := make(chan struct{})
	started, answer := make(chan struct{}), make(chan string)
	provider := func(context.Context) (string, error) {
		defer close(returned)
		close(started)
		return <-answer, nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		<-started
		cancel()
	}()
	if _, err := connectWith(ctx, provider); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); native.Live() != (native.Counts{}) || libraryObjects() != 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Errorf("held while the provider runs: %+v, library objects %d", native.Live(), libraryObjects())
			break
		}
	}
	answer <- "late" // Dropped: the fake aborts on a second answer.
	<-returned
}

func TestAFetchEndsWithTheLastThatNeedsIt(t *testing.T) {
	for _, last := range []string{"subscription", "identity"} {
		t.Run(last, func(t *testing.T) { testLastHolder(t, last) })
	}
}

func testLastHolder(t *testing.T, last string) {
	noLeaks(t)
	provider, started := blocked()
	c, err := Connect(t.Context(), Config{Addrs: []string{"fake"}, Tenant: "t", Token: "first", TokenProvider: provider})
	if err != nil {
		t.Fatal(err)
	}
	sub := subscribeShard(t, c.Stream("t", "n", "echo"))
	acting, err := c.WithIdentity(t.Context(), Identity{Tenant: "u", Token: "k"})
	if err != nil {
		t.Fatal(err)
	}
	// One that is closed and called again gives up its share once.
	gone, err := c.WithIdentity(t.Context(), Identity{Tenant: "u", TokenProvider: provided("k")})
	if err != nil {
		t.Fatal(err)
	}
	gone.Close()
	for range 5 {
		if _, err := gone.OpenProducer(t.Context()); !errors.Is(err, ErrClosed) {
			t.Fatal(err)
		}
	}
	renewed := make(chan error, 1)
	go func() {
		_, err := c.Stream("t", "n", "renew").SubscribeShard(t.Context(), 0)
		renewed <- err
	}()
	fetch := <-started
	c.Close()
	if err := <-renewed; !errors.Is(err, ErrClosed) {
		t.Error(err)
	}
	first, second := acting.Close, sub.Close
	if last == "identity" {
		first, second = second, first
	}
	first()
	if fetch.Err() != nil {
		t.Errorf("the fetch ended before the %s closed", last)
	}
	second()
	select {
	case <-fetch.Done():
	case <-time.After(5 * time.Second):
		t.Error("the fetch goes on")
	}
}

func TestWithIdentity(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	fixed, err := c.WithIdentity(t.Context(), Identity{Tenant: "acme", Token: "theirs"})
	if err != nil {
		t.Fatal(err)
	}
	defer fixed.Close()
	renewing, err := fixed.WithIdentity(t.Context(), Identity{Tenant: "acme", TokenProvider: provided("fetched")})
	if err != nil {
		t.Fatal(err)
	}
	defer renewing.Close()
	if who := whoami(t, c); who != "t/k" {
		t.Error(who)
	}
	c.Close() // The others go on.
	for want, client := range map[string]*Client{"acme/theirs": fixed, "acme/fetched": renewing} {
		if who := whoami(t, client); who != want {
			t.Errorf("got %q, want %q", who, want)
		}
	}

	if _, err := fixed.WithIdentity(t.Context(), Identity{Tenant: "acme", Token: "refused"}); !errors.Is(err, ErrAuth) {
		t.Error(err)
	}
	if _, err := c.WithIdentity(t.Context(), Identity{Tenant: "acme", TokenProvider: provided("k")}); !errors.Is(err, ErrClosed) {
		t.Error(err)
	}
	for name, id := range map[string]Identity{
		"no tenant":         {Token: "k"},
		"no token":          {Tenant: "t"},
		"NUL in the token":  {Tenant: "t", Token: "a\x00b"},
		"NUL in the tenant": {Tenant: "a\x00b", Token: "k"},
		"not text":          {Tenant: "t", Token: "\xff", TokenProvider: provided("k")},
	} {
		if _, err := fixed.WithIdentity(t.Context(), id); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestFetchesDuringClose(t *testing.T) {
	noLeaks(t)
	slow := func(ctx context.Context) (string, error) {
		select {
		case <-time.After(time.Duration(rand.IntN(500)) * time.Microsecond):
			return "k", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	for range 30 {
		c, err := connectWith(t.Context(), slow)
		if err != nil {
			t.Fatal(err)
		}
		var calls sync.WaitGroup
		for range 4 {
			calls.Go(func() {
				for {
					acting, err := c.WithIdentity(t.Context(), Identity{Tenant: "u", TokenProvider: slow})
					if errors.Is(err, ErrClosed) {
						return
					}
					if err != nil {
						t.Error(err)
						return
					}
					calls.Go(func() { acting.Close() })
					sub, err := acting.Stream("t", "n", "renew").SubscribeShard(t.Context(), 0)
					if err == nil {
						sub.Close()
					} else if !errors.Is(err, ErrClosed) {
						t.Error(err)
					}
				}
			})
		}
		time.Sleep(time.Duration(rand.IntN(2000)) * time.Microsecond)
		c.Close()
		calls.Wait()
	}
}

func TestCacheLeases(t *testing.T) {
	noLeaks(t)
	c := connect(t)
	defer c.Close()
	cache := c.Cache("t", "n", fresh("leases"))
	won, err := cache.PutIfAbsentLease(t.Context(), "leader", []byte("a"), time.Minute)
	if err != nil || !won.Applied || won.Lease == nil || won.Refused != "" {
		t.Fatal(won, err)
	}
	if won.Lease.Token != "lease-token" || !won.Lease.ExpiresAt.Equal(time.Unix(1700000060, 0)) {
		t.Error(won.Lease.Token, won.Lease.ExpiresAt)
	}
	version, ok := won.Version()
	if !ok {
		t.Fatal("there is no version")
	}
	lost, err := cache.PutIfAbsentLease(t.Context(), "leader", []byte("b"), 0)
	if err != nil || lost.Applied || lost.Lease != nil || lost.Refused != "" {
		t.Error(lost, err)
	}
	renewed, err := cache.PutIfVersionLease(t.Context(), "leader", []byte("a"), time.Minute, version)
	if err != nil || !renewed.Applied || renewed.Lease == nil {
		t.Error(renewed, err)
	}
	bare, err := cache.PutIfAbsentLease(t.Context(), "no-lease", nil, 0)
	if err != nil || !bare.Applied || bare.Lease != nil || bare.Refused != "no template names this key" {
		t.Error(bare, err)
	}
	if _, err := cache.PutIfAbsentLease(t.Context(), "k", nil, -1); !errors.Is(err, ErrInvalidArgument) {
		t.Error(err)
	}
}
