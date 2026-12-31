//go:build !felixfake

package felix

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Scenarios that break something. The fixture's control endpoint holds a fault
// until it is healed, for every stream it touches, so no test here runs beside
// another. They take minutes, and `go test -short` leaves them out.

// settle is time for a client to notice a dead connection and open another.
const settle = 45 * time.Second

// linkFault is a step of the catalogue: what happens to the connection to
// LinkAddr, and when.
type linkFault struct {
	ID     string `json:"id"`
	During string `json:"during"`
	Fault  string `json:"fault"`
	After  int    `json:"after_records"`
	Total  int    `json:"records"`
	HoldMS int    `json:"hold_ms"`
}

func (s linkFault) hold() time.Duration { return time.Duration(s.HoldMS) * time.Millisecond }

// loadFaults is loadFixture for a test that breaks things. It heals what is
// left when the test ends.
func loadFaults(t *testing.T) *fixture {
	t.Helper()
	f := loadFixture(t)
	if testing.Short() {
		t.Skip("a fault test, with -short")
	}
	if f.ControlURL == "" {
		t.Skip("the fixture has no control endpoint")
	}
	t.Cleanup(func() {
		if status, answer := f.post(t, "/heal", ""); status != http.StatusOK {
			t.Errorf("the faults were not healed: %d %s", status, answer)
		}
	})
	return f
}

// Without connections kept for later, which noLeaks would count.
var control = http.Client{Transport: &http.Transport{DisableKeepAlives: true}}

func (f *fixture) post(t *testing.T, path, body string) (status int, answer []byte) {
	t.Helper()
	// Not t.Context(), which is over when a test cleans up.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 150*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, f.ControlURL+path, strings.NewReader(body))
	must(t, err)
	request.Header.Set("Content-Type", "application/json")
	response, err := control.Do(request)
	must(t, err)
	defer response.Body.Close()
	answer, err = io.ReadAll(response.Body)
	must(t, err)
	return response.StatusCode, answer
}

// breakShard asks for a fault and returns the broker to publish through.
func (f *fixture) breakShard(t *testing.T, path string) (addr string) {
	t.Helper()
	status, answer := f.post(t, path, "")
	if status == http.StatusConflict {
		t.Skipf("the cluster cannot do %s: %s", path, answer)
	}
	var broker struct {
		Addr string `json:"addr"`
	}
	if err := json.Unmarshal(answer, &broker); status != http.StatusOK || err != nil || broker.Addr == "" {
		t.Fatalf("%s: %d %s, %v", path, status, answer, err)
	}
	return broker.Addr
}

func (f *fixture) breakLink(t *testing.T, step linkFault) {
	t.Helper()
	body := fmt.Sprintf(`{"fault": %q, "hold_ms": %d}`, step.Fault, step.HoldMS)
	if status, answer := f.post(t, "/link", body); status != http.StatusOK {
		t.Fatalf("%s: %d %s", body, status, answer)
	}
}

// mint makes a token for the fixture's tenant.
func (f *fixture) mint(t *testing.T, life time.Duration, forged bool) string {
	t.Helper()
	status, answer := f.post(t, "/tokens", fmt.Sprintf(`{"ttl_secs": %d, "forged": %v}`, int(life.Seconds()), forged))
	var minted struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(answer, &minted); status != http.StatusOK || err != nil || minted.Token == "" {
		t.Fatalf("minting a token: %d, %v", status, err)
	}
	return minted.Token
}

// bounded runs a call that a fault may fail but must not leave hanging.
func bounded(t *testing.T, call func(context.Context) error) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	err := call(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the call was still pending after a minute: %v", err)
	}
	return err
}

func send(t *testing.T, s *Stream, payload string) error {
	t.Helper()
	return bounded(t, func(ctx context.Context) error { return second(s.Publish(ctx, []byte(payload))) })
}

// recovers retries call until it works.
func recovers(t *testing.T, within time.Duration, call func() error) {
	t.Helper()
	for began := time.Now(); ; time.Sleep(250 * time.Millisecond) {
		err := call()
		if err == nil {
			return
		}
		if time.Since(began) > within {
			t.Fatalf("the client did not recover in %v: %v", within, err)
		}
	}
}

// stored counts the copies of each record in shard 0 of stream whose payload
// starts with prefix.
func (f *fixture) stored(t *testing.T, stream, prefix string) map[string]int {
	t.Helper()
	c, _ := f.connect(t)
	defer c.Close()
	s := c.Stream(f.Tenant, f.Namespace, stream)
	oldest := subscribeShard(t, s, StartEarliest())
	from, ok := oldest.StartOffset()
	end, live := oldest.LiveOffset()
	oldest.Close()
	if !ok || !live {
		t.Fatal(stream, "is not durable")
	}
	copies := map[string]int{}
	for from < end {
		page, err := s.ReadShard(within(t), 0, from, EndBefore(end))
		must(t, err)
		if page.Next <= from {
			t.Fatalf("a page from %d goes on at %d", from, page.Next)
		}
		for _, r := range page.Records {
			if payload := string(r.Payload); strings.HasPrefix(payload, prefix) {
				copies[payload]++
			}
		}
		from = page.Next
	}
	return copies
}

func TestFixtureLinkFaults(t *testing.T) {
	linkScenario(t, "fault.publish_through_a_dropped_link")
	linkScenario(t, "fault.publish_through_a_reset_link")
	linkScenario(t, "fault.publish_through_a_stalled_link")
	linkScenario(t, "fault.subscription_through_a_dropped_link")
	linkScenario(t, "fault.subscription_through_a_reset_link")
	linkScenario(t, "fault.subscription_through_a_stalled_link")
	linkScenario(t, "fault.cache_through_a_reset_link")
}

// linkScenario runs the catalogue's step for id. The fixture has the steps.
func linkScenario(t *testing.T, id string) {
	t.Run(id, func(t *testing.T) {
		scenario(t, id)
		noLeaks(t)
		f := loadFaults(t)
		at := slices.IndexFunc(f.Faults, func(step linkFault) bool { return step.ID == id })
		if at < 0 || f.Faults[at].After >= f.Faults[at].Total {
			t.Fatalf("the fixture has no usable step for it: %+v", f.Faults)
		}
		step := f.Faults[at]
		linked, _ := f.connectWith(t, seed(f.LinkAddr))
		switch step.During {
		case "publish":
			f.publishThrough(t, linked, step)
		case "subscribe":
			f.subscribeThrough(t, linked, step)
		case "cache":
			f.cacheThrough(t, linked, step)
		default:
			t.Fatalf("a new kind of step: %+v", step)
		}
	})
}

func (f *fixture) publishThrough(t *testing.T, linked *Client, step linkFault) {
	stream := linked.Stream(f.Tenant, f.Namespace, f.LinkStream)
	run := rand.Text()
	var acked []string
	var healed time.Time
	for i := range step.Total {
		if i == step.After {
			f.breakLink(t, step)
			healed = time.Now().Add(step.hold())
		}
		payload := fmt.Sprint(run, " ", i)
		switch err := send(t, stream, payload); {
		case err == nil:
			acked = append(acked, payload)
		case step.Fault == "stall":
			t.Errorf("publish %d failed in a stall: %v", i, err)
		}
	}
	time.Sleep(time.Until(healed))
	recovers(t, settle, func() error { return send(t, stream, run+" after") })
	acked = append(acked, run+" after")
	copies := f.stored(t, f.LinkStream, run)
	for _, payload := range acked {
		if copies[payload] == 0 {
			t.Errorf("%q was acknowledged and is not in the stream", payload)
		}
	}
}

func (f *fixture) subscribeThrough(t *testing.T, linked *Client, step linkFault) {
	direct, _ := f.connect(t)
	stream := direct.Stream(f.Tenant, f.Namespace, f.LinkStream)
	sub := subscribeShard(t, linked.Stream(f.Tenant, f.Namespace, f.LinkStream))
	run := rand.Text()
	first := publish(t, stream, fmt.Sprint(run, " ", 0))
	for i := 1; i < step.After; i++ {
		publish(t, stream, fmt.Sprint(run, " ", i))
	}
	broken := false
	for i := range step.Total {
		if i == max(step.After, 1) {
			f.breakLink(t, step)
			broken = true
			for j := i; j < step.Total; j++ {
				publish(t, stream, fmt.Sprint(run, " ", j))
			}
		}
		ctx, cancel := context.WithTimeout(t.Context(), step.hold()+settle)
		ev, err := sub.Next(ctx)
		cancel()
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			t.Fatalf("neither resumed nor reported a loss after %d of %d records", i, step.Total)
		case errors.Is(err, ErrSubscriptionEnded):
			t.Fatalf("a lost connection was reported as the end of the stream: %v", err)
		case err != nil && broken && step.Fault != "stall":
			t.Logf("the loss was reported: %v", err)
			return
		}
		must(t, err)
		if want := fmt.Sprint(run, " ", i); string(ev.Payload) != want || offsetOf(t, ev) != first+uint64(i) {
			t.Fatalf("record %d is %q at %d: a gap, a copy or another order", i, ev.Payload, offsetOf(t, ev))
		}
	}
}

func (f *fixture) cacheThrough(t *testing.T, linked *Client, step linkFault) {
	cache := linked.Cache(f.Tenant, f.Namespace, f.Cache)
	run := "go-" + rand.Text()
	put := func(key string) error {
		return bounded(t, func(ctx context.Context) error { return cache.Put(ctx, key, []byte(key), 10*time.Minute) })
	}
	var acked []string
	added := int64(0)
	for i := range step.Total {
		if i == step.After {
			f.breakLink(t, step)
		}
		if key := fmt.Sprint(run, " ", i); put(key) == nil {
			acked = append(acked, key)
		}
		if bounded(t, func(ctx context.Context) error { return second(cache.AddCounter(ctx, run, 1)) }) == nil {
			added++
		}
	}
	recovers(t, settle, func() error { return put(run + " after") })
	for _, key := range append(acked, run+" after") {
		if value, ok, err := cache.Get(within(t), key); err != nil || !ok || string(value) != key {
			t.Errorf("%q was acknowledged and reads %q, %v, %v", key, value, ok, err)
		}
	}
	if count, _, err := cache.Counter(within(t), run); err != nil || count < added || count > int64(step.Total) {
		t.Errorf("the counter is %d after %d of %d adds were acknowledged, %v", count, added, step.Total, err)
	}
}

func TestFixtureProducerThroughAReset(t *testing.T) {
	scenario(t, "retry.idempotent_producers_re_send_ambiguous_outcomes")
	noLeaks(t)
	f := loadFaults(t)
	linked, _ := f.connectWith(t, seed(f.LinkAddr))
	stream := linked.Stream(f.Tenant, f.Namespace, f.LinkStream)
	producer, err := linked.OpenProducer(within(t))
	must(t, err)
	defer producer.Close()
	run := rand.Text()
	const total = 30
	for i := range total {
		if i%10 == 5 {
			f.breakLink(t, linkFault{Fault: "reset"})
		}
		// The same batch again until it has an answer.
		payload := fmt.Appendf(nil, "%s %d", run, i)
		recovers(t, settle, func() error {
			return bounded(t, func(ctx context.Context) error { return second(producer.Publish(ctx, stream, payload)) })
		})
	}
	copies := f.stored(t, f.LinkStream, run)
	for i := range total {
		if payload := fmt.Sprintf("%s %d", run, i); copies[payload] != 1 {
			t.Errorf("%q was written %d times", payload, copies[payload])
		}
	}
}

func TestFixtureAShardThatRefusesWrites(t *testing.T) {
	scenario(t,
		"error.shard_unavailable_is_retryable",
		"retry.deadline_bounds_an_operation",
	)
	noLeaks(t)
	f := loadFaults(t)
	owner := f.breakShard(t, "/fence")
	c, _ := f.connectWith(t, seed(owner))
	stream := c.Stream(f.Tenant, f.Namespace, f.MovableStream)
	refused := func(err error) {
		t.Helper()
		var e *Error
		if !errors.As(err, &e) || e.Code != ErrShardUnavailable {
			t.Fatalf("a shard that moves: got %v", err)
		}
		if class, _ := e.Retry(); class != RetryNow && class != RetryAfterPause {
			t.Errorf("a refusal that wrote nothing is of class %v", class)
		}
	}
	refused(send(t, stream, "during the move"))

	boundedRefused := func(err error) {
		t.Helper()
		var e *Error
		if !errors.As(err, &e) || (e.Code != ErrShardUnavailable && e.Code != ErrOutcomeUnknown) {
			t.Fatalf("a bounded call on a fenced shard: got %v", err)
		}
		if e.Code == ErrShardUnavailable {
			if class, _ := e.Retry(); class != RetryNow && class != RetryAfterPause {
				t.Errorf("a refusal that wrote nothing is of class %v", class)
			}
		}
	}
	const deadline = 6 * time.Second
	patient, _ := f.connectWith(t, func(cfg *Config) {
		cfg.Addrs, cfg.Reconnect = []string{owner}, ReconnectConfig{Attempts: 40, Deadline: deadline}
	})
	slow := patient.Stream(f.Tenant, f.Namespace, f.MovableStream)
	began := time.Now()
	boundedRefused(bounded(t, func(ctx context.Context) error { return second(slow.Publish(ctx, nil, WithAtLeastOnce())) }))
	if took := time.Since(began); took > 14*time.Second {
		t.Errorf("a publish bounded by %v took %v", deadline, took)
	}

	// The shard refuses an ack before it looks for the group, so there is none.
	// The longest pause between two tries is 2 s: a client that gives up earlier
	// than that before its deadline did not keep trying.
	began = time.Now()
	boundedRefused(bounded(t, func(ctx context.Context) error { return slow.Group("none").Ack(ctx, GroupRecord{}) }))
	if took := time.Since(began); took < deadline-2250*time.Millisecond || took >= deadline+2*time.Second {
		t.Errorf("an ack bounded by %v took %v", deadline, took)
	}

	// Safe to send again means that it is taken once the move is over.
	f.post(t, "/heal", "")
	recovers(t, 90*time.Second, func() error { return send(t, stream, "after the move") })
}

func TestFixtureAWriteWithoutAMajority(t *testing.T) {
	scenario(t,
		"error.quorum_timeout_is_outcome_unknown",
		"retry.ambiguous_outcomes_are_not_silently_retried",
	)
	noLeaks(t)
	f := loadFaults(t)
	leader := f.breakShard(t, "/partition")
	c, _ := f.connectWith(t, seed(leader))
	stream := c.Stream(f.Tenant, f.Namespace, f.QuorumStream)
	payload := rand.Text()
	err := send(t, stream, payload)
	var e *Error
	if !errors.As(err, &e) || e.Code != ErrOutcomeUnknown || e.Err != nil {
		t.Fatalf("a write that no majority confirmed: got %v", err)
	}
	if class, _ := e.Retry(); class != RetryIfIdempotent {
		t.Errorf("a write that no majority confirmed is of class %v", class)
	}
	f.post(t, "/heal", "")
	recovers(t, 90*time.Second, func() error { return send(t, stream, "after the partition") })
	if copies := f.stored(t, f.QuorumStream, payload)[payload]; copies > 1 {
		t.Errorf("the client sent it again: there are %d copies", copies)
	}
}

func TestFixtureAnOldBrokerIsRefused(t *testing.T) {
	scenario(t,
		"commit.negotiated",
		"head_trim.negotiated",
		"explicit_shard.negotiated",
	)
	noLeaks(t)
	f := loadFixture(t)
	if len(f.OldBrokers) == 0 || f.ControlURL == "" {
		t.Skip("the fixture has no broker below the baseline")
	}
	_, err := Connect(within(t), Config{Addrs: f.OldBrokers, Tenant: f.Tenant, Token: f.Token, CAFile: f.CAFile})
	if err == nil || !strings.Contains(err.Error(), "0.8 baseline") {
		t.Errorf("got %v", err)
	}
	response, err := control.Get(f.ControlURL + "/no-commit/requests")
	must(t, err)
	defer response.Body.Close()
	if requests, err := io.ReadAll(response.Body); err != nil || string(bytes.TrimSpace(requests)) != "0" {
		t.Errorf("the broker was sent %s requests it does not know, %v", requests, err)
	}
}

func TestFixtureShortLivedTokens(t *testing.T) {
	open := func(t *testing.T, s *Stream) {
		t.Helper()
		sub, err := s.SubscribeShard(within(t), 0)
		must(t, err)
		sub.Close()
	}
	t.Run("refresh", func(t *testing.T) {
		scenario(t, "token.expiry_refresh")
		noLeaks(t)
		f := loadFaults(t)
		p := f.provider()
		_, stream := f.connectWith(t, func(cfg *Config) {
			cfg.Token, cfg.TokenProvider = f.mint(t, 6*time.Second, false), p.token
		})
		open(t, stream)
		p.want(t, 0)
		time.Sleep(4500 * time.Millisecond) // Two thirds of its life is 4 s.
		sub := subscribeShard(t, stream)
		at := publish(t, stream, "with the new token")
		if ev := next(t, sub); offsetOf(t, ev) != at {
			t.Errorf("got %d, want %d", offsetOf(t, ev), at)
		}
		p.want(t, 1)
	})
	t.Run("failed refresh", func(t *testing.T) {
		scenario(t, "token.keep_valid_on_failure")
		noLeaks(t)
		f := loadFaults(t)
		p, down := f.provider(), true
		p.fetch = func(context.Context) (string, error) {
			if down {
				return "", errors.New("the vault is sealed")
			}
			return f.Token, nil
		}
		// Due at 16 s and expired at 24 s, so a second try 5 s after the first
		// still finds the token valid.
		_, stream := f.connectWith(t, func(cfg *Config) {
			cfg.Token, cfg.TokenProvider = f.mint(t, 24*time.Second, false), p.token
		})
		time.Sleep(16500 * time.Millisecond)
		open(t, stream)
		p.want(t, 1)
		open(t, stream)
		p.want(t, 1) // Not at every open.
		down = false
		time.Sleep(5500 * time.Millisecond)
		open(t, stream)
		p.want(t, 2)
	})
	t.Run("refused", func(t *testing.T) {
		scenario(t, "token.refused_retry_once")
		noLeaks(t)
		f := loadFaults(t)
		p := f.provider()
		_, stream := f.connectWith(t, func(cfg *Config) {
			// It looks good to the client. Only the broker can tell.
			cfg.Addrs, cfg.Token, cfg.TokenProvider = f.Addrs[:1], f.mint(t, time.Minute, true), p.token
		})
		open(t, stream)
		p.want(t, 1)
	})
	t.Run("slow provider", func(t *testing.T) {
		scenario(t, "token.timeout_joins")
		noLeaks(t)
		f := loadFaults(t)
		p := f.provider()
		p.fetch = func(context.Context) (string, error) {
			time.Sleep(33 * time.Second) // Past its context's end, as one that cannot be stopped.
			return f.Token, nil
		}
		_, stream := f.connectWith(t, func(cfg *Config) {
			cfg.Addrs, cfg.Token, cfg.TokenProvider = f.Addrs[:1], f.mint(t, 6*time.Second, false), p.token
		})
		time.Sleep(6500 * time.Millisecond)
		began := time.Now()
		_, err := stream.SubscribeShard(within(t), 0)
		if !errors.Is(err, ErrAuth) || !strings.Contains(err.Error(), "longer than 30s") {
			t.Errorf("got %v", err)
		}
		if took := time.Since(began); took < 25*time.Second || took > 45*time.Second {
			t.Errorf("gave up after %v", took)
		}
		open(t, stream) // Takes the late token of the same call.
		p.want(t, 1)
	})
}

var ssProcess = regexp.MustCompile(`"felix-broker",pid=(\d+)`)

// brokerAt finds the broker process that listens on addr. The port picks the
// process, and the name rules out a client that happens to use the port.
func brokerAt(t *testing.T, addr string) *os.Process {
	t.Helper()
	_, port, err := net.SplitHostPort(addr)
	must(t, err)
	var pid string
	if _, err := exec.LookPath("lsof"); err == nil {
		out, _ := exec.CommandContext(t.Context(), "lsof", "-nP", "-a", "-c", "felix-broker", "-iUDP:"+port, "-t").Output()
		pid, _, _ = strings.Cut(string(out), "\n")
	} else {
		out, _ := exec.CommandContext(t.Context(), "ss", "-H", "-lunp", "sport = :"+port).Output()
		if match := ssProcess.FindSubmatch(out); match != nil {
			pid = string(match[1])
		}
	}
	id, err := strconv.Atoi(strings.TrimSpace(pid))
	if err != nil {
		t.Skipf("cannot tell which process listens on %s", addr)
	}
	process, err := os.FindProcess(id)
	must(t, err)
	return process
}

// startCluster runs a fixture of the test's own, whose brokers it may kill.
func startCluster(t *testing.T) *fixture {
	t.Helper()
	bin := os.Getenv("FELIX_CLUSTER_BIN")
	if bin == "" || testing.Short() {
		t.Skip("a test that starts a cluster needs FELIX_CLUSTER_BIN, the felix-cluster program, and no -short")
	}
	dir := t.TempDir()
	out, ca := filepath.Join(dir, "fixture.json"), filepath.Join(dir, "ca.pem")
	var log bytes.Buffer
	cluster := exec.Command(bin, "client-fixture", "--out", out, "--ca-file", ca)
	cluster.Env = append(os.Environ(), "RUST_LOG=warn")
	cluster.Stdout, cluster.Stderr = &log, &log
	cluster.WaitDelay = 5 * time.Second
	must(t, cluster.Start())
	exited := make(chan error, 1)
	go func() { exited <- cluster.Wait() }()
	stopped := false
	t.Cleanup(func() {
		if stopped {
			return
		}
		_ = cluster.Process.Signal(syscall.SIGTERM) // Lets it stop its brokers.
		select {
		case <-exited:
		case <-time.After(30 * time.Second):
			_ = cluster.Process.Kill()
			<-exited
		}
	})
	for began := time.Now(); time.Since(began) < 2*time.Minute; time.Sleep(200 * time.Millisecond) {
		select {
		case err := <-exited:
			stopped = true
			t.Fatalf("the cluster ended: %v\n%s", err, log.String())
		default:
		}
		if info, err := os.Stat(ca); err != nil || info.Size() == 0 {
			continue
		}
		if f, err := readFixture(out); err == nil {
			return f
		}
	}
	t.Fatal("the cluster was not ready in two minutes")
	return nil
}

// The broker that dies is the only one the client was told of, and the one it
// reads from.
func TestFixtureTheSeedBrokerDies(t *testing.T) {
	scenario(t,
		"reconnect.survives_broker_loss",
		"reconnect.subscription_resumes_at_the_next_offset",
	)
	f := startCluster(t)
	noLeaks(t)
	f.severalBrokers(t)
	_, asking := f.connect(t)
	owners, err := asking.ShardOwners(within(t))
	must(t, err)
	doomed := owners[0].Addr
	if owners[0].Shard != 0 || !slices.Contains(f.Addrs, doomed) {
		t.Fatalf("no broker of %q owns shard 0: %+v", f.Addrs, owners)
	}
	_, stream := f.connectWith(t, seed(doomed))
	sub := subscribeShard(t, stream)
	run := rand.Text()
	last := publish(t, stream, run+" before")
	if ev := next(t, sub); offsetOf(t, ev) != last {
		t.Fatalf("got %d, want %d", offsetOf(t, ev), last)
	}
	must(t, brokerAt(t, doomed).Kill())
	recovers(t, 2*time.Minute, func() error { return send(t, stream, run+" after") })

	// An attempt that failed can have been written too, so the payload may come
	// more than once. Each offset comes once, and none is left out.
	ev := next(t, sub)
	if at := offsetOf(t, ev); string(ev.Payload) != run+" after" || at-ev.SkippedBefore != last+1 {
		t.Errorf("after %d came %q at %d, past %d without an event", last, ev.Payload, at, ev.SkippedBefore)
	}
}
