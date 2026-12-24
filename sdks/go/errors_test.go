package felix

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

func TestErrorMatchesItsCodeAndItsCause(t *testing.T) {
	var err error = newError("publish to t/n/s", &native.Failure{
		Status: int32(ErrOutcomeUnknown), Message: "maybe", Context: context.DeadlineExceeded,
	})
	err = fmt.Errorf("saving the order: %w", err)

	for _, target := range []error{ErrOutcomeUnknown, context.DeadlineExceeded} {
		if !errors.Is(err, target) {
			t.Errorf("%v does not match %v", err, target)
		}
	}
	for _, target := range []error{ErrConnection, ErrClosed, context.Canceled} {
		if errors.Is(err, target) {
			t.Errorf("%v matches %v", err, target)
		}
	}
	var e *Error
	if !errors.As(err, &e) || e.Code != ErrOutcomeUnknown {
		t.Errorf("errors.As gave %+v", e)
	}
	const want = "saving the order: felix: publish to t/n/s: outcome unknown: maybe: context deadline exceeded"
	if err.Error() != want {
		t.Errorf("got  %q\nwant %q", err, want)
	}
}

func TestRetryClasses(t *testing.T) {
	for code, want := range map[Code]Retry{
		ErrConnection:        RetryNow,
		ErrShardUnavailable:  RetryNow,
		ErrOverloaded:        RetryAfterPause,
		ErrOutcomeUnknown:    RetryIfIdempotent,
		ErrAuth:              RetryFatal,
		ErrNotFound:          RetryFatal,
		ErrCursor:            RetryFatal,
		ErrSubscriptionEnded: RetryFatal,
		Code(999):            RetryFatal,
	} {
		if got, _ := (&Error{Code: code}).Retry(); got != want {
			t.Errorf("%v: got %v, want %v", code, got, want)
		}
	}
}

func TestConfigIsChecked(t *testing.T) {
	good := Config{Addrs: []string{"a:1", "b:2"}, Tenant: "t", Token: "k"}
	for name, change := range map[string]func(*Config){
		"no address":        func(c *Config) { c.Addrs = nil },
		"no tenant":         func(c *Config) { c.Tenant = "" },
		"no token":          func(c *Config) { c.Token = "" },
		"NUL in the token":  func(c *Config) { c.Token = "k\x00x" },
		"NUL in a path":     func(c *Config) { c.CAFile = "ca\x00.pem" },
		"negative duration": func(c *Config) { c.Reconnect.Backoff = -1 },
	} {
		cfg := good
		change(&cfg)
		if _, err := Connect(t.Context(), cfg); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: got %v", name, err)
		}
	}

	good.Reconnect.Deadline = 1 // A nanosecond must not turn into "no deadline".
	out, err := good.native()
	if err != nil || out.Addrs != "a:1,b:2" || out.ReconnectDeadlineMS != 1 {
		t.Errorf("got %+v, %v", out, err)
	}
}

func TestTheTokenIsNotPrinted(t *testing.T) {
	const secret = "s3cret-token"
	provider := func(context.Context) (string, error) { return secret, nil }
	id := Identity{Tenant: "acme", Token: secret, TokenProvider: provider}
	lease := Lease{Token: secret, ExpiresAt: time.Unix(1, 0)}
	cfg := Config{Addrs: []string{"broker:5000"}, Tenant: "acme", Token: secret, TokenProvider: provider}
	type service struct{ Felix Config }

	var out bytes.Buffer
	for _, value := range []any{cfg, &cfg, service{cfg}, &service{cfg}, []Config{cfg},
		id, &id, []Identity{id}, lease, &lease, LeaseWrite{Lease: &lease}, []Lease{lease}} {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q"} {
			fmt.Fprintf(&out, verb+"\n", value)
		}
		fmt.Fprintln(&out, value)
		slog.New(slog.NewTextHandler(&out, nil)).Info("starting", "config", value)
		slog.New(slog.NewJSONHandler(&out, nil)).Info("starting", "config", value)
		if err := json.NewEncoder(&out).Encode(value); err != nil {
			t.Fatal(err)
		}
	}
	if strings.Contains(out.String(), secret) {
		t.Errorf("the token is in:\n%s", out.String())
	}
	if n := strings.Count(out.String(), "acme"); n < 40 {
		t.Errorf("the rest of the Config is printed %d times in:\n%s", n, out.String())
	}

	// Reading a Config from JSON still works.
	var read Config
	if err := json.Unmarshal([]byte(`{"Tenant":"acme","Token":"s3cret-token"}`), &read); err != nil || read.Token != secret {
		t.Error(err, read)
	}
}
