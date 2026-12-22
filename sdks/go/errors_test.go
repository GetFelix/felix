package felix

import (
	"context"
	"errors"
	"fmt"
	"testing"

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
	if !errors.As(err, &e) || e.Code != ErrOutcomeUnknown || e.Retry() != RetryIfIdempotent {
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
		if got := (&Error{Code: code}).Retry(); got != want {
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
