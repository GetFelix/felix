package felix

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"unicode/utf8"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// TokenProvider returns a fresh Felix token, usually by exchanging a longer
// lived credential for one.
//
// The client calls it when it is about to authenticate and holds no token, when
// its token is past two thirds of its life, or when a broker has just refused
// the token. An idle client does not call it. Calls run on their own goroutine,
// one at a time.
//
// When it fails, returns an empty token, or panics, the client keeps a token that
// is still valid. Without one, the call that needed it fails with [ErrAuth] and
// the provider's message.
//
// ctx ends after 30 seconds, when the connect fails, or once the client and
// everything opened from it are closed. A provider that ignores it holds on to
// its memory until it returns. It must not call the client it provides for,
// which is waiting for the token.
type TokenProvider func(ctx context.Context) (string, error)

func (p TokenProvider) source() *native.TokenSource {
	if p == nil {
		return nil
	}
	return native.NewTokenSource(p)
}

// checkTokens says why a tenant's token and provider cannot be used.
func checkTokens(what, token string, provider TokenProvider) error {
	if token == "" && provider == nil {
		return errors.New(what + " has neither a Token nor a TokenProvider")
	}
	if !utf8.ValidString(token) {
		return errors.New(what + ".Token is not text")
	}
	return native.CheckText(what+".Token", token)
}

// Identity is who a client acts as: see [Client.WithIdentity]. Printing, logging
// or JSON-encoding it hides the token.
type Identity struct {
	// Tenant is the tenant the token belongs to.
	Tenant string
	// Token is a Felix token, or [Lease.Token]. It is optional with a
	// TokenProvider, and then only the first one.
	Token string
	// TokenProvider returns fresh tokens. Without it the client cannot renew
	// Token.
	TokenProvider TokenProvider `json:"-"`
}

type redactedIdentity Identity

func (id Identity) redact() redactedIdentity {
	id.Token = redactToken(id.Token)
	return redactedIdentity(id)
}

func redactToken(token string) string {
	if token == "" {
		return ""
	}
	return "[redacted]"
}

// Format prints the Identity without its token.
func (id Identity) Format(f fmt.State, verb rune) {
	fmt.Fprintf(f, fmt.FormatString(f, verb), id.redact())
}

// LogValue logs the Identity without its token.
func (id Identity) LogValue() slog.Value { return slog.AnyValue(id.redact()) }

// MarshalJSON encodes the Identity without its token.
func (id Identity) MarshalJSON() ([]byte, error) { return json.Marshal(id.redact()) }

// WithIdentity makes a client that acts as id over c's connections, for a
// gateway that serves many users from one pool. Brokers check its requests
// against id's token alone. A refused token fails with [ErrAuth].
//
// Close it like any client. It keeps working after c is closed. Keep it open
// while subscriptions made from it are in use: once it is closed they cannot
// renew their token.
func (c *Client) WithIdentity(ctx context.Context, id Identity) (*Client, error) {
	op := "act as tenant " + id.Tenant
	err := native.CheckText("Identity.Tenant", id.Tenant)
	if id.Tenant == "" {
		err = errors.New("Identity.Tenant is empty")
	}
	if err == nil {
		err = checkTokens("Identity", id.Token, id.TokenProvider)
	}
	if err != nil {
		return nil, invalid(op, err.Error())
	}
	acting, failure := c.native.WithIdentity(ctx, id.Tenant, id.Token, id.TokenProvider.source())
	if failure != nil {
		return nil, newError(op, failure)
	}
	return &Client{native: acting}, nil
}

// Lease is a token that grants what the lease templates of the client that took
// a key name for that key. Use it as [Identity.Token]. Printing, logging or
// JSON-encoding it hides the token.
type Lease struct {
	Token string
	// ExpiresAt is when the token stops working.
	ExpiresAt time.Time
}

type redactedLease Lease

func (l Lease) redact() redactedLease {
	l.Token = redactToken(l.Token)
	return redactedLease(l)
}

// Format prints the Lease without its token.
func (l Lease) Format(f fmt.State, verb rune) {
	fmt.Fprintf(f, fmt.FormatString(f, verb), l.redact())
}

// LogValue logs the Lease without its token.
func (l Lease) LogValue() slog.Value { return slog.AnyValue(l.redact()) }

// MarshalJSON encodes the Lease without its token.
func (l Lease) MarshalJSON() ([]byte, error) { return json.Marshal(l.redact()) }

// LeaseWrite is the answer to a conditional write that asked for a lease.
type LeaseWrite struct {
	CacheWrite
	// Lease is nil when the write was not applied or the broker made no token.
	Lease *Lease
	// Refused is why an applied write has no Lease. The write stands.
	Refused string
}
