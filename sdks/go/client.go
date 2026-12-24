package felix

import (
	"context"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// Client is a connection to a Felix cluster. It follows shards as they move and
// reconnects by itself, so a program normally keeps one for its lifetime.
type Client struct {
	native *native.Client
}

// Connect opens a client. Close it when done.
func Connect(ctx context.Context, cfg Config) (*Client, error) {
	settings, err := cfg.native()
	if err != nil {
		return nil, invalid("connect", err.Error())
	}
	c, failure := native.Connect(ctx, settings, cfg.TokenProvider.source())
	if failure != nil {
		return nil, newError("connect", failure)
	}
	return &Client{native: c}, nil
}

// Close closes the client. Calls in progress return an error that matches
// [ErrClosed], and [ErrOutcomeUnknown] too for a publish that may have been
// sent. Subscriptions made from the client keep working until they are closed.
//
// Records published with [AckNone] that are still queued are dropped. Call
// [Client.Flush] first to keep them.
//
// Close can take a few seconds while the library stops. It always returns nil.
func (c *Client) Close() error {
	c.native.Close()
	return nil
}

// Flush waits until every publish already made has been sent and, if it asked
// for one, acknowledged. Call it before Close after publishing with [AckNone],
// which still gets no answer: Flush says the records were sent, not accepted.
//
// Flush ends publishing. Later publishes on c fail, and everything else keeps
// working. If ctx ends first, queued records may be lost.
func (c *Client) Flush(ctx context.Context) error {
	if failure := c.native.Flush(ctx); failure != nil {
		return newError("flush", failure)
	}
	return nil
}

// Stream names a stream to publish to or subscribe to. It does not contact the
// broker, holds no resources, and works only while c is open.
func (c *Client) Stream(tenant, namespace, name string) *Stream {
	native, err := native.NewStreamName(tenant, namespace, name)
	return &Stream{client: c.native, name: native, err: err, label: tenant + "/" + namespace + "/" + name}
}
