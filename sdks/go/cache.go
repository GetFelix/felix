package felix

import (
	"context"
	"time"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// Cache is a named cache on a [Client]: keys with values, which can expire, and
// counters. The library routes each key to the shard that holds it.
type Cache struct {
	client *native.Client
	name   native.StreamName
	label  string
	err    error
}

// Cache names a cache. It does not contact the broker, holds no resources, and
// works only while c is open.
func (c *Client) Cache(tenant, namespace, name string) *Cache {
	native, err := native.NewStreamName(tenant, namespace, name)
	return &Cache{client: c.native, name: native, err: err, label: "cache " + tenant + "/" + namespace + "/" + name}
}

func (c *Cache) check(op, key string) error {
	err := c.err
	if err == nil {
		err = native.CheckText("key", key)
	}
	if err != nil {
		return invalid(op, err.Error())
	}
	return nil
}

func (c *Cache) read(ctx context.Context, op string, how native.CacheRead, key string) (native.Entry, error) {
	op += c.label
	if err := c.check(op, key); err != nil {
		return native.Entry{}, err
	}
	entry, failure := c.client.ReadCache(ctx, &c.name, how, key)
	if failure != nil {
		return native.Entry{}, newError(op, failure)
	}
	return entry, nil
}

// Get returns key's value. ok is false when there is none.
func (c *Cache) Get(ctx context.Context, key string) (value []byte, ok bool, err error) {
	entry, err := c.read(ctx, "get from ", native.CacheGet, key)
	return entry.Value, entry.Found, err
}

// GetVersion is Get with the entry's version, for [Cache.PutIfVersion] and
// [Cache.DeleteIfVersion].
func (c *Cache) GetVersion(ctx context.Context, key string) (value []byte, version uint64, ok bool, err error) {
	entry, err := c.read(ctx, "get from ", native.CacheGetVersioned, key)
	return entry.Value, entry.Version, entry.Found, err
}

// Put stores value under key for ttl. A ttl of 0 is for ever. A put is safe to
// repeat after an error that matches [ErrOutcomeUnknown].
func (c *Cache) Put(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	op := "put to " + c.label
	if err := c.check(op, key); err != nil {
		return err
	}
	ttlMS, err := millis("the ttl", ttl)
	if err != nil {
		return invalid(op, err.Error())
	}
	if failure := c.client.PutCache(ctx, &c.name, key, value, ttlMS); failure != nil {
		return newError(op, failure)
	}
	return nil
}

// Delete removes key and returns the value it had. ok is false when there was
// none.
func (c *Cache) Delete(ctx context.Context, key string) (value []byte, ok bool, err error) {
	entry, err := c.read(ctx, "delete from ", native.CacheDelete, key)
	return entry.Value, entry.Found, err
}

// CacheWrite is the answer to a conditional write.
type CacheWrite struct {
	// Applied is false when the condition did not hold and nothing changed.
	Applied bool
	version native.Offset
}

// Version is the key's version after the call: the new one when it was applied,
// and the one that got in the way when not. ok is false when the broker did not
// report one.
func (w CacheWrite) Version() (version uint64, ok bool) { return w.version.N, w.version.Valid }

// PutIfAbsent stores value only if key has no entry.
func (c *Cache) PutIfAbsent(ctx context.Context, key string, value []byte, ttl time.Duration) (CacheWrite, error) {
	return c.putIf(ctx, key, value, ttl, nil)
}

// PutIfVersion stores value only if key's entry is at version.
func (c *Cache) PutIfVersion(ctx context.Context, key string, value []byte, ttl time.Duration, version uint64) (CacheWrite, error) {
	return c.putIf(ctx, key, value, ttl, &version)
}

func (c *Cache) putIf(ctx context.Context, key string, value []byte, ttl time.Duration, version *uint64) (CacheWrite, error) {
	op, ttlMS, err := c.checkPutIf(key, ttl)
	if err != nil {
		return CacheWrite{}, err
	}
	applied, failure := c.client.PutCacheIf(ctx, &c.name, key, value, ttlMS, version)
	if failure != nil {
		return CacheWrite{}, newError(op, failure)
	}
	return CacheWrite{applied.Applied, applied.Version}, nil
}

func (c *Cache) checkPutIf(key string, ttl time.Duration) (op string, ttlMS uint64, err error) {
	op = "conditional put to " + c.label
	if err := c.check(op, key); err != nil {
		return op, 0, err
	}
	ttlMS, err = millis("the ttl", ttl)
	if err != nil {
		return op, 0, invalid(op, err.Error())
	}
	return op, ttlMS, nil
}

// PutIfAbsentLease is [Cache.PutIfAbsent] that also asks for a [Lease]. Whoever
// writes the key holds the lease, and proves it with the token.
func (c *Cache) PutIfAbsentLease(ctx context.Context, key string, value []byte, ttl time.Duration) (LeaseWrite, error) {
	return c.putIfLease(ctx, key, value, ttl, nil)
}

// PutIfVersionLease is [Cache.PutIfVersion] that also asks for a [Lease]. To
// renew a lease, write at the version it was taken at.
func (c *Cache) PutIfVersionLease(ctx context.Context, key string, value []byte, ttl time.Duration, version uint64) (LeaseWrite, error) {
	return c.putIfLease(ctx, key, value, ttl, &version)
}

func (c *Cache) putIfLease(ctx context.Context, key string, value []byte, ttl time.Duration, version *uint64) (LeaseWrite, error) {
	op, ttlMS, err := c.checkPutIf(key, ttl)
	if err != nil {
		return LeaseWrite{}, err
	}
	leased, failure := c.client.PutCacheIfLease(ctx, &c.name, key, value, ttlMS, version)
	if failure != nil {
		return LeaseWrite{}, newError(op, failure)
	}
	write := LeaseWrite{CacheWrite: CacheWrite{leased.Applied.Applied, leased.Version}, Refused: leased.Refused}
	if leased.Token != "" {
		write.Lease = &Lease{Token: leased.Token, ExpiresAt: time.Unix(int64(leased.ExpiresAt), 0)}
	}
	return write, nil
}

// DeleteIfVersion removes key only if its entry is at version.
func (c *Cache) DeleteIfVersion(ctx context.Context, key string, version uint64) (CacheWrite, error) {
	op := "conditional delete from " + c.label
	if err := c.check(op, key); err != nil {
		return CacheWrite{}, err
	}
	applied, failure := c.client.DeleteCacheIf(ctx, &c.name, key, version)
	if failure != nil {
		return CacheWrite{}, newError(op, failure)
	}
	return CacheWrite{applied.Applied, applied.Version}, nil
}

// AddCounter adds delta to the counter under key, which begins at 0, and
// returns the new value. After an error that matches [ErrOutcomeUnknown] the
// add may have counted: read the counter before adding again.
func (c *Cache) AddCounter(ctx context.Context, key string, delta int64) (int64, error) {
	value, _, err := c.counter(ctx, "add to a counter in ", key, &delta)
	return value, err
}

// Counter returns the counter under key. ok is false when there is none.
func (c *Cache) Counter(ctx context.Context, key string) (value int64, ok bool, err error) {
	return c.counter(ctx, "read a counter in ", key, nil)
}

func (c *Cache) counter(ctx context.Context, op, key string, delta *int64) (int64, bool, error) {
	op += c.label
	if err := c.check(op, key); err != nil {
		return 0, false, err
	}
	counter, failure := c.client.Counter(ctx, &c.name, key, delta)
	if failure != nil {
		return 0, false, newError(op, failure)
	}
	return counter.Value, counter.Found, nil
}
