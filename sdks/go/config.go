package felix

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"time"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// Config says how to connect. Addrs, Tenant and either Token or TokenProvider are
// required, and the zero value of everything else is the default.
type Config struct {
	// Addrs are brokers as host:port. One reachable broker is enough: the
	// client discovers the rest of the cluster.
	Addrs []string
	// Tenant is the tenant the token belongs to.
	Tenant string
	// Token is a Felix token. The client cannot renew it: streams opened
	// after it expires, including those a reconnect opens, are refused. Set
	// TokenProvider to outlive it. Token is then only the first one, and
	// optional.
	//
	// Printing, logging or JSON-encoding a Config hides it. fmt cannot do so
	// for a Config held in an unexported field of another struct.
	Token string
	// TokenProvider returns fresh tokens.
	TokenProvider TokenProvider `json:"-"`

	// ServerName is the name the broker's certificate must carry. The default
	// is "localhost". TLS is always on and always verified.
	ServerName string
	// CAFile is a PEM file of certificate authorities to trust instead of the
	// system's.
	CAFile string
	// ClientCertFile and ClientKeyFile are PEM files for a broker that
	// requires a client certificate. Set both or neither.
	ClientCertFile string
	ClientKeyFile  string

	// Publishers asks for each event's [Event.Publisher].
	Publishers bool
	// Timestamps asks for each event's [Event.Timestamp].
	Timestamps bool
	// DisableRecordHeaders stops the client asking for record keys and
	// headers.
	DisableRecordHeaders bool

	// Reconnect bounds the client's own retries.
	Reconnect ReconnectConfig
	// Tuning changes queue sizes, pools and transport limits.
	Tuning Tuning
}

// ReconnectConfig bounds how long a call keeps trying to reach a broker.
type ReconnectConfig struct {
	// Attempts is how many times a call tries every known broker. Zero is the
	// default, 5, and then a call whose shard has no leader ready is also
	// retried for 30 s, however many attempts that takes. Any other number is
	// exact.
	Attempts uint32
	// Deadline bounds one call across its attempts. Default none.
	Deadline time.Duration
	// Backoff is the longest first wait between attempts. It doubles up to
	// MaxBackoff. The defaults are 200 ms and 2 s.
	Backoff    time.Duration
	MaxBackoff time.Duration
}

// QueuePolicy is what a subscription does when its client-side queue is full.
type QueuePolicy int32

const (
	// QueueDefault is QueueDropNew.
	QueueDefault QueuePolicy = 0
	// QueueBlock stops reading from the broker until there is room.
	QueueBlock QueuePolicy = 1
	// QueueDropNew drops the arriving event. On a durable stream the client
	// then resubscribes and reads it again. On an in-memory stream the
	// event is gone, and the subscription ends with [ErrDropped].
	QueueDropNew QueuePolicy = 2
)

// PublishSharding is how publishes spread over the client's publish streams.
type PublishSharding int32

const (
	// ShardingDefault is ShardingHashStream.
	ShardingDefault PublishSharding = 0
	// ShardingHashStream keeps a stream's publishes on one connection.
	ShardingHashStream PublishSharding = 1
	// ShardingRoundRobin rotates, so publishes to one stream can reach the
	// broker out of order.
	ShardingRoundRobin PublishSharding = 2
)

// Tuning holds settings most programs leave alone. Zero is the default, given
// in parentheses.
type Tuning struct {
	// AckOnCommit asks brokers to acknowledge after the write, with its offset.
	AckOnCommit bool
	// QueuePolicy applies to each subscription's client-side queue.
	QueuePolicy QueuePolicy
	// ClientQueueCapacity is events per client-side queue (256).
	ClientQueueCapacity uint32
	// BrokerQueueCapacity is batches in the broker's queue for a subscription
	// (the stream's default). The broker may grant less.
	BrokerQueueCapacity uint32

	PublishSharding       PublishSharding
	PublishConnPool       uint32 // Connections for publishes (4).
	PublishStreamsPerConn uint32 // Publish streams per connection (2).
	PublishQueueDepth     uint32 // Publishes queued per publish stream (64).
	PublishShardStreams   uint32 // Streams per broker for single shards (4).
	NoPublishShardStreams bool   // Use only the pool.
	PublishInflightBytes  uint64 // Unanswered publish bytes, client-wide (4 MiB).

	CacheConnPool         uint32 // Connections for caches (8).
	CacheStreamsPerConn   uint32 // Cache streams per connection (4).
	EventConnPool         uint32 // Connections for subscriptions (8).
	EventRouterMaxPending uint32 // Unclaimed event streams per connection (16384).
	ClusterConnPool       uint32 // Connections to one broker (8).
	ClusterStreamsPerConn uint32 // Streams before another connection opens (1024).

	MaxFrameBytes         uint64 // Largest frame read (16 MiB).
	EventConnRecvWindow   uint64 // QUIC windows, in bytes (256 MiB per connection,
	EventStreamRecvWindow uint64 // 64 MiB per stream).
	EventSendWindow       uint64
	CacheConnRecvWindow   uint64
	CacheStreamRecvWindow uint64
	CacheSendWindow       uint64

	ConnectTimeout time.Duration // One connection attempt (10 s).
	FinishTimeout  time.Duration // Flushing a closing producer (60 s).
}

// redacted has the fields of a Config and none of its methods.
type redacted Config

func (cfg Config) redact() redacted {
	cfg.Token = redactToken(cfg.Token)
	return redacted(cfg)
}

// Format prints the Config without its token.
func (cfg Config) Format(f fmt.State, verb rune) {
	fmt.Fprintf(f, fmt.FormatString(f, verb), cfg.redact())
}

// LogValue logs the Config without its token.
func (cfg Config) LogValue() slog.Value { return slog.AnyValue(cfg.redact()) }

// MarshalJSON encodes the Config without its token.
func (cfg Config) MarshalJSON() ([]byte, error) { return json.Marshal(cfg.redact()) }

func (cfg *Config) native() (*native.Config, error) {
	if len(cfg.Addrs) == 0 {
		return nil, fmt.Errorf("Config.Addrs is empty")
	}
	if cfg.Tenant == "" {
		return nil, fmt.Errorf("Config.Tenant is empty")
	}
	if err := checkTokens("Config", cfg.Token, cfg.TokenProvider); err != nil {
		return nil, err
	}
	addrs := strings.Join(cfg.Addrs, ",")
	for _, text := range []struct{ what, value string }{
		{"Config.Addrs", addrs},
		{"Config.Tenant", cfg.Tenant},
		{"Config.ServerName", cfg.ServerName},
		{"Config.CAFile", cfg.CAFile},
		{"Config.ClientCertFile", cfg.ClientCertFile},
		{"Config.ClientKeyFile", cfg.ClientKeyFile},
	} {
		if err := native.CheckText(text.what, text.value); err != nil {
			return nil, err
		}
	}
	t := &cfg.Tuning
	out := &native.Config{
		Addrs: addrs, Tenant: cfg.Tenant, Token: cfg.Token,
		ServerName: cfg.ServerName, CAFile: cfg.CAFile,
		ClientCertFile: cfg.ClientCertFile, ClientKeyFile: cfg.ClientKeyFile,
		Publishers: cfg.Publishers, Timestamps: cfg.Timestamps,
		DisableRecordHeaders:  cfg.DisableRecordHeaders,
		ReconnectAttempts:     cfg.Reconnect.Attempts,
		AckOnCommit:           t.AckOnCommit,
		NoPublishShardStreams: t.NoPublishShardStreams,
		ClientQueuePolicy:     int32(t.QueuePolicy),
		PublishSharding:       int32(t.PublishSharding),
		ClientQueueCapacity:   t.ClientQueueCapacity,
		BrokerQueueCapacity:   t.BrokerQueueCapacity,
		PublishConnPool:       t.PublishConnPool,
		PublishStreamsPerConn: t.PublishStreamsPerConn,
		PublishQueueDepth:     t.PublishQueueDepth,
		PublishShardStreams:   t.PublishShardStreams,
		CacheConnPool:         t.CacheConnPool,
		CacheStreamsPerConn:   t.CacheStreamsPerConn,
		EventConnPool:         t.EventConnPool,
		ClusterConnPool:       t.ClusterConnPool,
		ClusterStreamsPerConn: t.ClusterStreamsPerConn,
		EventRouterMaxPending: t.EventRouterMaxPending,
		PublishInflightBytes:  t.PublishInflightBytes,
		MaxFrameBytes:         t.MaxFrameBytes,
		EventConnRecvWindow:   t.EventConnRecvWindow,
		EventStreamRecvWindow: t.EventStreamRecvWindow,
		EventSendWindow:       t.EventSendWindow,
		CacheConnRecvWindow:   t.CacheConnRecvWindow,
		CacheStreamRecvWindow: t.CacheStreamRecvWindow,
		CacheSendWindow:       t.CacheSendWindow,
	}
	for _, d := range []struct {
		what string
		from time.Duration
		to   *uint64
	}{
		{"Config.Reconnect.Deadline", cfg.Reconnect.Deadline, &out.ReconnectDeadlineMS},
		{"Config.Reconnect.Backoff", cfg.Reconnect.Backoff, &out.ReconnectBackoffMS},
		{"Config.Reconnect.MaxBackoff", cfg.Reconnect.MaxBackoff, &out.ReconnectMaxBackoffMS},
		{"Config.Tuning.ConnectTimeout", t.ConnectTimeout, &out.ConnectTimeoutMS},
		{"Config.Tuning.FinishTimeout", t.FinishTimeout, &out.FinishTimeoutMS},
	} {
		ms, err := millis(d.what, d.from)
		if err != nil {
			return nil, err
		}
		*d.to = ms
	}
	return out, nil
}

// millis rounds up, so that a duration below a millisecond does not become 0,
// which means the default or no limit.
func millis(what string, d time.Duration) (uint64, error) {
	if d < 0 {
		return 0, fmt.Errorf("%s is negative", what)
	}
	return uint64(math.Ceil(float64(d) / float64(time.Millisecond))), nil
}
