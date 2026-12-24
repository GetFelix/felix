package felix

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// Supports says what the broker in use can answer. A call it cannot answer fails
// with [ErrUnsupported] or [ErrFailed].
type Supports struct {
	// Inspect is for [Stream.InspectShard], [Cache.InspectShard] and
	// [Client.ListSubscriptions].
	Inspect bool
	// Topology is for [Client.Topology] and [Client.RefreshTopology].
	Topology bool
	// AckOnCommit says that the broker honors [Tuning.AckOnCommit].
	AckOnCommit bool
	// StreamShards is for [Stream.Routing].
	StreamShards bool
	// CacheShards is for [Cache.Shards].
	CacheShards bool
	// ShardOwners is for [Stream.ShardOwners] and [Cache.ShardOwners].
	ShardOwners bool
}

// Supports asks what the broker in use can answer.
func (c *Client) Supports(ctx context.Context) (Supports, error) {
	flags, failure := c.native.Supports(ctx)
	if failure != nil {
		return Supports{}, newError("ask what the broker supports", failure)
	}
	return Supports{
		Inspect:      flags&native.SupportsInspect != 0,
		Topology:     flags&native.SupportsTopology != 0,
		AckOnCommit:  flags&native.SupportsAckOnCommit != 0,
		StreamShards: flags&native.SupportsStreamShards != 0,
		CacheShards:  flags&native.SupportsCacheShards != 0,
		ShardOwners:  flags&native.SupportsShardOwners != 0,
	}, nil
}

// decode reads the JSON of a broker's answer.
func decode[T any](op string, answer native.Answer, failure *native.Failure) (T, error) {
	var out T
	if failure != nil {
		return out, newError(op, failure)
	}
	if err := json.Unmarshal(answer.JSON, &out); err != nil {
		return out, &Error{Op: op, Code: ErrFailed, Message: "the broker's answer cannot be read: " + err.Error()}
	}
	return out, nil
}

// Broker is a broker that clients can connect to.
type Broker struct {
	NodeID string `json:"node_id"`
	// Addr is host:port.
	Addr string `json:"addr"`
}

// Topology lists the brokers of the cluster. [Client.RefreshTopology] makes the
// client use them.
func (c *Client) Topology(ctx context.Context) ([]Broker, error) {
	answer, failure := c.native.Topology(ctx)
	return decode[[]Broker]("read the topology", answer, failure)
}

// RefreshTopology asks for the brokers of the cluster and adds them to the ones
// the client tries. It returns how many there are, which is 0 for a broker that
// is not in a cluster. [Config.Addrs] are always kept.
func (c *Client) RefreshTopology(ctx context.Context) (brokers int, err error) {
	n, failure := c.native.RefreshTopology(ctx)
	if failure != nil {
		return 0, newError("refresh the topology", failure)
	}
	return int(n), nil
}

// Endpoints lists the addresses the client tries: [Config.Addrs] and the brokers
// it learned of.
func (c *Client) Endpoints(ctx context.Context) ([]string, error) {
	addrs, failure := c.native.Endpoints(ctx)
	if failure != nil {
		return nil, newError("list the endpoints", failure)
	}
	out := make([]string, len(addrs))
	for i, addr := range addrs {
		out[i] = addr.HostPort
	}
	return out, nil
}

// Connections says how many connections the client has open to each broker, by
// address.
func (c *Client) Connections(ctx context.Context) (map[string]int, error) {
	addrs, failure := c.native.Connections(ctx)
	if failure != nil {
		return nil, newError("count the connections", failure)
	}
	out := make(map[string]int, len(addrs))
	for _, addr := range addrs {
		out[addr.HostPort] = addr.Connections
	}
	return out, nil
}

// shards asks for a shard count, and refuses the 0 of an unknown name.
func shards(ctx context.Context, client *native.Client, kind native.ShardKind, name *native.StreamName, label string) (uint32, error) {
	op := "count the shards of " + label
	n, failure := client.Shards(ctx, kind, name)
	if failure != nil {
		return 0, newError(op, failure)
	}
	if n == 0 {
		return 0, unknownName(op)
	}
	return uint32(n), nil
}

func unknownName(op string) *Error {
	return &Error{Op: op, Code: ErrNotFound, Message: "the broker does not know it"}
}

// Shards says how many shards the stream has.
func (s *Stream) Shards(ctx context.Context) (uint32, error) {
	if s.err != nil {
		return 0, invalid("count the shards of "+s.label, s.err.Error())
	}
	return shards(ctx, s.client, native.OfStream, &s.name, s.label)
}

// Shards says how many shards the cache has.
func (c *Cache) Shards(ctx context.Context) (uint32, error) {
	if c.err != nil {
		return 0, invalid("count the shards of "+c.label, c.err.Error())
	}
	return shards(ctx, c.client, native.OfCache, &c.name, c.label)
}

// RoutingMode is how a stream's keys map to its shards.
type RoutingMode int32

const (
	// RoutingModulo is the key's hash modulo the number of shards.
	RoutingModulo RoutingMode = 0
	// RoutingJumpHash is a jump consistent hash of the key's hash.
	RoutingJumpHash RoutingMode = 1
)

func (m RoutingMode) String() string {
	switch m {
	case RoutingModulo:
		return "modulo"
	case RoutingJumpHash:
		return "jump hash"
	}
	return fmt.Sprintf("RoutingMode(%d)", int32(m))
}

// Routing is how a stream spreads records over its shards.
type Routing struct {
	Shards uint32
	Mode   RoutingMode
}

// Routing asks how the stream spreads records over its shards.
func (s *Stream) Routing(ctx context.Context) (Routing, error) {
	op := "read the routing of " + s.label
	if s.err != nil {
		return Routing{}, invalid(op, s.err.Error())
	}
	routing, failure := s.client.Routing(ctx, &s.name)
	if failure != nil {
		return Routing{}, newError(op, failure)
	}
	if routing.Shards == 0 {
		return Routing{}, unknownName(op)
	}
	return Routing{routing.Shards, RoutingMode(routing.Mode)}, nil
}

// ShardOwner is the broker that serves a shard, as the broker that answered
// knows it. It can be out of date.
type ShardOwner struct {
	Shard uint32 `json:"shard"`
	// NodeID is empty when no broker serves the shard now, or when the broker
	// that answered is not in a cluster.
	NodeID string `json:"node_id,omitempty"`
	// Addr is host:port, or empty when the cluster has not been told.
	Addr string `json:"addr,omitempty"`
	// Generation grows each time the shard gets a new owner.
	Generation uint64 `json:"generation"`
	// Unavailable is why no broker serves the shard now.
	Unavailable string `json:"unavailable,omitempty"`
}

func shardOwners(ctx context.Context, client *native.Client, kind native.ShardKind, name *native.StreamName, label string) ([]ShardOwner, error) {
	answer, failure := client.ShardOwners(ctx, kind, name)
	return decode[[]ShardOwner]("find the shard owners of "+label, answer, failure)
}

// ShardOwners says which broker serves each shard of the stream.
func (s *Stream) ShardOwners(ctx context.Context) ([]ShardOwner, error) {
	if s.err != nil {
		return nil, invalid("find the shard owners of "+s.label, s.err.Error())
	}
	return shardOwners(ctx, s.client, native.OfStream, &s.name, s.label)
}

// ShardOwners says which broker serves each shard of the cache.
func (c *Cache) ShardOwners(ctx context.Context) ([]ShardOwner, error) {
	if c.err != nil {
		return nil, invalid("find the shard owners of "+c.label, c.err.Error())
	}
	return shardOwners(ctx, c.client, native.OfCache, &c.name, c.label)
}

// ShardInspection is what one broker knows of a shard. Pointers are nil and
// strings empty when the broker has nothing to say. A later broker can use words
// that are not listed here.
type ShardInspection struct {
	// NodeID is the broker that answered. It is empty outside a cluster.
	NodeID string `json:"node_id"`
	// Shards is how many shards the stream or cache has, or 0 when the broker
	// does not know it.
	Shards uint32 `json:"shards"`
	// Role is "leader", "follower" or "none".
	Role string `json:"role"`
	// Phase is "unassigned", "opening", "fencing", "active", "draining",
	// "closed" or "failed".
	Phase string `json:"phase"`
	// Serving says whether the broker takes writes for the shard now. If not,
	// Reason is why, and Detail the same in a sentence.
	Serving bool   `json:"serving"`
	Reason  string `json:"reason,omitempty"`
	Detail  string `json:"detail,omitempty"`
	// Generation is the one the broker holds the shard at.
	Generation *uint64 `json:"generation,omitempty"`
	// Assignment is the last one the broker received.
	Assignment *ShardAssignment `json:"assignment,omitempty"`
	// Fence is set while a new leader waits for its replicas.
	Fence *ShardFence `json:"fence,omitempty"`
	// Lease is what lets a leader take writes.
	Lease *BrokerLease `json:"lease,omitempty"`
	// Tail is the next offset in this broker's copy.
	Tail *uint64 `json:"tail,omitempty"`
	// Committed is the first offset that a majority does not hold yet, as the
	// leader knows it.
	Committed *uint64 `json:"committed,omitempty"`
	// AcceptedGeneration is the newest one this broker's copy took a leader at.
	AcceptedGeneration *uint64 `json:"accepted_generation,omitempty"`
	// Replicas are the others as the leader sees them. A follower lists none.
	Replicas []ShardReplica `json:"replicas,omitempty"`
	// Raft is this broker's part in the shard's Raft group.
	Raft *ShardRaft `json:"raft,omitempty"`
}

// ShardAssignment is who holds a shard.
type ShardAssignment struct {
	Generation uint64 `json:"generation"`
	Leader     string `json:"leader"`
	// Replicas are the node ids of the brokers with a copy, without the leader.
	Replicas []string `json:"replicas"`
	// Draining says that the leader was told to stop, so that the shard can
	// move to Successor.
	Draining  bool   `json:"draining,omitempty"`
	Successor string `json:"successor,omitempty"`
}

// ShardFence is how far a new leader is with telling its replicas.
type ShardFence struct {
	Took    []string `json:"took"`
	Pending []string `json:"pending"`
	// Attempts counts the ones in a row that left the shard closed.
	Attempts uint32 `json:"attempts"`
	// RetryInMS is when the next one starts.
	RetryInMS *uint64 `json:"retry_in_ms,omitempty"`
}

// BrokerLease is a broker's right to lead. It is not a [Lease] of a cache key.
type BrokerLease struct {
	Held        bool   `json:"held"`
	RemainingMS uint64 `json:"remaining_ms"`
}

// ShardReplica is one replica as the leader sees it.
type ShardReplica struct {
	NodeID string `json:"node_id"`
	// Role is "follower", or "learner" while it still copies the shard.
	Role string `json:"role"`
	// NextOffset is the next one the leader sends it, and Lag how many records
	// it is behind.
	NextOffset *uint64 `json:"next_offset,omitempty"`
	Lag        *uint64 `json:"lag,omitempty"`
	// Fence says whether it answered a new leader.
	Fence *bool `json:"fence,omitempty"`
	// State is "shipping", "stalled", "copying", "rebuilding", "halted" or
	// "fencing", and Halted is why it halted.
	State  string `json:"state"`
	Halted string `json:"halted,omitempty"`
}

// ShardRaft is a broker's part in a shard's Raft group.
type ShardRaft struct {
	Role      string   `json:"role"`
	Term      uint64   `json:"term"`
	Leader    string   `json:"leader,omitempty"`
	LastIndex *uint64  `json:"last_index,omitempty"`
	Committed *uint64  `json:"committed,omitempty"`
	Voters    []string `json:"voters,omitempty"`
	// Stopped is why the broker left the group for good.
	Stopped *RaftStop `json:"stopped,omitempty"`
}

// RaftStop is why a broker's part in a Raft group stopped.
type RaftStop struct {
	Term  uint64 `json:"term"`
	Error string `json:"error"`
}

func inspect(ctx context.Context, client *native.Client, kind native.ShardKind, name *native.StreamName, shard uint32, label string) (ShardInspection, error) {
	answer, failure := client.InspectShard(ctx, kind, name, shard)
	return decode[ShardInspection]("inspect "+label, answer, failure)
}

// InspectShard asks the broker in use what it knows of a shard. The question is
// not passed on to the shard's owner, so connect to each broker for its own
// answer. It needs the node.view permission on the cluster.
func (s *Stream) InspectShard(ctx context.Context, shard uint32) (ShardInspection, error) {
	if s.err != nil {
		return ShardInspection{}, invalid("inspect "+s.label, s.err.Error())
	}
	return inspect(ctx, s.client, native.OfStream, &s.name, shard, s.label)
}

// InspectShard is [Stream.InspectShard] for a shard of the cache.
func (c *Cache) InspectShard(ctx context.Context, shard uint32) (ShardInspection, error) {
	if c.err != nil {
		return ShardInspection{}, invalid("inspect "+c.label, c.err.Error())
	}
	return inspect(ctx, c.client, native.OfCache, &c.name, shard, c.label)
}

// SubscriptionFilter says which subscriptions [Client.ListSubscriptions] lists.
// The zero value lists all of them, and each field that is set narrows the list.
type SubscriptionFilter struct {
	Tenant, Namespace, Stream string
	Shard                     *uint32
	// Principal is who subscribed: the subject of the token.
	Principal string
	// Dropping lists only subscriptions that have lost records.
	Dropping bool
}

// PageRequest says which part of a list to return. The zero value is the first
// page.
type PageRequest struct {
	// Cursor is the NextCursor of the page before.
	Cursor string
	// Limit is the most to return at once. 0 is the broker's default of 100,
	// and the broker returns 1000 at most.
	Limit uint32
}

// SubscriptionPage is a part of the list of subscriptions.
type SubscriptionPage struct {
	// NodeID is the broker that answered. It is empty outside a cluster.
	NodeID        string
	Subscriptions []SubscriptionInfo
	// NextCursor is where the next page starts, or empty on the last one.
	NextCursor string
}

// SubscriptionInfo is one subscription as the broker that serves it sees it.
type SubscriptionInfo struct {
	Tenant    string `json:"tenant_id"`
	Namespace string `json:"namespace"`
	Stream    string `json:"stream"`
	Shard     uint32 `json:"shard"`
	// SubscriberID is unique in the shard, and SubscriptionID in the
	// connection.
	SubscriberID   uint64  `json:"subscriber_id"`
	SubscriptionID *uint64 `json:"subscription_id,omitempty"`
	// Connection and Peer are the connection's id and remote address. They are
	// not set for a subscriber inside the broker.
	Connection *uint64 `json:"connection,omitempty"`
	Peer       string  `json:"peer,omitempty"`
	Principal  string  `json:"principal,omitempty"`
	// Policy is what happens when the queue is full: "block", "drop_new" or
	// "drop_old".
	Policy string `json:"policy"`
	// Depth is how many batches wait in the queue, and Capacity how many fit.
	Depth    uint64 `json:"depth"`
	Capacity uint64 `json:"capacity"`
	// Dropped is how many records did not fit.
	Dropped uint64 `json:"dropped"`
	// Position is the offset after the last one sent. It is nil before the first
	// and for a stream in memory.
	Position *uint64 `json:"position,omitempty"`
	// Tail is the shard's next offset.
	Tail  uint64 `json:"tail"`
	AgeMS uint64 `json:"age_ms"`
}

// ListSubscriptions lists the subscriptions that the broker in use serves. Like
// [Stream.InspectShard] it speaks for that broker only, and needs the node.view
// permission on the cluster.
func (c *Client) ListSubscriptions(ctx context.Context, filter SubscriptionFilter, request PageRequest) (SubscriptionPage, error) {
	const op = "list subscriptions"
	for _, text := range []struct{ name, value string }{
		{"SubscriptionFilter.Tenant", filter.Tenant}, {"SubscriptionFilter.Namespace", filter.Namespace},
		{"SubscriptionFilter.Stream", filter.Stream}, {"SubscriptionFilter.Principal", filter.Principal},
		{"PageRequest.Cursor", request.Cursor},
	} {
		if err := native.CheckText(text.name, text.value); err != nil {
			return SubscriptionPage{}, invalid(op, err.Error())
		}
	}
	answer, failure := c.native.ListSubscriptions(ctx, &native.SubscriptionFilter{
		Tenant: filter.Tenant, Namespace: filter.Namespace, Stream: filter.Stream, Principal: filter.Principal,
		Shard: filter.Shard, Dropping: filter.Dropping,
	}, request.Limit, request.Cursor)
	page, err := decode[struct {
		NodeID        string             `json:"node_id"`
		Subscriptions []SubscriptionInfo `json:"subscriptions"`
	}](op, answer, failure)
	if err != nil {
		return SubscriptionPage{}, err
	}
	return SubscriptionPage{page.NodeID, page.Subscriptions, answer.NextCursor}, nil
}
