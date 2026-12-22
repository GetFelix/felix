package native

// #include <stdlib.h>
// #include "bridge.h"
import "C"

import (
	"context"
	"fmt"
	"strings"
	"unsafe"
)

// Config is FelixConnectOptions and the arguments beside it, in the ABI's
// units. Zero values are the library's defaults. The strings hold no NUL.
type Config struct {
	Addrs, Tenant, Token, ServerName, CAFile string
	ClientCertFile, ClientKeyFile            string

	Publishers, Timestamps, DisableRecordHeaders bool
	AckOnCommit, NoPublishShardStreams           bool

	ReconnectAttempts                                              uint32
	ReconnectDeadlineMS, ReconnectBackoffMS, ReconnectMaxBackoffMS uint64

	ClientQueuePolicy, PublishSharding       int32
	ClientQueueCapacity, BrokerQueueCapacity uint32

	PublishConnPool, PublishStreamsPerConn, PublishQueueDepth uint32
	PublishShardStreams, CacheConnPool, CacheStreamsPerConn   uint32
	EventConnPool, ClusterConnPool, ClusterStreamsPerConn     uint32
	EventRouterMaxPending                                     uint32

	PublishInflightBytes, MaxFrameBytes                         uint64
	EventConnRecvWindow, EventStreamRecvWindow, EventSendWindow uint64
	CacheConnRecvWindow, CacheStreamRecvWindow, CacheSendWindow uint64
	ConnectTimeoutMS, FinishTimeoutMS                           uint64
}

// Client owns a connection to a cluster.
type Client struct{ *Handle }

// Connect opens a client.
func Connect(ctx context.Context, cfg *Config) (*Client, *Failure) {
	var owned []unsafe.Pointer
	defer func() {
		for _, p := range owned {
			C.free(p)
		}
	}()
	// Null for an empty string, which the ABI reads as not given.
	str := func(s string) *C.char {
		if s == "" {
			return nil
		}
		p := C.CString(s)
		owned = append(owned, unsafe.Pointer(p))
		return p
	}
	options := C.FelixConnectOptions{
		size:                      C.sizeof_FelixConnectOptions,
		publishers:                C.bool(cfg.Publishers),
		timestamps:                C.bool(cfg.Timestamps),
		reconnect_attempts:        C.uint32_t(cfg.ReconnectAttempts),
		reconnect_deadline_ms:     C.uint64_t(cfg.ReconnectDeadlineMS),
		reconnect_backoff_ms:      C.uint64_t(cfg.ReconnectBackoffMS),
		reconnect_max_backoff_ms:  C.uint64_t(cfg.ReconnectMaxBackoffMS),
		client_cert_file:          str(cfg.ClientCertFile),
		client_key_file:           str(cfg.ClientKeyFile),
		disable_record_headers:    C.bool(cfg.DisableRecordHeaders),
		ack_on_commit:             C.bool(cfg.AckOnCommit),
		no_publish_shard_streams:  C.bool(cfg.NoPublishShardStreams),
		client_sub_queue_policy:   C.FelixSubQueuePolicy(cfg.ClientQueuePolicy),
		publish_sharding:          C.FelixPublishSharding(cfg.PublishSharding),
		client_sub_queue_capacity: C.uint32_t(cfg.ClientQueueCapacity),
		broker_sub_queue_capacity: C.uint32_t(cfg.BrokerQueueCapacity),
		publish_conn_pool:         C.uint32_t(cfg.PublishConnPool),
		publish_streams_per_conn:  C.uint32_t(cfg.PublishStreamsPerConn),
		publish_queue_depth:       C.uint32_t(cfg.PublishQueueDepth),
		publish_shard_streams:     C.uint32_t(cfg.PublishShardStreams),
		cache_conn_pool:           C.uint32_t(cfg.CacheConnPool),
		cache_streams_per_conn:    C.uint32_t(cfg.CacheStreamsPerConn),
		event_conn_pool:           C.uint32_t(cfg.EventConnPool),
		cluster_conn_pool:         C.uint32_t(cfg.ClusterConnPool),
		cluster_streams_per_conn:  C.uint32_t(cfg.ClusterStreamsPerConn),
		event_router_max_pending:  C.uint32_t(cfg.EventRouterMaxPending),
		publish_inflight_bytes:    C.uint64_t(cfg.PublishInflightBytes),
		max_frame_bytes:           C.uint64_t(cfg.MaxFrameBytes),
		event_conn_recv_window:    C.uint64_t(cfg.EventConnRecvWindow),
		event_stream_recv_window:  C.uint64_t(cfg.EventStreamRecvWindow),
		event_send_window:         C.uint64_t(cfg.EventSendWindow),
		cache_conn_recv_window:    C.uint64_t(cfg.CacheConnRecvWindow),
		cache_stream_recv_window:  C.uint64_t(cfg.CacheStreamRecvWindow),
		cache_send_window:         C.uint64_t(cfg.CacheSendWindow),
		connect_timeout_ms:        C.uint64_t(cfg.ConnectTimeoutMS),
		finish_timeout_ms:         C.uint64_t(cfg.FinishTimeoutMS),
	}
	addrs, tenant, token := str(cfg.Addrs), str(cfg.Tenant), str(cfg.Token)
	serverName, caFile := str(cfg.ServerName), str(cfg.CAFile)

	h, failure := invoke[*Handle](ctx, nil, func(_ unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		return C.felixgo_connect(addrs, tenant, token, serverName, caFile, &options, cancel, call, err)
	})
	if failure != nil {
		return nil, failure
	}
	return &Client{h}, nil
}

//export felixgoOnConnect
func felixgoOnConnect(call C.uintptr_t, err *C.felixgo_error, client *C.FelixClient) {
	var h *Handle
	if client != nil {
		h = newHandle(unsafe.Pointer(client), func(p unsafe.Pointer) {
			C.felix_client_free((*C.FelixClient)(p))
		})
	}
	complete(call, err, h)
}

// Flush waits for every publish already made to be sent, and ends publishing.
func (c *Client) Flush(ctx context.Context) *Failure {
	_, failure := invoke[struct{}](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		return C.felixgo_flush((*C.FelixClient)(ptr), cancel, call, err)
	})
	return failure
}

// StreamName is a stream's tenant, namespace and name as C strings end to end
// in Go memory, so that a publish does not allocate them again.
type StreamName struct {
	text       []byte
	ns, stream int
}

// NewStreamName refuses a NUL, which would end the C string early and name a
// different stream.
func NewStreamName(tenant, ns, stream string) (StreamName, error) {
	for _, part := range []struct{ what, s string }{{"tenant", tenant}, {"namespace", ns}, {"stream", stream}} {
		if err := CheckText(part.what, part.s); err != nil {
			return StreamName{}, err
		}
	}
	return StreamName{
		text:   []byte(tenant + "\x00" + ns + "\x00" + stream + "\x00"),
		ns:     len(tenant) + 1,
		stream: len(tenant) + 1 + len(ns) + 1,
	}, nil
}

// CheckText refuses a string that C would read as a shorter one.
func CheckText(what, s string) error {
	if strings.IndexByte(s, 0) >= 0 {
		return fmt.Errorf("the %s contains a NUL character", what)
	}
	return nil
}

func (n *StreamName) pointers() (tenant, ns, stream *C.char) {
	at := func(i int) *C.char { return (*C.char)(unsafe.Pointer(&n.text[i])) }
	return at(0), at(n.ns), at(n.stream)
}

// cString is s with a NUL, in Go memory, for a call that only reads it before
// returning. The caller has checked s with CheckText.
func cString(s string) *C.char { return (*C.char)(unsafe.Pointer(&append([]byte(s), 0)[0])) }

// Offset is a log offset the broker may not have reported.
type Offset struct {
	N     uint64
	Valid bool
}

// Publish sends one record. A nil key is no key.
func (c *Client) Publish(ctx context.Context, name *StreamName, payload, key []byte, ack, delivery int32) (Offset, *Failure) {
	return invoke[Offset](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream := name.pointers()
		return C.felixgo_publish((*C.FelixClient)(ptr), tenant, ns, stream,
			bytePtr(payload), C.size_t(len(payload)), bytePtr(key), C.size_t(len(key)),
			C.FelixAckMode(ack), C.FelixDelivery(delivery), cancel, call, err)
	})
}

//export felixgoOnPublish
func felixgoOnPublish(call C.uintptr_t, err *C.felixgo_error, hasOffset C.bool, offset C.uint64_t) {
	complete(call, err, Offset{uint64(offset), bool(hasOffset)})
}

// PublishBatch sends payloads as one frame, to shard when it is not nil and
// otherwise to key's shard. The batch succeeds or fails as a unit.
func (c *Client) PublishBatch(ctx context.Context, name *StreamName, payloads [][]byte, key []byte, shard *uint32, ack int32) ([]Offset, *Failure) {
	size := 0
	for _, p := range payloads {
		size += len(p)
	}
	data := make([]byte, 0, size)
	lens := make([]C.size_t, len(payloads))
	for i, p := range payloads {
		data = append(data, p...)
		lens[i] = C.size_t(len(p))
	}
	return invoke[[]Offset](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream := name.pointers()
		client, count := (*C.FelixClient)(ptr), C.size_t(len(lens))
		if shard != nil {
			return C.felixgo_publish_on_shard(client, tenant, ns, stream, C.uint32_t(*shard),
				bytePtr(data), unsafe.SliceData(lens), count, C.FelixAckMode(ack), cancel, call, err)
		}
		return C.felixgo_publish_batch(client, tenant, ns, stream,
			bytePtr(data), unsafe.SliceData(lens), count, bytePtr(key), C.size_t(len(key)),
			C.FelixAckMode(ack), cancel, call, err)
	})
}

//export felixgoOnBatch
func felixgoOnBatch(call C.uintptr_t, err *C.felixgo_error, results *C.FelixRecordResult, count C.size_t) {
	offsets := make([]Offset, int(count))
	if count > 0 {
		for i, r := range unsafe.Slice(results, int(count)) {
			offsets[i] = Offset{uint64(r.offset), bool(r.has_offset)}
		}
	}
	complete(call, err, offsets)
}
