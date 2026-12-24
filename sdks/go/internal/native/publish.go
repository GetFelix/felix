package native

// #include "bridge.h"
import "C"

import (
	"context"
	"runtime"
	"unsafe"
)

// flatten lays payloads end to end, as the ABI takes a batch.
func flatten(payloads [][]byte) (data []byte, lens []C.size_t) {
	size := 0
	for _, p := range payloads {
		size += len(p)
	}
	data = make([]byte, 0, size)
	lens = make([]C.size_t, len(payloads))
	for i, p := range payloads {
		data = append(data, p...)
		lens[i] = C.size_t(len(p))
	}
	return data, lens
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
	data, lens := flatten(payloads)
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

// Record is a record with its own key and headers.
type Record struct {
	Payload, Key []byte
	Headers      []Header
}

// cRecords is records as the ABI takes them. pin holds what they point to.
func cRecords(records []Record, pin *runtime.Pinner) *C.FelixRecord {
	bytes := func(b []byte) (*C.uint8_t, C.size_t) {
		if len(b) == 0 {
			return nil, 0
		}
		p := bytePtr(b)
		pin.Pin(p)
		return p, C.size_t(len(b))
	}
	out := make([]C.FelixRecord, len(records))
	for i, r := range records {
		out[i].size = C.sizeof_FelixRecord
		out[i].payload, out[i].payload_len = bytes(r.Payload)
		out[i].key, out[i].key_len = bytes(r.Key)
		if len(r.Headers) == 0 {
			continue
		}
		headers := make([]C.FelixHeader, len(r.Headers))
		for j, h := range r.Headers {
			headers[j].name, headers[j].name_len = bytes([]byte(h.Name))
			headers[j].value, headers[j].value_len = bytes(h.Value)
		}
		pin.Pin(&headers[0])
		out[i].headers, out[i].header_count = &headers[0], C.size_t(len(headers))
	}
	return unsafe.SliceData(out)
}

// PublishWithHeaders sends one record to shard 0.
func (c *Client) PublishWithHeaders(ctx context.Context, name *StreamName, record Record, ack int32) (Offset, *Failure) {
	return invoke[Offset](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		var pin runtime.Pinner
		defer pin.Unpin()
		tenant, ns, stream := name.pointers()
		return C.felixgo_publish_with_headers((*C.FelixClient)(ptr), tenant, ns, stream,
			cRecords([]Record{record}, &pin), C.FelixAckMode(ack), cancel, call, err)
	})
}

// PublishBatchWithHeaders sends records to shard 0 as one frame.
func (c *Client) PublishBatchWithHeaders(ctx context.Context, name *StreamName, records []Record, ack int32) ([]Offset, *Failure) {
	return invoke[[]Offset](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		var pin runtime.Pinner
		defer pin.Unpin()
		tenant, ns, stream := name.pointers()
		return C.felixgo_publish_batch_with_headers((*C.FelixClient)(ptr), tenant, ns, stream,
			cRecords(records, &pin), C.size_t(len(records)), C.FelixAckMode(ack), cancel, call, err)
	})
}

// RecordResult is how one record of [Client.PublishRecords] fared.
type RecordResult struct {
	Offset  Offset
	Failure *Failure // Nil when it was accepted.
}

type recordResults []RecordResult

func (results recordResults) failures() (out []*Failure) {
	for _, r := range results {
		if r.Failure != nil {
			out = append(out, r.Failure)
		}
	}
	return out
}

// PublishRecords sends each payload to the shard of the key beside it. The
// results come with a failure too, unless no record has an outcome of its own.
func (c *Client) PublishRecords(ctx context.Context, name *StreamName, payloads, keys [][]byte, ack, delivery int32) ([]RecordResult, *Failure) {
	data, lens := flatten(payloads)
	keyData, keyLens := flatten(keys)
	return invoke[recordResults](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream := name.pointers()
		return C.felixgo_publish_records((*C.FelixClient)(ptr), tenant, ns, stream,
			bytePtr(data), unsafe.SliceData(lens), bytePtr(keyData), unsafe.SliceData(keyLens),
			C.size_t(len(lens)), C.FelixAckMode(ack), C.FelixDelivery(delivery), cancel, call, err)
	})
}

//export felixgoOnRecords
func felixgoOnRecords(call C.uintptr_t, err *C.felixgo_error, results *C.FelixRecordResult, count C.size_t) {
	var out recordResults
	if count > 0 {
		out = make(recordResults, int(count))
		for i, r := range unsafe.Slice(results, int(count)) {
			out[i].Offset = Offset{uint64(r.offset), bool(r.has_offset)}
			if r.status == C.FELIX_STATUS_OK {
				continue
			}
			cerr := C.felixgo_error{status: r.status, message: r.message}
			// Still in the library's callback, on its thread, where this can be asked.
			cerr.has_broker = C.felix_last_record_broker_error(C.size_t(i), &cerr.broker)
			out[i].Failure = borrowedFailure(&cerr)
		}
	}
	complete(call, err, out)
}

// PublishIf sends payloads as a unit, only if they land at expected, to shard
// when it is not nil and otherwise to key's shard.
func (c *Client) PublishIf(ctx context.Context, name *StreamName, payloads [][]byte, key []byte, shard *uint32, expected uint64) (Written, *Failure) {
	data, lens := flatten(payloads)
	return invoke[Written](ctx, c.Handle, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		tenant, ns, stream := name.pointers()
		return C.felixgo_publish_if((*C.FelixClient)(ptr), tenant, ns, stream, (*C.uint32_t)(shard),
			bytePtr(key), C.size_t(len(key)), bytePtr(data), unsafe.SliceData(lens), C.size_t(len(lens)),
			C.uint64_t(expected), cancel, call, err)
	})
}
