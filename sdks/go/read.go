package felix

import (
	"context"
	"time"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// ReadOption changes a [Stream.ReadShard]: [EndBefore] or [WithMaxRecords].
type ReadOption interface{ applyRead(*readOptions) }

type readOptions struct {
	end        *uint64
	maxRecords uint32
}

type maxRecords uint32

func (n maxRecords) applyRead(o *readOptions) { o.maxRecords = uint32(n) }

// WithMaxRecords returns n records at most. The broker's own limit holds when n
// is larger, or 0.
func WithMaxRecords(n uint32) ReadOption { return maxRecords(n) }

// StoredRecord is one record of a [Page].
type StoredRecord struct {
	Offset  uint64
	Payload []byte
	// Publisher is the principal that published the record, or empty when the
	// broker recorded none.
	Publisher string
	// Timestamp is when the broker wrote the record.
	Timestamp time.Time
}

// Page is a run of records from one shard.
type Page struct {
	Records []StoredRecord
	// Next is where the next page starts. Some offsets hold no record, so it is
	// not always the last offset plus one.
	Next uint64
}

// ReadShard reads the committed records of one shard from an offset on, without
// a subscription. It does not wait for records: a page that reaches the end of
// the shard is short or empty. The stream must be durable.
//
// It fails with [ErrCursor] when from is past the end of the shard or its record
// was removed. [Error.Cursor] says where the shard can be read.
func (s *Stream) ReadShard(ctx context.Context, shard uint32, from uint64, opts ...ReadOption) (Page, error) {
	op := "read " + s.label
	if s.err != nil {
		return Page{}, invalid(op, s.err.Error())
	}
	var o readOptions
	for _, opt := range opts {
		opt.applyRead(&o)
	}
	in, failure := s.client.Read(ctx, &s.name, shard, from, o.end, o.maxRecords)
	if failure != nil {
		return Page{}, newError(op, failure).on(shard)
	}
	page := Page{Next: in.Next, Records: make([]StoredRecord, len(in.Records))}
	for i, r := range in.Records {
		page.Records[i] = StoredRecord{r.Offset, r.Payload, r.Publisher, time.UnixMicro(int64(r.TimestampMicros))}
	}
	return page, nil
}

// OffsetForTime finds the first record of a shard that its broker wrote at or
// after at, by the broker's clock. Pass the offset to [StartAt] or
// [Stream.ReadShard] to replay from that time. ok is false when no record is that
// recent.
func (s *Stream) OffsetForTime(ctx context.Context, shard uint32, at time.Time) (offset uint64, ok bool, err error) {
	op := "find an offset by time in " + s.label
	if s.err != nil {
		return 0, false, invalid(op, s.err.Error())
	}
	micros := at.UnixMicro()
	if time.UnixMicro(micros).Before(at) {
		micros++ // The broker counts microseconds, and at is between two.
	}
	if micros < 0 {
		return 0, false, invalid(op, "the time is before 1970")
	}
	found, failure := s.client.OffsetForTime(ctx, &s.name, shard, uint64(micros))
	if failure != nil {
		return 0, false, newError(op, failure)
	}
	return found.N, found.Valid, nil
}

// TrimResult is the answer to [Stream.TrimBefore].
type TrimResult struct {
	// Trimmed is false when the shard's next offset was not the expected one.
	// Nothing was written then, and Tail is the next offset.
	Trimmed bool
	// Oldest is the first offset that can be read now. It is set when Trimmed.
	Oldest uint64
	// Tail is set when not Trimmed.
	Tail   uint64
	offset native.Offset
}

// Offset is the expected offset the trim was made at. ok is false when the
// records were gone already, so nothing was written.
func (r TrimResult) Offset() (offset uint64, ok bool) { return r.offset.N, r.offset.Valid }

// TrimBefore removes the records of one shard below before, only if expected is
// the shard's next offset. A later read below before fails with [ErrCursor], and
// gets headers in [Cursor.TrimHeaders]. headers can be nil.
//
// before is at most expected. The call needs the stream.trim permission and a
// durable stream without atomic commits.
//
// When it fails with [ErrOutcomeUnknown], call it again, which is harmless if
// the first call did trim. The answer is then Trimmed with no offset or, from a
// shard where a trim takes an offset, not Trimmed and a larger Tail.
func (s *Stream) TrimBefore(ctx context.Context, shard uint32, before, expected uint64, headers []byte) (TrimResult, error) {
	op := "trim " + s.label
	if s.err != nil {
		return TrimResult{}, invalid(op, s.err.Error())
	}
	out, failure := s.client.TrimBefore(ctx, &s.name, shard, before, expected, headers)
	if failure != nil {
		return TrimResult{}, newError(op, failure)
	}
	return TrimResult{Trimmed: out.Trimmed, Oldest: out.Oldest, Tail: out.Tail, offset: out.Offset}, nil
}
