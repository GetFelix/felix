package felix

import (
	"errors"
	"fmt"
	"time"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// ErrClosed matches the error of a call on a [Client], or on something opened
// with one, that this program closed before or during the call.
var ErrClosed = errors.New("client or subscription closed")

// Code is the class of a failure. A Code is itself an error, so
// errors.Is(err, felix.ErrNotFound) tests an error's class.
type Code int32

// The codes have the values of the C ABI's FELIX_STATUS_*.
const (
	// ErrSubscriptionEnded: the subscription or watch came to an end and
	// delivers no more. [Error.EndReason] says why.
	ErrSubscriptionEnded Code = 2
	// ErrCanceled: the call was cancelled and left nothing behind. The error
	// also matches the context's error or [ErrClosed], whichever ended it.
	ErrCanceled Code = 3
	// ErrInvalidArgument: a value was out of range. Nothing was sent.
	ErrInvalidArgument Code = 10
	// ErrPanic: the library panicked, which is a bug worth reporting.
	ErrPanic Code = 11
	// ErrFailed: a failure with no more specific class.
	ErrFailed Code = 20
	// ErrConnection: no broker could be reached, the connection was lost, or
	// the broker is shutting down.
	ErrConnection Code = 21
	// ErrAuth: the token was refused or lacks the permission.
	ErrAuth Code = 22
	// ErrNotFound: no such tenant, namespace or stream.
	ErrNotFound Code = 23
	// ErrCursor: the start offset is not available. [Error.Cursor] says which
	// one is.
	ErrCursor Code = 24
	// ErrShardUnavailable: no broker can serve the shard right now, usually
	// while it moves. Nothing was applied.
	ErrShardUnavailable Code = 25
	// ErrOverloaded: the broker is shedding load. Nothing was applied.
	ErrOverloaded Code = 26
	// ErrOutcomeUnknown: the write may or may not have been applied.
	ErrOutcomeUnknown Code = 27
	// ErrUnsupported: the broker does not support the call. Nothing was sent.
	ErrUnsupported Code = 28
	// ErrLagged: the reader fell behind and the broker dropped records that a
	// durable stream or a cache still holds. The subscription or watch is over.
	// Open another after the last event, or from [Error.ResumeFrom] if there
	// was none.
	ErrLagged Code = 29
	// ErrDropped: records were missed and this reader will not get them.
	// [Error.Missed] says which when that is known. A [Subscription] goes on
	// with the records after them. A [ShardSubscription] is over.
	ErrDropped Code = 30
)

var codeText = map[Code]string{
	ErrSubscriptionEnded: "subscription ended",
	ErrCanceled:          "canceled",
	ErrInvalidArgument:   "invalid argument",
	ErrPanic:             "the library panicked",
	ErrFailed:            "failed",
	ErrConnection:        "connection failed",
	ErrAuth:              "not authorized",
	ErrNotFound:          "not found",
	ErrCursor:            "offset not available",
	ErrShardUnavailable:  "shard unavailable",
	ErrOverloaded:        "broker overloaded",
	ErrOutcomeUnknown:    "outcome unknown",
	ErrUnsupported:       "not supported by the broker",
	ErrLagged:            "fell behind",
	ErrDropped:           "records were missed",
}

// Error describes the class.
func (c Code) Error() string {
	if text, ok := codeText[c]; ok {
		return text
	}
	return fmt.Sprintf("status %d", int32(c))
}

// Retry is what a caller may do about a failure. The client has already
// retried what it safely can by the time an error is returned.
type Retry int

const (
	// RetryFatal: sending it again would fail the same way, or the library
	// does not say otherwise.
	RetryFatal Retry = iota
	// RetryNow: nothing was applied. Send it again.
	RetryNow
	// RetryAfterPause: nothing was applied. Wait, then send it again.
	RetryAfterPause
	// RetryIfIdempotent: it may have been applied. Send it again only if doing
	// it twice is harmless.
	RetryIfIdempotent
	// RetrySubscribe: the subscription or watch is over, and reading from it
	// again returns the same error. Open a new one.
	RetrySubscribe
)

// String returns the name the Felix documentation uses for the class.
func (r Retry) String() string {
	switch r {
	case RetryFatal:
		return "fatal"
	case RetryNow:
		return "retry"
	case RetryAfterPause:
		return "retry_after"
	case RetryIfIdempotent:
		return "outcome_unknown"
	case RetrySubscribe:
		return "subscribe_again"
	}
	return fmt.Sprintf("Retry(%d)", int(r))
}

// Error is every error this package returns. Get it with [errors.As], or test
// its class with errors.Is and one of the codes.
type Error struct {
	// Op is the call that failed, with the stream it was on.
	Op string
	// Code is the class of the failure.
	Code Code
	// Message is the library's or the broker's explanation. May be empty.
	Message string
	// Cursor is set for [ErrCursor] when the library knows where to resume.
	// It is also set for an [ErrDropped] that a refused offset caused.
	Cursor *Cursor
	// Missed is set for [ErrDropped] when the offsets are known. They are not
	// on an in-memory stream.
	Missed *MissedRange
	// EndReason is set for [ErrSubscriptionEnded].
	EndReason EndReason
	// Broker is what the broker said, or nil when the failure did not come
	// from a broker.
	Broker *BrokerError
	// Err is the context's error or [ErrClosed] when that is what ended the
	// call, else nil.
	Err error

	shard      *uint32
	resumeFrom native.Offset
	over       bool // The subscription or watch that returned this is finished.
}

// MissedRange is the offsets of one shard that a reader did not get.
type MissedRange struct {
	// First is the first missed offset.
	First uint64
	// End is the offset after the last missed one, where the reader goes on.
	End uint64
}

// BrokerError is a broker's account of a refusal.
type BrokerError struct {
	// Code is the broker's name for the failure, such as "invalid_request".
	// It is finer than [Error.Code]: several of them are [ErrFailed].
	Code string
	// Reason says more about the code. It may be empty.
	Reason string
	// LimitBytes is the limit the request exceeded, or 0.
	LimitBytes uint64

	retry Retry
	pause time.Duration
}

func (e *Error) Error() string {
	text := "felix: " + e.Op + ": " + e.Code.Error()
	if e.Code == ErrSubscriptionEnded {
		text += ": " + e.EndReason.String()
	}
	if e.Message != "" {
		text += ": " + e.Message
	}
	if e.Err != nil {
		text += ": " + e.Err.Error()
	}
	return text
}

// Is reports whether target is this error's [Code].
func (e *Error) Is(target error) bool { return target == error(e.Code) }

// Unwrap returns Err.
func (e *Error) Unwrap() error { return e.Err }

// Retry says whether the call can be sent again, and how long the broker asked
// to wait first. The pause is 0 when it named none: with [RetryAfterPause],
// choose one.
func (e *Error) Retry() (class Retry, pause time.Duration) {
	switch {
	case e.Code == ErrOutcomeUnknown:
		return RetryIfIdempotent, 0
	case e.EndReason == EndedStreamDeleted || e.EndReason == EndedAtEnd:
		return RetryFatal, 0
	case e.over:
		return RetrySubscribe, 0
	case e.Code == ErrDropped:
		return RetryFatal, 0 // Reading on works, but does not bring them back.
	case e.Broker != nil:
		return e.Broker.retry, e.Broker.pause
	}
	switch e.Code {
	case ErrConnection, ErrShardUnavailable, ErrLagged:
		return RetryNow, 0
	case ErrOverloaded:
		return RetryAfterPause, 0
	}
	return RetryFatal, 0
}

// Shard is the shard the failure is about. ok is true for an error of a read
// from a stream or a cache, when it concerns one shard, and for a
// [Stream.Subscribe] or [Cache.WatchPrefix] that one shard kept from opening.
//
// With it, [Error.Missed] can be read again from elsewhere, and an offset that
// [ResumeFrom] was refused can be replaced by the one in [Error.Cursor].
func (e *Error) Shard() (shard uint32, ok bool) {
	if e.shard == nil {
		return 0, false
	}
	return *e.shard, true
}

// on says which shard the error is about.
func (e *Error) on(shard uint32) *Error {
	e.shard = &shard
	return e
}

// ResumeFrom is the first offset that was dropped. ok is true only for
// [ErrLagged].
func (e *Error) ResumeFrom() (offset uint64, ok bool) { return e.resumeFrom.N, e.resumeFrom.Valid }

// Cursor says why a start offset was refused and where to start instead.
type Cursor struct {
	// InFuture is true when the offset is past the end of the stream, and
	// false when retention or a trim has discarded it.
	InFuture bool
	// Requested is the offset that was asked for.
	Requested uint64
	// Available is the nearest offset that would have worked: the oldest one
	// retained, or the stream's next offset when InFuture is set.
	Available uint64
	// Trimmed is true when a head trim discarded the offset. TrimHeaders are
	// then the bytes the trim was written with, which may be empty.
	Trimmed     bool
	TrimHeaders []byte
}

// EndReason is why a subscription ended.
type EndReason int

const (
	// EndedByBroker: the broker closed the subscription.
	EndedByBroker EndReason = 1
	// EndedStreamDeleted: the stream was deleted.
	EndedStreamDeleted EndReason = 2
	// EndedAtEnd: every record below the [EndBefore] offset was delivered.
	EndedAtEnd EndReason = 3
)

func (r EndReason) String() string {
	switch r {
	case EndedByBroker:
		return "closed by the broker"
	case EndedStreamDeleted:
		return "the stream was deleted"
	case EndedAtEnd:
		return "reached the end offset"
	}
	return fmt.Sprintf("EndReason(%d)", int(r))
}

func newError(op string, f *native.Failure) *Error {
	e := &Error{Op: op, Code: Code(f.Status), Message: f.Message, resumeFrom: f.ResumeFrom}
	if f.HasShard {
		e.on(f.Shard)
	}
	switch {
	case f.Context != nil:
		e.Err = f.Context
	case f.HandleClosed:
		e.Err = ErrClosed
	}
	if f.Cursor != nil {
		c := Cursor(*f.Cursor)
		e.Cursor = &c
	}
	if b := f.Broker; b != nil {
		e.Broker = &BrokerError{
			Code: b.Code, Reason: b.Reason, LimitBytes: b.LimitBytes,
			retry: brokerRetry(b.Retry),
			pause: time.Duration(b.RetryAfterMS) * time.Millisecond,
		}
	}
	return e
}

// brokerRetry maps the ABI's FELIX_RETRY_* values.
func brokerRetry(class uint32) Retry {
	switch class {
	case 1, 3: // Another broker has to take it, which the client looks up again.
		return RetryNow
	case 2:
		return RetryAfterPause
	case 4:
		return RetryIfIdempotent
	}
	return RetryFatal
}

func invalid(op, message string) *Error {
	return &Error{Op: op, Code: ErrInvalidArgument, Message: message}
}
