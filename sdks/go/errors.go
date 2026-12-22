package felix

import (
	"errors"
	"fmt"

	"github.com/GetFelix/felix/sdks/go/internal/native"
)

// ErrClosed matches the error of a call on a [Client] or [Subscription] that
// this program closed, before or during the call.
var ErrClosed = errors.New("client or subscription closed")

// Code is the class of a failure. A Code is itself an error, so
// errors.Is(err, felix.ErrNotFound) tests an error's class.
type Code int32

// The codes have the values of the C ABI's FELIX_STATUS_*.
const (
	// ErrSubscriptionEnded: the subscription is over and delivers no more.
	// [Error.EndReason] says why.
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
	Cursor *Cursor
	// EndReason is set for [ErrSubscriptionEnded].
	EndReason EndReason
	// Err is the context's error or [ErrClosed] when that is what ended the
	// call, else nil.
	Err error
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

// Retry says whether the call can be sent again.
func (e *Error) Retry() Retry {
	switch e.Code {
	case ErrConnection, ErrShardUnavailable:
		return RetryNow
	case ErrOverloaded:
		return RetryAfterPause
	case ErrOutcomeUnknown:
		return RetryIfIdempotent
	}
	return RetryFatal
}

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
	e := &Error{Op: op, Code: Code(f.Status), Message: f.Message}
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
	return e
}

func invalid(op, message string) *Error {
	return &Error{Op: op, Code: ErrInvalidArgument, Message: message}
}
