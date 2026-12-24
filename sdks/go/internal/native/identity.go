package native

// #include <stdlib.h>
// #include "bridge.h"
import "C"

import (
	"context"
	"errors"
	"fmt"
	"runtime/cgo"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
	"unsafe"
)

// fetchTimeout is how long the library waits for a token.
const fetchTimeout = 30 * time.Second

// TokenSource runs a program's token provider for the library. The library
// decides when to fetch, and fetches one token at a time.
//
// It is held by the client it was made for and by every handle opened from that
// client. When the last one is closed nothing can use a token any more. The
// context of a fetch in progress ends, and the library gets an error for it.
type TokenSource struct {
	provide func(context.Context) (string, error)
	parent  *TokenSource // Of the client an identity was made from.
	holders atomic.Int64
	ended   sync.Once // A call on a closed client holds and releases again.
	ctx     context.Context
	stop    context.CancelFunc
}

// NewTokenSource returns a source that nothing holds yet.
func NewTokenSource(provide func(context.Context) (string, error)) *TokenSource {
	s := &TokenSource{provide: provide}
	s.ctx, s.stop = context.WithCancel(context.Background())
	return s
}

func (s *TokenSource) hold() {
	if s != nil {
		s.holders.Add(1)
	}
}

func (s *TokenSource) release() {
	if s != nil && s.holders.Add(-1) == 0 {
		s.ended.Do(func() {
			s.stop()
			s.parent.release()
		})
	}
}

// lend passes the source to a call that can keep it. The library gives it back
// through felixgoOnTokenRelease, or never took it if it refused the call.
func (s *TokenSource) lend(start func(C.uintptr_t) C.FelixStatus) C.FelixStatus {
	if s == nil {
		return start(0)
	}
	id := cgo.NewHandle(s)
	live.sources.Add(1)
	status := start(C.uintptr_t(id))
	if status != C.FELIX_STATUS_OK {
		id.Delete()
		live.sources.Add(-1)
	}
	return status
}

//export felixgoOnTokenRelease
func felixgoOnTokenRelease(source C.uintptr_t) {
	cgo.Handle(source).Delete()
	live.sources.Add(-1)
}

//export felixgoOnTokenFetch
func felixgoOnTokenFetch(source C.uintptr_t, reply *C.FelixTokenReply) {
	s := cgo.Handle(source).Value().(*TokenSource)
	live.fetches.Add(1)
	go s.fetch(reply) // The provider is user code, which may block.
}

// fetch answers reply once, whatever the provider does.
//
// It waits for a provider that ignores its deadline: the library has given up on
// it by then, but asks no other and uses a late token. Once nothing holds s, no
// token is of use, and the reply would keep the library's side of s alive.
func (s *TokenSource) fetch(reply *C.FelixTokenReply) {
	defer live.fetches.Add(-1)
	asked := make(chan provided, 1) // Has room, so that a late answer is dropped.
	go s.ask(asked)
	answer := provided{problem: "the client is closed"}
	select {
	case answer = <-asked:
	case <-s.ctx.Done():
	}
	if answer.token == "" || !replyToken(reply, answer.token) {
		replyProblem(reply, answer.problem)
	}
}

// provided is a provider's token, or why there is none. With a token, problem is
// for when the library refuses it.
type provided struct{ token, problem string }

// ask runs the provider.
func (s *TokenSource) ask(answer chan<- provided) {
	token, problem := "", "the token provider ended its goroutine"
	// Deferred, because the provider can panic or call runtime.Goexit.
	defer func() {
		if p := recover(); p != nil {
			token, problem = "", fmt.Sprintf("the token provider panicked: %v", p)
		}
		answer <- provided{token, problem}
	}()
	ctx, cancel := context.WithTimeout(s.ctx, fetchTimeout)
	defer cancel()
	got, err := s.provide(ctx)
	switch {
	case err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded):
		problem = fmt.Sprintf("the token provider took more than %v: %v", fetchTimeout, err)
	case err != nil:
		if problem = err.Error(); problem == "" {
			problem = "the token provider failed"
		}
	case got == "":
		problem = "the token provider returned an empty token"
	case CheckText("token", got) != nil || !utf8.ValidString(got):
		problem = "the token provider returned a token that is not text"
	default:
		token, problem = got, "the library refused the token"
	}
}

// replyToken reports whether the library took token. If not, the reply is still
// to be answered.
func replyToken(reply *C.FelixTokenReply, token string) bool {
	text := C.CString(token)
	defer C.free(unsafe.Pointer(text))
	return C.felix_token_reply_ok(reply, text) == C.FELIX_STATUS_OK
}

func replyProblem(reply *C.FelixTokenReply, problem string) {
	// The library leaves a reply open when the message is not UTF-8.
	problem = strings.ReplaceAll(strings.ToValidUTF8(problem, "?"), "\x00", "?")
	text := C.CString(problem)
	defer C.free(unsafe.Pointer(text))
	C.felix_token_reply_err(reply, text)
}

// WithIdentity makes a client that acts as tenant over c's connections, with
// tokens or, when that is nil, with the fixed token. It outlives c. The caller
// has checked the strings with CheckText.
func (c *Client) WithIdentity(ctx context.Context, tenant, token string, tokens *TokenSource) (*Client, *Failure) {
	held := c.state.tokens // Freeing c does not end its fetches while its connections are in use.
	if tokens != nil {
		tokens.parent = held
		held.hold()
		held = tokens
	}
	var first *C.char
	if token != "" {
		first = cString(token)
	}
	h, failure := open(ctx, c.Handle, held, func(ptr unsafe.Pointer, cancel *C.FelixCancelToken, call C.uintptr_t, err *C.felixgo_error) C.FelixStatus {
		return tokens.lend(func(source C.uintptr_t) C.FelixStatus {
			return C.felixgo_with_identity((*C.FelixClient)(ptr), cString(tenant), first, source, cancel, call, err)
		})
	})
	if failure != nil {
		return nil, failure
	}
	return &Client{h}, nil
}
