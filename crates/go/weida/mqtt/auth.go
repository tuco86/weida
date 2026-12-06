package mqtt

// #include "weida_mqtt_go.h"
import "C"

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"sync/atomic"
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// defaultBound is how long a request waits for its answer before the
// library refuses it, the Python package's BOUND_MS. A connect is bounded
// by its ConnectTimeout first.
const defaultBound = 30 * time.Second

// ErrAuthenticatorStopped is the Cause of a failed connect or
// re-authentication whose authenticator's loop stopped (a break or a
// return) while it held a request it had not answered, or before the
// library asked.
var ErrAuthenticatorStopped = internal.ErrStopped

// ErrAuthenticatorPanicked is the Cause when the loop panicked.
var ErrAuthenticatorPanicked = internal.ErrPanicked

// Authenticator answers the server's AUTH rounds of enhanced
// authentication (4.12) for one connection: the library's authentication
// queue (docs/c/mqtt.md, "The authentication queue"), whose requests the
// caller takes from Requests and answers.
//
// The library asks from its connection's loop and waits for the answer,
// so the requests must be served while the connect that needs them waits:
// range over Requests in a goroutine of its own, then connect with the
// authenticator, which takes it for the connection's lifetime, since
// Client.Reauthenticate asks it again. Closing the client closes the
// authenticator, which ends the loop; a connect that fails closes it too.
//
//	auth, _ := mqtt.NewAuthenticator()
//	go func() {
//		for request, err := range auth.Requests(ctx) {
//			if err != nil {
//				return
//			}
//			request.Respond(answer(request.Kind(), request.Data()))
//		}
//	}()
//	client, events, err := mqttCtx.Connect(ctx, address, options, auth)
//
// When the loop goes away (its context ends, it breaks, returns or
// panics), the request it held is refused unless it was answered, and so
// is every later one: the connect or re-authentication fails with
// ErrAuthenticationFailed, whose Cause says why.
type Authenticator struct {
	h       internal.Handle
	q       *internal.Queue[*AuthRequest]
	claimed atomic.Bool
}

func dropAuthQueue(p unsafe.Pointer) { C.weida_mqtt_auth_queue_drop((*C.weida_mqtt_auth_queue)(p)) }

// NewAuthenticator creates an authentication queue whose requests wait 30
// seconds for their answer.
func NewAuthenticator() (*Authenticator, error) {
	var out *C.weida_mqtt_auth_queue
	var e internal.Record
	if err := check(C.go_mqtt_auth_queue_new(C.uint64_t(defaultBound.Milliseconds()), &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	a := &Authenticator{}
	internal.Track(a, &a.h, unsafe.Pointer(out), dropAuthQueue)
	a.q = internal.NewQueue(lib, &a.h,
		func(p unsafe.Pointer, fd *int64, e *internal.Record) int {
			return int(C.go_mqtt_auth_queue_fd((*C.weida_mqtt_auth_queue)(p), (*C.int64_t)(fd), rec(e)))
		},
		a.recv,
		func(r *AuthRequest) { r.Close() })
	return a, nil
}

// recv takes the next request and copies out what it asks.
func (a *Authenticator) recv(p unsafe.Pointer, e *internal.Record) (*AuthRequest, bool, int) {
	var out *C.weida_mqtt_auth_request
	rc := C.go_mqtt_auth_queue_recv((*C.weida_mqtt_auth_queue)(p), &out, rec(e))
	if rc != 0 || out == nil {
		return nil, false, int(rc)
	}
	r := &AuthRequest{a: a, kind: AuthKind(C.weida_mqtt_auth_request_kind(out))}
	var n C.size_t
	data := C.weida_mqtt_auth_request_data(out, &n)
	r.data = internal.Bytes(data, n)
	internal.Track(r, &r.h, unsafe.Pointer(out), dropAuthRequest)
	return r, true, 0
}

// SetBound sets how long every later request waits for its answer before
// the library refuses it, rounded to whole milliseconds.
func (a *Authenticator) SetBound(bound time.Duration) error {
	ms, err := millis("bound", bound)
	if err != nil {
		return err
	}
	var e internal.Record
	rc := a.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_mqtt_auth_queue_set_bound_ms((*C.weida_mqtt_auth_queue)(p), C.uint64_t(ms), rec(&e)))
	})
	return check(rc, &e)
}

// Requests is the iterator of the server's AUTH rounds, which the loop
// body answers (AuthRequest.Respond) or refuses (AuthRequest.Refuse),
// there or from another goroutine while the loop runs. It ends when the
// authenticator is closed (with its client, or by a failed connect), and
// when ctx ends, yielding ctx's error once. An authenticator is served by
// one loop: a second yields ErrInval.
func (a *Authenticator) Requests(ctx context.Context) iter.Seq2[*AuthRequest, error] {
	return a.q.Serve(ctx)
}

// Close closes the queue: a request waiting in it and every later one is
// refused, and the loop over Requests ends.
func (a *Authenticator) Close() error { return a.h.Close() }

// claim takes the authenticator for one connect: an authenticator serves
// one connection.
func (a *Authenticator) claim() error {
	if !a.claimed.CompareAndSwap(false, true) {
		return lib.Fail(internal.EINVAL, "the authenticator serves another connection already: one authenticator per connect")
	}
	return nil
}

// caused is err with the authenticator's cause, when err is the
// authentication failure the cause made.
func (a *Authenticator) caused(err error) error {
	var failed *Error
	if a == nil || !errors.As(err, &failed) || failed.Code != CodeAuthenticationFailed {
		return err
	}
	if cause := a.q.Cause(); cause != nil {
		failed.Cause = cause
	}
	return err
}

// AuthKind is what an AuthRequest asks.
type AuthKind int

// Challenge is a Continue authentication: the answer becomes the client's
// Authentication Data. Finish is the server's final data, which the client
// verifies: any answer accepts the server, a refusal refuses it.
const (
	Challenge AuthKind = C.WEIDA_MQTT_AUTH_CHALLENGE
	Finish    AuthKind = C.WEIDA_MQTT_AUTH_FINISH
)

func (k AuthKind) String() string {
	switch k {
	case Challenge:
		return "challenge"
	case Finish:
		return "finish"
	}
	return fmt.Sprintf("AuthKind(%d)", int(k))
}

// AuthRequest is one AUTH round the server asked the client to answer,
// once. The first request of a re-authentication is a Challenge with no
// Data: the client speaks first, and its answer is its initial
// Authentication Data. Closed unanswered, a request is refused.
type AuthRequest struct {
	h    internal.Handle
	a    *Authenticator
	kind AuthKind
	data []byte
}

func dropAuthRequest(p unsafe.Pointer) {
	C.weida_mqtt_auth_request_drop((*C.weida_mqtt_auth_request)(p))
}

// Kind is what the request asks.
func (r *AuthRequest) Kind() AuthKind { return r.kind }

// Data is the server's Authentication Data, nil when it sent none.
func (r *AuthRequest) Data() []byte { return r.data }

// Respond answers the request with data: a Challenge's answer becomes the
// client's Authentication Data, any answer to a Finish accepts the server.
// ErrClosed when the request was answered or refused already, or its bound
// expired.
func (r *AuthRequest) Respond(data []byte) error {
	var e internal.Record
	rc := r.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_mqtt_auth_request_answer((*C.weida_mqtt_auth_request)(p), bytesIn(data), C.size_t(len(data)), rec(&e)))
	})
	r.h.Close()
	return check(rc, &e)
}

// Refuse refuses the request: the connect or re-authentication fails with
// ErrAuthenticationFailed, whose Cause is cause when cause is not nil
// (Python's handler that raised). ErrClosed when the request was answered
// or refused already.
func (r *AuthRequest) Refuse(cause error) error {
	if cause != nil && !r.h.Closed() {
		r.a.q.Fail(cause)
	}
	var e internal.Record
	rc := r.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_mqtt_auth_request_refuse((*C.weida_mqtt_auth_request)(p), rec(&e)))
	})
	r.h.Close()
	return check(rc, &e)
}

// Close releases the request; one not answered is refused.
func (r *AuthRequest) Close() error { return r.h.Close() }

func (r *AuthRequest) String() string { return fmt.Sprintf("AuthRequest(%s)", r.kind) }
