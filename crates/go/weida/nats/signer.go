package nats

// #include "weida_nats_go.h"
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

// defaultBound is how long a nonce request waits for its answer before the
// library refuses it, the Python package's BOUND_MS. The connect is bounded
// as a whole by ConnectOptions.HandshakeTimeout (15 s by default), which
// ends the exchange first unless it was raised.
const defaultBound = 30 * time.Second

// ErrSignerStopped is the Cause of a failed connect whose signer's loop
// stopped (a break or a return) while it held a request it had not
// answered.
var ErrSignerStopped = internal.ErrStopped

// ErrSignerPanicked is the Cause when the loop panicked.
var ErrSignerPanicked = internal.ErrPanicked

// Signer answers the server's nonce for one connect, whose credentials
// sign it (ConnectOptions.JWT with Signer, or NKeySigner): the library's
// nonce queue (docs/c/nats.md, "The nonce queue"), whose requests the
// caller takes from Requests and answers with the signature it makes. The
// package holds no key and chooses no algorithm: an NKey signature is
// Ed25519 over the nonce with the user's seed, which is the application's.
//
// The library asks from the handshake and waits for the answer, so the
// requests must be served while the connect that needs them waits: range
// over Requests in a goroutine of its own, then connect with the signer in
// the options. A signer serves one connect, which closes it when it
// finished, successful or not; that ends the loop.
//
//	signer, _ := nats.NewSigner()
//	go func() {
//		for request, err := range signer.Requests(ctx) {
//			if err != nil {
//				return
//			}
//			request.Answer(sign(seed, request.Nonce()), publicKey)
//		}
//	}()
//	nc, err := nats.Connect(ctx, host, port, &nats.ConnectOptions{NKeySigner: signer})
//
// When the loop goes away while the connect waits (its context ends, it
// breaks, returns or panics), the request it held is refused unless it was
// answered, and so is every later one: the connect fails with ErrSignature,
// whose Cause says why.
type Signer struct {
	h       internal.Handle
	q       *internal.Queue[*NonceRequest]
	claimed atomic.Bool
}

func dropNonceQueue(p unsafe.Pointer) { C.weida_nats_nonce_queue_drop((*C.weida_nats_nonce_queue)(p)) }

// NewSigner creates a nonce queue whose requests wait 30 seconds for their
// answer.
func NewSigner() (*Signer, error) {
	var out *C.weida_nats_nonce_queue
	var e internal.Record
	if err := check(C.go_nats_nonce_queue_new(C.uint64_t(defaultBound.Milliseconds()), &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	s := &Signer{}
	internal.Track(s, &s.h, unsafe.Pointer(out), dropNonceQueue)
	s.q = internal.NewQueue(lib, &s.h,
		func(p unsafe.Pointer, fd *int64, e *internal.Record) int {
			return int(C.go_nats_nonce_queue_fd((*C.weida_nats_nonce_queue)(p), (*C.int64_t)(fd), rec(e)))
		},
		s.recv,
		func(r *NonceRequest) { r.Close() })
	return s, nil
}

// recv takes the next request and copies out its nonce.
func (s *Signer) recv(p unsafe.Pointer, e *internal.Record) (*NonceRequest, bool, int) {
	var out *C.weida_nats_nonce_request
	rc := C.go_nats_nonce_queue_recv((*C.weida_nats_nonce_queue)(p), &out, rec(e))
	if rc != 0 || out == nil {
		return nil, false, int(rc)
	}
	r := &NonceRequest{s: s}
	var n C.size_t
	nonce := C.weida_nats_nonce_request_nonce(out, &n)
	r.nonce = internal.Bytes(nonce, n)
	internal.Track(r, &r.h, unsafe.Pointer(out), dropNonceRequest)
	return r, true, 0
}

// SetBound sets how long every later request waits for its answer before
// the library refuses it, rounded to whole milliseconds; a negative bound
// is ErrConfiguration.
func (s *Signer) SetBound(bound time.Duration) error {
	ms, err := millis("bound", bound)
	if err != nil {
		return err
	}
	var e internal.Record
	rc := s.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_nonce_queue_set_bound_ms((*C.weida_nats_nonce_queue)(p), C.uint64_t(ms), rec(&e)))
	})
	return check(rc, &e)
}

// Requests is the iterator of the server's nonces, which the loop body
// answers (NonceRequest.Answer) or refuses (NonceRequest.Refuse), there or
// from another goroutine while the loop runs. It ends when the signer is
// closed (by the connect it served, once that finished), and when ctx
// ends, yielding ctx's error once. A signer is served by one loop: a
// second yields ErrInval.
func (s *Signer) Requests(ctx context.Context) iter.Seq2[*NonceRequest, error] {
	return s.q.Serve(ctx)
}

// Close closes the queue: a request waiting in it and every later one is
// refused, and the loop over Requests ends.
func (s *Signer) Close() error { return s.h.Close() }

func (s *Signer) String() string { return "Signer()" }

// claim takes the signer for one connect.
func (s *Signer) claim() error {
	if !s.claimed.CompareAndSwap(false, true) {
		return lib.Fail(internal.EINVAL, "the signer serves another connect already: one signer per connect")
	}
	return nil
}

// caused is err with the signer's cause, when err is the signature failure
// the cause made.
func (s *Signer) caused(err error) error {
	var failed *Error
	if s == nil || !errors.As(err, &failed) || failed.Code != CodeSignature {
		return err
	}
	if cause := s.q.Cause(); cause != nil {
		failed.Cause = cause
	}
	return err
}

// NonceRequest is one nonce the server sent, waiting for its signature,
// once. Closed unanswered, it is refused.
type NonceRequest struct {
	h     internal.Handle
	s     *Signer
	nonce []byte
}

func dropNonceRequest(p unsafe.Pointer) {
	C.weida_nats_nonce_request_drop((*C.weida_nats_nonce_request)(p))
}

// Nonce is the server's nonce exactly as INFO carried it: the octets the
// signature is made over, with no decoding, trimming or re-encoding.
func (r *NonceRequest) Nonce() []byte { return r.nonce }

// Answer answers the request with signature, the base64url signature as
// CONNECT.sig carries it, and publicKey, CONNECT.nkey: the key the server
// verifies an NKey's signature against, "" where the identity travels in
// a JWT. An NKey answer without a public key fails the connect with
// ErrSignature. A signature or key that holds a NUL refuses the request
// with that ErrInval as the connect's Cause, and returns it. ErrClosed when
// the request was answered or refused already, or its bound expired.
func (r *NonceRequest) Answer(signature, publicKey string) error {
	defer r.h.Close()
	sig, err := cString("signature", signature)
	if err != nil {
		r.refuse(err)
		return err
	}
	defer internal.Free(sig)
	key, err := optCString("publicKey", publicKey)
	if err != nil {
		r.refuse(err)
		return err
	}
	defer internal.Free(key)
	var e internal.Record
	rc := r.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_nonce_request_answer((*C.weida_nats_nonce_request)(p), sig, key, rec(&e)))
	})
	return check(rc, &e)
}

// Refuse refuses the request: the connect fails with ErrSignature, whose
// Cause is cause when cause is not nil (Python's signer that raised).
// ErrClosed when the request was answered or refused already.
func (r *NonceRequest) Refuse(cause error) error {
	defer r.h.Close()
	return r.refuse(cause)
}

func (r *NonceRequest) refuse(cause error) error {
	if cause != nil && !r.h.Closed() {
		r.s.q.Fail(cause)
	}
	var e internal.Record
	rc := r.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_nonce_request_refuse((*C.weida_nats_nonce_request)(p), rec(&e)))
	})
	return check(rc, &e)
}

// Close releases the request; one not answered is refused.
func (r *NonceRequest) Close() error { return r.h.Close() }

func (r *NonceRequest) String() string { return fmt.Sprintf("NonceRequest(%q)", r.nonce) }
