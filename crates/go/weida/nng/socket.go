package nng

// #include "weida_nng_go.h"
import "C"

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// socketKind is one socket type's functions of the C ABI, each through its
// go_ wrapper, nil where the type has none (kinds.go). The C ABI writes the
// surface of every socket type once per type (docs/c/nng.md, "Decisions
// this mapping took"); the table is how this package writes it once.
type socketKind struct {
	// name is the Go type's, protocol the cooked type's (0 for the raw
	// socket, whose protocol is its own).
	name     string
	protocol Protocol

	open            func(c *C.weida_nng_context, o *C.weida_nng_socket_options, out *unsafe.Pointer, e *C.weida_go_error) C.int
	drop            func(p unsafe.Pointer)
	dial            func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int
	dialFd          func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int
	dialWait        func(op unsafe.Pointer, out **C.weida_nng_dialer, e *C.weida_go_error) C.int
	dialDrop        func(op unsafe.Pointer)
	listen          func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int
	listenFd        func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int
	listenWait      func(op unsafe.Pointer, out **C.weida_nng_listener, e *C.weida_go_error) C.int
	listenDrop      func(op unsafe.Pointer)
	dialNonblocking func(p unsafe.Pointer, url *C.char, out **C.weida_nng_dialer, e *C.weida_go_error) C.int
	notify          func(p unsafe.Pointer, q *C.weida_nng_pipe_queue, e *C.weida_go_error) C.int
	pipeCount       func(p unsafe.Pointer) C.size_t
	pipeInfos       func(p unsafe.Pointer, out **C.weida_nng_pipe_infos, e *C.weida_go_error) C.int
	protocolOf      func(p unsafe.Pointer) C.int
	close           func(p unsafe.Pointer, e *C.weida_go_error) C.int

	recv            func(p unsafe.Pointer, out **C.weida_nng_message, e *C.weida_go_error) C.int
	recvFd          func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int
	send            func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, op *unsafe.Pointer, e *C.weida_go_error) C.int
	sendFd          func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int
	sendWait        func(op unsafe.Pointer, e *C.weida_go_error) C.int
	sendDrop        func(op unsafe.Pointer)
	trySend         func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int
	broadcast       func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, queued, dropped *C.size_t, e *C.weida_go_error) C.int
	context         func(p unsafe.Pointer, out *unsafe.Pointer, e *C.weida_go_error) C.int
	implicitContext func(p unsafe.Pointer, out *unsafe.Pointer, e *C.weida_go_error) C.int
	ctx             *ctxKind
}

// ctxKind is one context type's functions (kinds.go).
type ctxKind struct {
	// name is the Go type's.
	name     string
	id       func(p unsafe.Pointer) C.uint64_t
	drop     func(p unsafe.Pointer)
	send     func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, op *unsafe.Pointer, e *C.weida_go_error) C.int
	sendFd   func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int
	sendWait func(op unsafe.Pointer, e *C.weida_go_error) C.int
	sendDrop func(op unsafe.Pointer)
	recv     func(p unsafe.Pointer, out **C.weida_nng_message, e *C.weida_go_error) C.int
	recvFd   func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int
}

// socket is what every socket type has: opening it, dialling and
// listening, its pipes, its pipe-event gate and its close. Each of the
// twelve socket types embeds it.
type socket struct {
	h internal.Handle
	k *socketKind

	mu   sync.Mutex
	gate *PipeEvents
}

// openSocket opens a socket of the kind k on c with options and tracks it
// as obj's: options are built, the socket opened by open, which the
// library validates for the protocol.
func openSocket[T any](obj *T, s *socket, c *Context, k *socketKind, options *SocketOptions,
	open func(c *C.weida_nng_context, o *C.weida_nng_socket_options, out *unsafe.Pointer, e *C.weida_go_error) C.int) error {
	if c == nil {
		return inval("the context is nil")
	}
	if options != nil && len(options.Subscribe) > 0 && k.protocol != ProtocolSub {
		// Refused before the socket opens, so that it holds no place in
		// the context.
		return lib.Fail(int(CodeNotSup), "NNG_OPT_SUB_SUBSCRIBE is a SUB option and a "+k.name+" has no subscriptions")
	}
	var opts *C.weida_nng_socket_options
	if options != nil {
		var err error
		if opts, err = options.build(); err != nil {
			return err
		}
		defer C.weida_nng_socket_options_drop(opts)
	}
	var out unsafe.Pointer
	if err := c.open(func(cp *C.weida_nng_context, e *internal.Record) int { return int(open(cp, opts, &out, rec(e))) }); err != nil {
		return err
	}
	s.k = k
	internal.Track(obj, &s.h, out, k.drop)
	return nil
}

// call runs a call of the socket's pointer under its read lock and checks
// its status.
func (s *socket) call(f func(p unsafe.Pointer, e *C.weida_go_error) C.int) error {
	var e internal.Record
	rc := s.h.Call(func(p unsafe.Pointer) int { return int(f(p, rec(&e))) })
	return check(rc, &e)
}

// get runs a getter of the socket's pointer under its read lock; the zero
// value once the socket is closed.
func get[T any](h *internal.Handle, f func(p unsafe.Pointer) T) T {
	var v T
	h.Call(func(p unsafe.Pointer) int {
		v = f(p)
		return 0
	})
	return v
}

// Dial dials url and returns once the peer's protocol header has arrived,
// which is what NNG's synchronous nng_dial does, with the URL. The dialler
// keeps redialling the pipe whenever it closes; it is not an object here.
// options configure this dialler only; nil is the socket's.
//
// It fails with ErrConnRefused when nothing listens (no retry starts),
// ErrAddrInval or ErrNotSup for a URL the library refuses, ErrProto for a
// peer whose protocol may not pair with this one, ErrPeerAuth for a TLS
// peer that failed verification or a pipe the socket's pipe-event gate
// rejected (Error.Cause says why when the loop serving the gate went
// away), ErrTimedOut past the handshake timeout. The gate must be served
// while Dial waits (PipeEvents).
func (s *socket) Dial(ctx context.Context, url string, options *EndpointOptions) (string, error) {
	var d *C.weida_nng_dialer
	err := s.endpoint(ctx, url, options, s.k.dial, s.k.dialFd, s.k.dialDrop,
		func(op unsafe.Pointer, e *C.weida_go_error) C.int { return s.k.dialWait(op, &d, e) })
	if err != nil {
		return "", s.caused(err)
	}
	defer C.weida_nng_dialer_drop(d)
	var n C.size_t
	text := C.weida_nng_dialer_url(d, &n)
	return internal.String(text, n), nil
}

// Listen listens on url and accepts automatically, and returns the
// endpoint actually bound: the only way to learn the port behind a :0.
// options configure this listener only (its receive limit); nil is the
// socket's. It fails with ErrAddrInUse for an address bound already,
// ErrAddrInval or ErrNotSup for a URL the library refuses, ErrInvalidValue
// for TLS terms the library refuses for a listener.
func (s *socket) Listen(ctx context.Context, url string, options *EndpointOptions) (string, error) {
	var l *C.weida_nng_listener
	err := s.endpoint(ctx, url, options, s.k.listen, s.k.listenFd, s.k.listenDrop,
		func(op unsafe.Pointer, e *C.weida_go_error) C.int { return s.k.listenWait(op, &l, e) })
	if err != nil {
		return "", s.caused(err)
	}
	defer C.weida_nng_listener_drop(l)
	var n C.size_t
	text := C.weida_nng_listener_url(l, &n)
	return internal.String(text, n), nil
}

// endpoint runs a dial or listen op to its end.
func (s *socket) endpoint(ctx context.Context, url string, options *EndpointOptions,
	start func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int,
	fd func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int,
	drop func(op unsafe.Pointer),
	wait func(op unsafe.Pointer, e *C.weida_go_error) C.int) error {
	u, err := cString("url", url)
	if err != nil {
		return err
	}
	defer internal.Free(u)
	opts, err := options.build()
	if err != nil {
		return err
	}
	if opts != nil {
		defer C.weida_nng_endpoint_options_drop(opts)
	}
	var op unsafe.Pointer
	if err := s.call(func(p unsafe.Pointer, e *C.weida_go_error) C.int { return start(p, u, opts, &op, e) }); err != nil {
		return err
	}
	defer drop(op)
	return lib.Wait(ctx, &s.h,
		func(out *int64, e *internal.Record) int { return int(fd(op, (*C.int64_t)(out), rec(e))) },
		func(e *internal.Record) int { return int(wait(op, rec(e))) })
}

// DialNowait creates the dialler and returns at once with the URL
// (NNG_FLAG_NONBLOCK): the pipe appears whenever the peer does, retrying
// with the reconnect backoff.
func (s *socket) DialNowait(url string) (string, error) {
	u, err := cString("url", url)
	if err != nil {
		return "", err
	}
	defer internal.Free(u)
	var d *C.weida_nng_dialer
	if err := s.call(func(p unsafe.Pointer, e *C.weida_go_error) C.int { return s.k.dialNonblocking(p, u, &d, e) }); err != nil {
		return "", err
	}
	defer C.weida_nng_dialer_drop(d)
	var n C.size_t
	text := C.weida_nng_dialer_url(d, &n)
	return internal.String(text, n), nil
}

// PipeCount is how many pipes the socket can talk to right now; 0 once it
// is closed.
func (s *socket) PipeCount() int {
	return get(&s.h, func(p unsafe.Pointer) int { return int(s.k.pipeCount(p)) })
}

// Pipes is a snapshot of the socket's pipes, in id order.
func (s *socket) Pipes() ([]PipeInfo, error) {
	var l *C.weida_nng_pipe_infos
	if err := s.call(func(p unsafe.Pointer, e *C.weida_go_error) C.int { return s.k.pipeInfos(p, &l, e) }); err != nil {
		return nil, err
	}
	return takePipeInfos(l)
}

// Protocol is the protocol the socket speaks; 0 once it is closed.
func (s *socket) Protocol() Protocol {
	return get(&s.h, func(p unsafe.Pointer) Protocol { return Protocol(s.k.protocolOf(p)) })
}

// CloseSocket is nng_close: it stops dialling and accepting, closes every
// pipe and discards what is queued. The socket stays an object until
// Close; every wait on it ends with ErrObjectClosed. A second call does
// nothing more.
func (s *socket) CloseSocket() error {
	return s.call(s.k.close)
}

// Close releases the socket: its pipe-event gate is removed and closed
// first, every wait on the socket ends with ErrClosed, and the socket
// closes once nothing of the library holds it any more, after the messages
// already queued have been written (CloseSocket discards them). A second
// Close does nothing.
func (s *socket) Close() error {
	s.mu.Lock()
	gate := s.gate
	s.mu.Unlock()
	if gate != nil {
		gate.Close()
	}
	return s.h.Close()
}

func (s *socket) String() string {
	if s.h.Closed() {
		return s.k.name + "(closed)"
	}
	return fmt.Sprintf("%s(%s, pipes=%d)", s.k.name, s.Protocol(), s.PipeCount())
}

// PipeEvents installs a pipe-event queue on the socket and returns it: the
// gate whose AddPre questions (a connection that wants to become a pipe)
// the caller answers while dials and listens wait, and the AddPost and
// RemPost events it is told (PipeEvents). bound is how long an unanswered
// question waits before the library rejects the pipe; 0 is
// DefaultHandshakeTimeout. A socket has one gate until it is closed:
// another is ErrState.
func (s *socket) PipeEvents(bound time.Duration) (*PipeEvents, error) {
	if bound == 0 {
		bound = DefaultHandshakeTimeout
	}
	ms, err := millis("bound", bound)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gate != nil {
		return nil, lib.Fail(int(CodeState), "this socket has a pipe-event queue already: close it first")
	}
	events, err := newPipeEvents(ms, s)
	if err != nil {
		return nil, err
	}
	err = s.call(func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		rc := events.h.Call(func(q unsafe.Pointer) int { return int(s.k.notify(p, (*C.weida_nng_pipe_queue)(q), e)) })
		return C.int(rc)
	})
	if err != nil {
		events.h.Close()
		return nil, err
	}
	s.gate = events
	return events, nil
}

// removeGate removes events as the socket's gate, if it is.
func (s *socket) removeGate(events *PipeEvents) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gate != events {
		return
	}
	s.gate = nil
	s.call(func(p unsafe.Pointer, e *C.weida_go_error) C.int { return s.k.notify(p, nil, e) })
}

// caused is err with the gate's cause, when err is the EPEERAUTH of a pipe
// the gate refused because its loop went away.
func (s *socket) caused(err error) error {
	var failed *Error
	if !errors.As(err, &failed) || failed.Code != CodePeerAuth {
		return err
	}
	s.mu.Lock()
	gate := s.gate
	s.mu.Unlock()
	if gate != nil {
		if cause := gate.q.Cause(); cause != nil {
			failed.Cause = cause
		}
	}
	return err
}

// recv takes the next message: a try on the socket's readiness descriptor.
// A take that gives up (ctx ended) stays in flight in the library, and one
// that finished in that instant is returned, so nothing is lost.
func (s *socket) recv(ctx context.Context) ([]byte, error) {
	return takeRecv(ctx, &s.h, s.k.recvFd, s.k.recv)
}

// recvNowait is one try.
func (s *socket) recvNowait() ([]byte, error) {
	var out *C.weida_nng_message
	var e internal.Record
	rc := s.h.Call(func(p unsafe.Pointer) int { return int(s.k.recv(p, &out, rec(&e))) })
	if rc == -internal.EAGAIN {
		e.Take(rc)
		return nil, wouldBlock()
	}
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	return takeBody(out), nil
}

// send runs a send op to its end.
func (s *socket) send(ctx context.Context, body []byte) error {
	return sendOp(ctx, &s.h, body, s.k.send, s.k.sendFd, s.k.sendWait, s.k.sendDrop)
}

func (s *socket) trySend(body []byte) error {
	return s.call(func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return s.k.trySend(p, bytesIn(body), C.size_t(len(body)), e)
	})
}

func (s *socket) broadcast(body []byte) (Broadcast, error) {
	var queued, dropped C.size_t
	err := s.call(func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return s.k.broadcast(p, bytesIn(body), C.size_t(len(body)), &queued, &dropped, e)
	})
	if err != nil {
		return Broadcast{}, err
	}
	return Broadcast{Queued: int(queued), Dropped: int(dropped)}, nil
}

// openContext opens a context of the socket, its implicit one when
// implicit, and tracks it as obj's, which keeps owner, the socket's value,
// reachable.
func openContext[T any](obj *T, c *socketContext, s *socket, owner any, implicit bool) error {
	open := s.k.context
	if implicit {
		open = s.k.implicitContext
	}
	var out unsafe.Pointer
	if err := s.call(func(p unsafe.Pointer, e *C.weida_go_error) C.int { return open(p, &out, e) }); err != nil {
		return err
	}
	c.k, c.socket = s.k.ctx, owner
	internal.Track(obj, &c.h, out, s.k.ctx.drop)
	return nil
}

// takeRecv waits for a receive of the handle h.
func takeRecv(ctx context.Context, h *internal.Handle,
	fd func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int,
	recv func(p unsafe.Pointer, out **C.weida_nng_message, e *C.weida_go_error) C.int) ([]byte, error) {
	m, err := internal.Take(ctx, lib, h,
		func(p unsafe.Pointer, out *int64, e *internal.Record) int {
			return int(fd(p, (*C.int64_t)(out), rec(e)))
		},
		func(p unsafe.Pointer, e *internal.Record) (*C.weida_nng_message, int) {
			var out *C.weida_nng_message
			rc := recv(p, &out, rec(e))
			return out, int(rc)
		})
	if err != nil {
		return nil, err
	}
	return takeBody(m), nil
}

// sendOp starts a send of body on the handle h, waits for it and drops
// it: one not yet queued when ctx ends is withdrawn.
func sendOp(ctx context.Context, h *internal.Handle, body []byte,
	send func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, op *unsafe.Pointer, e *C.weida_go_error) C.int,
	fd func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int,
	wait func(op unsafe.Pointer, e *C.weida_go_error) C.int,
	drop func(op unsafe.Pointer)) error {
	var op unsafe.Pointer
	var e internal.Record
	rc := h.Call(func(p unsafe.Pointer) int { return int(send(p, bytesIn(body), C.size_t(len(body)), &op, rec(&e))) })
	if err := check(rc, &e); err != nil {
		return err
	}
	defer drop(op)
	return lib.Wait(ctx, h,
		func(out *int64, e *internal.Record) int { return int(fd(op, (*C.int64_t)(out), rec(e))) },
		func(e *internal.Record) int { return int(wait(op, rec(e))) })
}

// socketContext is one nng_ctx: a transaction of its own on a socket (a
// REQ's request, a REP's received request, a survey with its own
// deadline). Closing it is nng_ctx_close.
type socketContext struct {
	h internal.Handle
	k *ctxKind
	// socket keeps the socket the context was opened on reachable.
	socket any
}

// ID is nng_ctx_id(): the context's number within its socket; 0 once it
// is closed.
func (c *socketContext) ID() uint64 {
	return get(&c.h, func(p unsafe.Pointer) uint64 { return uint64(c.k.id(p)) })
}

// Send sends one message on this context, whole: bounded by the socket's
// SendTimeout (ErrTimedOut) and ctx; a message not yet queued when ctx
// ends is withdrawn.
func (c *socketContext) Send(ctx context.Context, body []byte) error {
	return sendOp(ctx, &c.h, body, c.k.send, c.k.sendFd, c.k.sendWait, c.k.sendDrop)
}

// Recv receives the next message body on this context: bounded by the
// socket's RecvTimeout (ErrTimedOut) and ctx, losing nothing when ctx ends.
func (c *socketContext) Recv(ctx context.Context) ([]byte, error) {
	return takeRecv(ctx, &c.h, c.k.recvFd, c.k.recv)
}

// Close closes the context (nng_ctx_close); every wait on it ends with
// ErrClosed.
func (c *socketContext) Close() error { return c.h.Close() }

func (c *socketContext) String() string {
	if c.h.Closed() {
		return c.k.name + "(closed)"
	}
	return fmt.Sprintf("%s(id=%d)", c.k.name, c.ID())
}
