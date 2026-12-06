package zmq

// #include "weida_zmq_go.h"
import "C"

import (
	"context"
	"fmt"
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Context is a context that owns its reactor: the inproc:// namespace, the
// ZMQ_MAX_SOCKETS ceiling and the threads every socket made on it runs on;
// no goroutine drives it. The reactor shuts down in the background once the
// context and everything made from it are closed (R13), so closing the
// context first is fine.
type Context struct{ h internal.Handle }

func dropContext(p unsafe.Pointer) { C.weida_zmq_context_drop((*C.weida_zmq_context)(p)) }

// NewContext makes a context with options (nil is the defaults: one worker
// thread, DefaultMaxSockets, DefaultCloseBudget). Every value is refused
// where it is given: a ZMQ_MAX_SOCKETS or worker_threads of 0 is
// ErrInvalidValue, not a context that holds none.
func NewContext(options ContextOptions) (*Context, error) {
	config, err := options.build()
	if err != nil {
		return nil, err
	}
	if config != nil {
		defer C.weida_zmq_context_config_drop(config)
	}
	var out *C.weida_zmq_context
	var e internal.Record
	if err := check(C.go_zmq_context_owned(config, &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	return trackContext(out), nil
}

func trackContext(p *C.weida_zmq_context) *Context {
	c := &Context{}
	return internal.Track(c, &c.h, unsafe.Pointer(p), dropContext)
}

// CurrentContext always fails with ErrMThread: a context on the ambient
// reactor of a Rust host, which a Go program has none of, and the C ABI
// has no constructor that joins one. Kept so that a caller who looks for it
// learns why.
func CurrentContext() (*Context, error) {
	return nil, &Error{Code: CodeMThread, Kind: KindEMTHREAD, Errno: "EMTHREAD",
		Message: "there is no ambient reactor in a Go program; a Context owns its own (use NewContext or Sharing)"}
}

// Sharing is a second context with its own inproc:// namespace and its own
// socket ceiling, what a program wants that isolates two subsystems from
// each other's inproc:// names. It runs on a reactor of its own with c's
// worker threads: sharing a reactor between contexts is a later step of the
// C ABI (plans/protocol-libraries/README.md, rule 5). options set the rest;
// a "worker_threads" among them wins.
func (c *Context) Sharing(options ContextOptions) (*Context, error) {
	merged := ContextOptions{"worker_threads": c.WorkerThreads()}
	for name, value := range options {
		merged[name] = value
	}
	return NewContext(merged)
}

// MaxSockets is ZMQ_MAX_SOCKETS: how many sockets the context may hold at
// once; 0 once closed.
func (c *Context) MaxSockets() int {
	return int(c.read(func(p *C.weida_zmq_context) C.uint64_t { return C.weida_zmq_context_max_sockets(p) }))
}

// WorkerThreads is the reactor's worker threads, which replace
// ZMQ_IO_THREADS; 0 once closed.
func (c *Context) WorkerThreads() int {
	return int(c.read(func(p *C.weida_zmq_context) C.uint64_t { return C.weida_zmq_context_worker_threads(p) }))
}

// CloseBudget is ZMQ_LINGER as a finite budget; 0 once closed.
func (c *Context) CloseBudget() time.Duration {
	ms := c.read(func(p *C.weida_zmq_context) C.uint64_t { return C.weida_zmq_context_close_budget_ms(p) })
	return time.Duration(ms) * time.Millisecond
}

// SocketCount is the sockets open on the context: a socket counts until it
// is closed (its slot under ZMQ_MAX_SOCKETS comes back when its handle is
// released, which Close does once nothing waits on it); 0 once closed.
func (c *Context) SocketCount() int {
	return int(c.read(func(p *C.weida_zmq_context) C.uint64_t { return C.weida_zmq_context_socket_count(p) }))
}

// Terminated reports whether a Shutdown has begun.
func (c *Context) Terminated() bool {
	return c.read(func(p *C.weida_zmq_context) C.uint64_t {
		return C.uint64_t(C.weida_zmq_context_is_terminated(p))
	}) == 1
}

// read is a getter's value, 0 for a closed context (the C getters' answer
// for no handle).
func (c *Context) read(get func(*C.weida_zmq_context) C.uint64_t) C.uint64_t {
	var v C.uint64_t
	c.h.Call(func(p unsafe.Pointer) int {
		v = get((*C.weida_zmq_context)(p))
		return 0
	})
	return v
}

// Shutdown is zmq_ctx_term with a bound: the context admits no further
// socket (a new one is ErrTerm), then waits at most the close budget for the
// sockets it still holds to be closed, and returns how many were still open
// when the budget ran out: a number to log or retry against, not a failure.
// It runs on a clone of the handle, which the C call consumes, so the
// context stays readable and may be shut down again, to count again. When
// ctx ends first, the shutdown is aborted and ctx's error returned.
func (c *Context) Shutdown(ctx context.Context) (int, error) {
	var op *C.weida_zmq_context_shutdown_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		var clone *C.weida_zmq_context
		rc := C.go_zmq_context_clone((*C.weida_zmq_context)(p), &clone, rec(&e))
		if rc != 0 {
			return int(rc)
		}
		return int(C.go_zmq_context_shutdown(clone, &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return 0, err
	}
	defer C.weida_zmq_context_shutdown_op_drop(op)
	var outstanding C.uint64_t
	err := lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_zmq_context_shutdown_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int {
			return int(C.go_zmq_context_shutdown_op_wait(op, &outstanding, rec(e)))
		})
	if err != nil {
		return 0, err
	}
	return int(outstanding), nil
}

// Close releases the caller's reference to the reactor, which lives on
// while anything made from it does.
func (c *Context) Close() error { return c.h.Close() }

func (c *Context) String() string {
	if c.h.Closed() {
		return "zmq.Context(closed)"
	}
	ending := ""
	if c.Terminated() {
		ending = " terminated"
	}
	return fmt.Sprintf("zmq.Context(sockets=%d max_sockets=%d%s)", c.SocketCount(), c.MaxSockets(), ending)
}
