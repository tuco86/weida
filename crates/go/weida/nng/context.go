package nng

// #include "weida_nng_go.h"
import "C"

import (
	"context"
	"fmt"
	"sync"
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Context owns a reactor, the library's, on which every socket made from
// it runs (no goroutine drives it), the inproc:// namespace of those
// sockets and their ceiling: NNG's process-global state, made explicit.
// The reactor shuts down in the background once the context and every
// socket and context made from it are released (R13), so closing the
// context first is fine: the sockets made from it live on.
type Context struct {
	h internal.Handle

	maxSockets, workerThreads, maxInprocNameBytes int
	closeBudget                                   time.Duration

	mu sync.Mutex
	// shut is set once Shutdown consumed the handle, answered once its
	// wait returned the outstanding sockets.
	shut, answered bool
	outstanding    int
}

func dropContext(p unsafe.Pointer) { C.weida_nng_context_drop((*C.weida_nng_context)(p)) }

// NewContext creates a context owning a reactor, configured by config (nil
// is the library's defaults; weida_nng_context_owned_with). A negative
// number is ErrInval.
func NewContext(config *ContextConfig) (*Context, error) {
	var c ContextConfig
	if config != nil {
		c = *config
	}
	switch {
	case c.MaxSockets < 0:
		return nil, inval("ContextConfig.MaxSockets is a count, not negative")
	case c.WorkerThreads < 0:
		return nil, inval("ContextConfig.WorkerThreads is a count, not negative")
	}
	var budget int64 = -1
	if c.CloseBudget != nil {
		var err error
		if budget, err = millis("ContextConfig.CloseBudget", *c.CloseBudget); err != nil {
			return nil, err
		}
	}
	var cfg *C.weida_nng_context_config
	var e internal.Record
	if err := check(C.go_nng_context_config_new(&cfg, rec(&e)), &e); err != nil {
		return nil, err
	}
	defer C.weida_nng_context_config_drop(cfg)
	if c.MaxSockets > 0 {
		if err := check(C.go_nng_context_config_set_max_sockets(cfg, C.uint64_t(c.MaxSockets), rec(&e)), &e); err != nil {
			return nil, err
		}
	}
	if c.WorkerThreads > 0 {
		if err := check(C.go_nng_context_config_set_worker_threads(cfg, C.uint64_t(c.WorkerThreads), rec(&e)), &e); err != nil {
			return nil, err
		}
	}
	if budget >= 0 {
		if err := check(C.go_nng_context_config_set_close_budget_ms(cfg, C.uint64_t(budget), rec(&e)), &e); err != nil {
			return nil, err
		}
	}
	var out *C.weida_nng_context
	if err := check(C.go_nng_context_owned_with(cfg, &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	return trackContext(out), nil
}

// NewOwnedContext creates a context owning a reactor of workerThreads
// threads, the rest the library's defaults (weida_nng_context_owned): 0
// is the library's refusal, ErrInvalidValue.
func NewOwnedContext(workerThreads int) (*Context, error) {
	if workerThreads < 0 {
		return nil, inval("the worker threads are a count, not negative")
	}
	var out *C.weida_nng_context
	var e internal.Record
	if err := check(C.go_nng_context_owned(C.uint64_t(workerThreads), &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	return trackContext(out), nil
}

// trackContext tracks a context and copies out its configuration, which
// does not change.
func trackContext(p *C.weida_nng_context) *Context {
	c := &Context{
		maxSockets:         int(C.weida_nng_context_max_sockets(p)),
		workerThreads:      int(C.weida_nng_context_worker_threads(p)),
		maxInprocNameBytes: int(C.weida_nng_context_max_inproc_name_bytes(p)),
		closeBudget:        micros(C.weida_nng_context_close_budget_us(p)),
	}
	return internal.Track(c, &c.h, unsafe.Pointer(p), dropContext)
}

// CurrentContext always fails with ErrState: libweida_nng owns its reactor
// and has no constructor that joins an ambient one, and a Go program has
// none to join. Kept so that a caller who looks for it learns why.
func CurrentContext() (*Context, error) {
	return nil, lib.Fail(int(CodeState), "there is no ambient reactor: a Context owns its own")
}

// SharingContext always fails with ErrNotSup: a second context on other's
// reactor, with its own inproc:// namespace and ceiling, is a constructor
// the C ABI does not have (one reactor per context).
func SharingContext(other *Context) (*Context, error) {
	return nil, lib.Fail(int(CodeNotSup), "libweida_nng has no constructor that shares another context's reactor: a Context owns its own")
}

// MaxSockets is how many sockets this context admits at once.
func (c *Context) MaxSockets() int { return c.maxSockets }

// WorkerThreads is the reactor's worker threads.
func (c *Context) WorkerThreads() int { return c.workerThreads }

// CloseBudget is how long Shutdown waits for the open sockets.
func (c *Context) CloseBudget() time.Duration { return c.closeBudget }

// MaxInprocNameBytes is the longest inproc:// name this context takes.
func (c *Context) MaxInprocNameBytes() int { return c.maxInprocNameBytes }

// SocketCount is how many sockets are open on this context; 0 once it is
// closed or shut down.
func (c *Context) SocketCount() int {
	var n int
	c.h.Call(func(p unsafe.Pointer) int {
		n = int(C.weida_nng_context_socket_count((*C.weida_nng_context)(p)))
		return 0
	})
	return n
}

// Closed reports whether Shutdown has begun.
func (c *Context) Closed() bool {
	c.mu.Lock()
	shut := c.shut
	c.mu.Unlock()
	if shut {
		return true
	}
	closed := false
	c.h.Call(func(p unsafe.Pointer) int {
		closed = C.weida_nng_context_is_closed((*C.weida_nng_context)(p)) == 1
		return 0
	})
	return closed
}

// Shutdown admits no further socket, then waits at most CloseBudget for
// the open ones to be released, and returns how many were still open when
// the budget ran out: a number to log or retry against, not an error,
// because a peer that will not go away is not this call's failure. It
// consumes the context handle (R6): a socket made before it lives on, one
// made after it is refused with ErrObjectClosed. A second Shutdown answers
// the first's number, ErrClosed while the first still waits. When ctx ends
// first, the shutdown is abandoned and ctx's error returned.
func (c *Context) Shutdown(ctx context.Context) (int, error) {
	c.mu.Lock()
	if c.shut {
		answered, n := c.answered, c.outstanding
		c.mu.Unlock()
		if !answered {
			return 0, lib.Fail(internal.ECLOSED, "the context is shutting down")
		}
		return n, nil
	}
	c.shut = true
	c.mu.Unlock()
	var op *C.weida_nng_context_shutdown_op
	var e internal.Record
	rc := c.h.Consume(func(p unsafe.Pointer) int {
		return int(C.go_nng_context_shutdown((*C.weida_nng_context)(p), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return 0, err
	}
	defer C.weida_nng_context_shutdown_op_drop(op)
	var outstanding C.size_t
	err := lib.Wait(ctx, nil,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_nng_context_shutdown_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int {
			return int(C.go_nng_context_shutdown_op_wait(op, &outstanding, rec(e)))
		})
	if err != nil {
		return 0, err
	}
	c.mu.Lock()
	c.answered, c.outstanding = true, int(outstanding)
	c.mu.Unlock()
	return int(outstanding), nil
}

// Close releases the caller's reference to the reactor, which lives on
// while anything made from it does. After Shutdown it does nothing.
func (c *Context) Close() error { return c.h.Close() }

func (c *Context) String() string {
	if c.Closed() {
		return fmt.Sprintf("Context(closed, max_sockets=%d)", c.maxSockets)
	}
	return fmt.Sprintf("Context(sockets=%d, max_sockets=%d)", c.SocketCount(), c.maxSockets)
}

// open runs f, which opens a socket, with the context's pointer under its
// read lock: ErrObjectClosed once the context is shut down, as the library
// answers, ErrClosed once it is closed.
func (c *Context) open(f func(p *C.weida_nng_context, e *internal.Record) int) error {
	c.mu.Lock()
	shut := c.shut
	c.mu.Unlock()
	if shut {
		return lib.Fail(int(CodeObjectClosed), "this context has been shut down")
	}
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int { return f((*C.weida_nng_context)(p), &e) })
	return check(rc, &e)
}
