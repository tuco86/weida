package amqp

// #include "weida_amqp_go.h"
import "C"

import (
	"context"
	"runtime"
	"slices"
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Context owns a reactor, the library's, on which every connection made
// from it runs; no goroutine drives it. The reactor shuts down in the
// background once the context and every connection, session and link made
// from it are closed (R13), so closing the context first is fine.
type Context struct{ h internal.Handle }

func dropContext(p unsafe.Pointer) { C.weida_amqp_context_drop((*C.weida_amqp_context)(p)) }

// NewContext creates a context owning a reactor of workerThreads threads;
// 0 is one per logical CPU, a negative number ErrInval.
func NewContext(workerThreads int) (*Context, error) {
	if workerThreads < 0 {
		return nil, inval("the worker threads are at least one")
	}
	if workerThreads == 0 {
		workerThreads = runtime.NumCPU()
	}
	var out *C.weida_amqp_context
	var e internal.Record
	if err := check(C.go_amqp_context_owned(C.uint64_t(workerThreads), &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	c := &Context{}
	return internal.Track(c, &c.h, unsafe.Pointer(out), dropContext), nil
}

// Close releases the caller's reference to the reactor, which lives on
// while anything made from it does.
func (c *Context) Close() error { return c.h.Close() }

func (c *Context) String() string { return "Context()" }

// Connect opens a connection to host:port on a reactor of its own (of
// options.WorkerThreads threads, one by default), which the connection
// keeps alive: the header exchange, the TLS and SASL dialogs if they were
// asked for, and open on channel 0. It returns once the peer's open
// arrived. The options are built and validated before a socket is opened;
// when ctx ends first, the connect is aborted and ctx's error returned.
func Connect(ctx context.Context, host string, port uint16, options *ConnectOptions) (*Connection, error) {
	threads := 1
	if options != nil && options.WorkerThreads != 0 {
		threads = options.WorkerThreads
	}
	if threads < 0 {
		return nil, inval("WorkerThreads is at least one")
	}
	opts, err := options.build()
	if err != nil {
		return nil, err
	}
	defer C.weida_amqp_connection_options_drop(opts)
	c, err := NewContext(threads)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	return c.connect(ctx, host, port, opts)
}

// Connect is the package-level Connect on this context's reactor.
func (c *Context) Connect(ctx context.Context, host string, port uint16, options *ConnectOptions) (*Connection, error) {
	opts, err := options.build()
	if err != nil {
		return nil, err
	}
	defer C.weida_amqp_connection_options_drop(opts)
	return c.connect(ctx, host, port, opts)
}

func (c *Context) connect(ctx context.Context, host string, port uint16, opts *C.weida_amqp_connection_options) (*Connection, error) {
	h, err := cString("host", host)
	if err != nil {
		return nil, err
	}
	defer internal.Free(h)
	var op *C.weida_amqp_connection_connect_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_amqp_connection_connect((*C.weida_amqp_context)(p), h, C.uint16_t(port), opts, &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	defer C.weida_amqp_connection_connect_op_drop(op)
	var conn *C.weida_amqp_connection
	if err := lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_amqp_connection_connect_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int {
			return int(C.go_amqp_connection_connect_op_wait(op, &conn, rec(e)))
		}); err != nil {
		return nil, err
	}
	out := &Connection{}
	return internal.Track(out, &out.h, unsafe.Pointer(conn), dropConnection), nil
}

// Connection is one AMQP connection: its sessions, its state and what the
// peer opened with. Close releases the handle; the AMQP close, which
// writes the last frame and waits for the peer's, is Shutdown. Sessions
// and links made from it keep the connection open (R13).
type Connection struct{ h internal.Handle }

func dropConnection(p unsafe.Pointer) { C.weida_amqp_connection_drop((*C.weida_amqp_connection)(p)) }

func (c *Connection) ptr(p unsafe.Pointer) *C.weida_amqp_connection {
	return (*C.weida_amqp_connection)(p)
}

// Begin begins a session, returning once the peer's answering begin
// arrived; nil options are the library's defaults.
func (c *Connection) Begin(ctx context.Context, options *SessionOptions) (*Session, error) {
	var opts *C.weida_amqp_session_options
	if !options.isDefault() {
		var err error
		if opts, err = options.build(); err != nil {
			return nil, err
		}
		defer C.weida_amqp_session_options_drop(opts)
	}
	var op *C.weida_amqp_connection_begin_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_amqp_connection_begin(c.ptr(p), opts, &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	defer C.weida_amqp_connection_begin_op_drop(op)
	var session *C.weida_amqp_session
	if err := lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_amqp_connection_begin_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_amqp_connection_begin_op_wait(op, &session, rec(e))) }); err != nil {
		return nil, err
	}
	return newSession(session, c), nil
}

// Shutdown closes the connection the AMQP way: close is the last frame
// ever written, everything already handed to the driver goes out before
// it, and Shutdown returns once the peer's close answered it. Idempotent.
// The handle stays open for State and Closed until Close.
func (c *Connection) Shutdown(ctx context.Context) error {
	return c.ShutdownWith(ctx, "", "")
}

// ShutdownWith is Shutdown with a close carrying the error condition (an
// amqp: symbol) and description ("" for none), which the state does not
// keep: the caller knows it.
func (c *Connection) ShutdownWith(ctx context.Context, condition, description string) error {
	cond, err := optCString("condition", condition)
	if err != nil {
		return err
	}
	defer internal.Free(cond)
	desc, err := optCString("description", description)
	if err != nil {
		return err
	}
	defer internal.Free(desc)
	var op *C.weida_amqp_connection_close_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_amqp_connection_close(c.ptr(p), cond, desc, &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return err
	}
	defer C.weida_amqp_connection_close_op_drop(op)
	return lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_amqp_connection_close_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_amqp_connection_close_op_wait(op, rec(e))) })
}

// Closed waits for the connection to leave open and reports the state it
// left to: closed (with the peer's condition, or the one this end closed
// with when it refused the peer), or failed with why. What an application
// does instead of a reconnect loop this package does not have: the reason
// is here, and redialling is the caller's.
func (c *Connection) Closed(ctx context.Context) (*State, error) {
	var op *C.weida_amqp_connection_closed_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_amqp_connection_closed(c.ptr(p), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	defer C.weida_amqp_connection_closed_op_drop(op)
	var state *C.weida_amqp_state
	if err := lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_amqp_connection_closed_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_amqp_connection_closed_op_wait(op, &state, rec(e))) }); err != nil {
		return nil, err
	}
	return takeState(state)
}

// State is the connection's state now. It never waits.
func (c *Connection) State() (*State, error) {
	var out *C.weida_amqp_state
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_amqp_connection_state(c.ptr(p), &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	return takeState(out)
}

// IsUsable reports whether a session may still be begun on the
// connection.
func (c *Connection) IsUsable() (bool, error) {
	s, err := c.State()
	if err != nil {
		return false, err
	}
	return s.Usable, nil
}

// Remote is what the peer said in its open. Read rather than assumed:
// MaxFrameSize bounds this client's frames, and ChannelMax decides how
// many sessions it may begin.
func (c *Connection) Remote() (*RemoteOpen, error) {
	var out *C.weida_amqp_remote_open
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_amqp_connection_remote(c.ptr(p), &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	defer C.weida_amqp_remote_open_drop(out)
	var n C.size_t
	id := C.weida_amqp_remote_open_container_id(out, &n)
	r := &RemoteOpen{
		ContainerID:       str(id, n),
		MaxFrameSize:      uint32(C.weida_amqp_remote_open_max_frame_size(out)),
		ChannelMax:        uint16(C.weida_amqp_remote_open_channel_max(out)),
		IdleTimeOut:       optMillis(C.weida_amqp_remote_open_idle_time_out_ms(out)),
		OutgoingFrameSize: uint32(C.weida_amqp_remote_open_outgoing_frame_size(out)),
		OfferedCapabilities: listed(C.weida_amqp_remote_open_offered_capability_count(out), func(i C.size_t, l *C.size_t) *C.char {
			return C.weida_amqp_remote_open_offered_capability_at(out, i, l)
		}),
		DesiredCapabilities: listed(C.weida_amqp_remote_open_desired_capability_count(out), func(i C.size_t, l *C.size_t) *C.char {
			return C.weida_amqp_remote_open_desired_capability_at(out, i, l)
		}),
	}
	hostname := C.weida_amqp_remote_open_hostname(out, &n)
	r.Hostname = optStr(hostname, n)
	return r, nil
}

// Options are the options the connection was made with, read back.
func (c *Connection) Options() (*ConnectionSettings, error) {
	var out *C.weida_amqp_connection_options
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_amqp_connection_get_options(c.ptr(p), &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	defer C.weida_amqp_connection_options_drop(out)
	return readSettings(out), nil
}

// Close releases the caller's reference to the connection now: every wait
// on it returns ErrClosed, every later call too. It is not the AMQP close
// (Shutdown): the connection lives on while a session or link made from
// it does, and the last reference closes it.
func (c *Connection) Close() error { return c.h.Close() }

func (c *Connection) String() string {
	s, err := c.State()
	if err != nil {
		return "Connection(closed handle)"
	}
	return "Connection(" + s.Kind.String() + ")"
}

// RemoteOpen is what the peer said in its open.
type RemoteOpen struct {
	ContainerID  string
	Hostname     *string
	MaxFrameSize uint32
	ChannelMax   uint16
	// IdleTimeOut is the peer's advertised idle-time-out, nil for none.
	IdleTimeOut         *time.Duration
	OfferedCapabilities []string
	DesiredCapabilities []string
	// OutgoingFrameSize bounds the frames this client writes.
	OutgoingFrameSize uint32
}

// Offers reports whether the peer offered capability.
func (r *RemoteOpen) Offers(capability string) bool {
	return slices.Contains(r.OfferedCapabilities, capability)
}

// State is a connection's state.
type State struct {
	Kind ConnectionStateKind
	// Usable reports whether a session may still be begun.
	Usable bool
	// Condition is the condition the peer's close carried, or the one this
	// end closed with when it refused the peer (a protocol violation it
	// detected); nil for none, and nil for the condition a caller gave
	// ShutdownWith.
	Condition *Condition
	// Failure is why a failed connection failed, as it was reported.
	Failure *string
	// Refusal is the error a call on the connection gets once it is not
	// usable (the peer's own condition where it gave one, ErrConnectionGone
	// otherwise); nil while it is usable.
	Refusal error
}

// String is the state as Python's closed() reports it: "open",
// "closing", "closed", "closed: <condition>" or "failed: <reason>".
func (s *State) String() string {
	switch s.Kind {
	case ConnectionClosed:
		if s.Condition != nil {
			return "closed: " + s.Condition.String()
		}
	case ConnectionFailed:
		reason := ""
		if s.Failure != nil {
			reason = *s.Failure
		}
		return "failed: " + reason
	}
	return s.Kind.String()
}

func takeState(p *C.weida_amqp_state) (*State, error) {
	defer C.weida_amqp_state_drop(p)
	s := &State{
		Kind:   ConnectionStateKind(C.weida_amqp_state_kind(p)),
		Usable: C.weida_amqp_state_is_usable(p) == 1,
	}
	var err error
	if s.Condition, err = optCondition(func(out **C.weida_amqp_condition, e *internal.Record) C.int {
		return C.go_amqp_state_condition(p, out, rec(e))
	}); err != nil {
		return nil, err
	}
	var n C.size_t
	failure := C.weida_amqp_state_failure(p, &n)
	s.Failure = optStr(failure, n)
	var e internal.Record
	s.Refusal = check(C.go_amqp_state_refusal(p, rec(&e)), &e)
	return s, nil
}
