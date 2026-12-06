package mqtt

// #include "weida_mqtt_go.h"
import "C"

import (
	"context"
	"runtime"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Context owns a reactor, the library's, on which every connection made
// from it runs; no goroutine drives it. The reactor shuts down in the
// background once the context and every client, events and authenticator
// made from it are closed (R13), so closing the context first is fine.
type Context struct{ h internal.Handle }

func dropContext(p unsafe.Pointer) { C.weida_mqtt_context_drop((*C.weida_mqtt_context)(p)) }

// NewContext creates a context owning a reactor of workerThreads threads;
// 0 is one per logical CPU, a negative number ErrInval.
func NewContext(workerThreads int) (*Context, error) {
	if workerThreads < 0 {
		return nil, lib.Fail(internal.EINVAL, "the worker threads are at least one")
	}
	if workerThreads == 0 {
		workerThreads = runtime.NumCPU()
	}
	var out *C.weida_mqtt_context
	var e internal.Record
	if err := check(C.go_mqtt_context_owned(C.uint64_t(workerThreads), &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	c := &Context{}
	return internal.Track(c, &c.h, unsafe.Pointer(out), dropContext), nil
}

// CurrentContext always fails with ErrRuntime: libweida_mqtt owns its
// reactor and has no constructor that joins an ambient one, and a Go
// program has none to join. Kept so that a caller who looks for it learns
// why.
func CurrentContext() (*Context, error) {
	return nil, lib.Fail(int(CodeRuntime), "there is no ambient reactor: a Context owns its own")
}

// Connect connects to address (host:port or [v6]:port) with options (nil
// is the defaults), sends CONNECT and returns the client and its events
// once the CONNACK arrived. The connection runs on a session of its own,
// which Client.Session hands out for a later ConnectSession to resume.
//
// auth answers the server's AUTH rounds when options name an
// AuthenticationMethod; nil for none. It must be served while Connect
// waits (Authenticator). The connect fails with ErrAuthenticationFailed
// when a round is refused, its Cause the authenticator's.
//
// The options are built and validated before anything starts. When ctx
// ends first, the connect is aborted and ctx's error returned.
func (c *Context) Connect(ctx context.Context, address string, options *ConnectOptions, auth *Authenticator) (*Client, *Events, error) {
	return c.connect(ctx, address, nil, options, auth)
}

// ConnectSession is Connect on a session the caller holds, which is what
// makes a later reconnect a resumption: the unacknowledged QoS 1 and 2
// exchanges are the session's, so they survive the connection and are
// retransmitted on the next one, once, just after a CONNACK with Session
// Present 1 ([MQTT-4.4.0-1]). There is no retry timer. Reconnect with the
// same options (NoCleanStart and a SessionExpiry).
func (c *Context) ConnectSession(ctx context.Context, address string, session *Session, options *ConnectOptions, auth *Authenticator) (*Client, *Events, error) {
	if session == nil {
		return nil, nil, lib.Fail(internal.EINVAL, "the session is nil")
	}
	return c.connect(ctx, address, session, options, auth)
}

func (c *Context) connect(ctx context.Context, address string, session *Session, options *ConnectOptions, auth *Authenticator) (*Client, *Events, error) {
	addr, err := cString("address", address)
	if err != nil {
		return nil, nil, err
	}
	defer internal.Free(addr)
	opts, err := options.build()
	if err != nil {
		return nil, nil, err
	}
	defer C.weida_mqtt_connect_options_drop(opts)
	var e internal.Record
	if err := check(C.go_mqtt_connect_options_validate(opts, rec(&e)), &e); err != nil {
		return nil, nil, err
	}
	if auth != nil {
		if err := auth.claim(); err != nil {
			return nil, nil, err
		}
	}

	handles := []*internal.Handle{&c.h}
	if session != nil {
		handles = append(handles, &session.h)
	}
	if auth != nil {
		handles = append(handles, &auth.h)
	}
	var op *C.weida_mqtt_client_connect_op
	rc := internal.CallAll(handles, func(ps []unsafe.Pointer) int {
		var sp *C.weida_mqtt_session
		var ap *C.weida_mqtt_auth_queue
		rest := ps[1:]
		if session != nil {
			sp, rest = (*C.weida_mqtt_session)(rest[0]), rest[1:]
		}
		if auth != nil {
			ap = (*C.weida_mqtt_auth_queue)(rest[0])
		}
		return int(C.go_mqtt_client_connect_full((*C.weida_mqtt_context)(ps[0]), addr, opts, sp, ap, &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		if auth != nil {
			auth.Close()
		}
		return nil, nil, err
	}
	defer C.weida_mqtt_client_connect_op_drop(op)
	var client *C.weida_mqtt_client
	var events *C.weida_mqtt_events
	err = lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_mqtt_client_connect_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int {
			return int(C.go_mqtt_client_connect_op_wait(op, &client, &events, rec(e)))
		})
	if err != nil {
		err = auth.caused(err)
		if auth != nil {
			auth.Close()
		}
		return nil, nil, err
	}
	ev := trackEvents(events)
	cl, err := newClient(client, session, auth)
	if err != nil {
		ev.Close()
		return nil, nil, err
	}
	return cl, ev, nil
}

func trackEvents(p *C.weida_mqtt_events) *Events {
	ev := &Events{}
	return internal.Track(ev, &ev.h, unsafe.Pointer(p), dropEvents)
}

// Close releases the caller's reference to the reactor, which lives on
// while anything made from it does.
func (c *Context) Close() error { return c.h.Close() }

func (c *Context) String() string { return "Context()" }
