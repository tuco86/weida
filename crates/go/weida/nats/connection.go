package nats

// #include "weida_nats_go.h"
import "C"

import (
	"context"
	"fmt"
	"sync"
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// reactor is a weida_nats_context, the library's reactor: made by Connect
// for its connection and shared by ConnectSharing. It counts the
// connections that run on it and is closed with the last one closed; one
// never closed is dropped once no connection refers to it. The library's
// reactor lives on while anything made from it does (R13).
type reactor struct {
	h internal.Handle

	mu    sync.Mutex
	users int
}

func dropReactor(p unsafe.Pointer) { C.weida_nats_context_drop((*C.weida_nats_context)(p)) }

// newReactor is a reactor of threads worker threads, counting one user; 0
// is the library's ErrRuntime.
func newReactor(threads int) (*reactor, error) {
	var out *C.weida_nats_context
	var e internal.Record
	if err := check(C.go_nats_context_owned(C.uint64_t(threads), &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	r := &reactor{users: 1}
	return internal.Track(r, &r.h, unsafe.Pointer(out), dropReactor), nil
}

// acquire counts one more user, false once the reactor was released.
func (r *reactor) acquire() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.users == 0 {
		return false
	}
	r.users++
	return true
}

// release counts one user less and closes the reactor with the last.
func (r *reactor) release() {
	r.mu.Lock()
	r.users--
	last := r.users == 0
	r.mu.Unlock()
	if last {
		r.h.Close()
	}
}

// Connect connects to host:port with options (nil is the defaults) on a
// reactor of its own of options.WorkerThreads threads: it reads the
// server's INFO, sends CONNECT and returns once the PONG that confirms it
// arrived. A server whose INFO demands TLS is ErrTLSRequired unless
// options.TLS is given; with it, TLS completes before any ordinary traffic.
// A signer in the options is served while the connect waits (Signer) and
// closed when it finished; a refused nonce is ErrSignature, its Cause the
// signer's.
//
// The options are built and validated before anything starts. When ctx
// ends first, the connect is aborted and ctx's error returned.
func Connect(ctx context.Context, host string, port uint16, options *ConnectOptions) (*Connection, error) {
	threads := 1
	if options != nil && options.WorkerThreads > 0 {
		threads = options.WorkerThreads
	}
	start, err := prepare(host, options)
	if err != nil {
		return nil, err
	}
	defer start.drop()
	r, err := newReactor(threads)
	if err != nil {
		start.fail()
		return nil, err
	}
	c, err := start.connect(ctx, r, port)
	if err != nil {
		r.release()
		return nil, err
	}
	return c, nil
}

// ConnectSharing connects as Connect does on other's reactor: two
// connections, to two clusters say, over one thread pool. The reactor
// lives on while a connection runs on it. options.WorkerThreads is
// ErrConfiguration (the reactor exists); a closed other is ErrClosed.
func ConnectSharing(ctx context.Context, other *Connection, host string, port uint16, options *ConnectOptions) (*Connection, error) {
	if other == nil {
		return nil, lib.Fail(internal.EINVAL, "the other connection is nil")
	}
	if options != nil && options.WorkerThreads != 0 {
		return nil, configuration("WorkerThreads sizes a reactor of a connection's own; ConnectSharing runs on the other's")
	}
	start, err := prepare(host, options)
	if err != nil {
		return nil, err
	}
	defer start.drop()
	if other.h.Closed() || !other.r.acquire() {
		start.fail()
		err := lib.Closed()
		return nil, err
	}
	c, err := start.connect(ctx, other.r, port)
	if err != nil {
		other.r.release()
		return nil, err
	}
	return c, nil
}

// ConnectCurrent always fails with ErrRuntime: libweida_nats owns its
// reactor and has no constructor that joins an ambient one, and a Go
// program has none to join. Kept so that a caller who looks for it learns
// why; ConnectSharing is the way to share a reactor.
func ConnectCurrent() (*Connection, error) {
	return nil, lib.Fail(int(CodeRuntime), "there is no ambient reactor: a connection owns its own, or shares another's")
}

// connectStart is a connect's inputs, built and validated before anything
// starts.
type connectStart struct {
	host    *C.char
	options *C.weida_nats_connection_options
	tls     unsafe.Pointer
	signer  *Signer
}

// prepare builds the options and the TLS terms and claims the signer.
func prepare(host string, options *ConnectOptions) (*connectStart, error) {
	h, err := cString("host", host)
	if err != nil {
		return nil, err
	}
	s := &connectStart{host: h}
	s.options, s.signer, err = options.build()
	if err == nil && options != nil && options.TLS != nil {
		s.tls, err = lib.BuildTLSClient(options.TLS, &tlsFuncs)
	}
	if err == nil && s.signer != nil {
		if err = s.signer.claim(); err != nil {
			s.signer = nil
		}
	}
	if err != nil {
		s.drop()
		return nil, err
	}
	return s, nil
}

// drop releases the inputs, which the start copied.
func (s *connectStart) drop() {
	internal.Free(s.host)
	if s.options != nil {
		C.weida_nats_connection_options_drop(s.options)
		s.options = nil
	}
	if s.tls != nil {
		tlsFuncs.Drop(s.tls)
		s.tls = nil
	}
}

// fail ends a connect that did not start: the signer it claimed is
// closed, as a connect that fails closes it.
func (s *connectStart) fail() {
	if s.signer != nil {
		s.signer.Close()
	}
}

// connect starts the connect on r, waits for it while the signer is
// served, and closes the signer once it finished.
func (s *connectStart) connect(ctx context.Context, r *reactor, port uint16) (*Connection, error) {
	handles := []*internal.Handle{&r.h}
	if s.signer != nil {
		handles = append(handles, &s.signer.h)
	}
	var op *C.weida_nats_connection_connect_op
	var e internal.Record
	rc := internal.CallAll(handles, func(ps []unsafe.Pointer) int {
		var q *C.weida_nats_nonce_queue
		if s.signer != nil {
			q = (*C.weida_nats_nonce_queue)(ps[1])
		}
		cp := (*C.weida_nats_context)(ps[0])
		if s.tls != nil {
			return int(C.go_nats_connection_connect_tls(cp, s.host, C.uint16_t(port), s.options,
				(*C.weida_nats_tls_client)(s.tls), q, &op, rec(&e)))
		}
		return int(C.go_nats_connection_connect(cp, s.host, C.uint16_t(port), s.options, q, &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		s.fail()
		return nil, err
	}
	defer C.weida_nats_connection_connect_op_drop(op)
	var out *C.weida_nats_connection
	err := lib.Wait(ctx, &r.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_nats_connection_connect_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int {
			return int(C.go_nats_connection_connect_op_wait(op, &out, rec(e)))
		})
	if s.signer != nil {
		err = s.signer.caused(err)
		s.signer.Close()
	}
	if err != nil {
		return nil, err
	}
	c := &Connection{r: r}
	return internal.Track(c, &c.h, unsafe.Pointer(out), dropConnection), nil
}

// Connection is the application's end of one connection to one server.
// Every method may be called from any goroutine.
//
// Close releases this handle: the library ends the connection with its
// last handle (this one, and every subscription and refusals reader made
// from it), after writing what was queued, so a subscription kept while
// the Connection is closed still has its messages. Shutdown ends the
// connection now. Closing the Connection ends every wait on it, an
// operation's included, with ErrClosed (B-403: as in JavaScript, the JVM
// and the mqtt package).
type Connection struct {
	h internal.Handle
	r *reactor

	released sync.Once
}

func dropConnection(p unsafe.Pointer) { C.weida_nats_connection_drop((*C.weida_nats_connection)(p)) }

// connectionOf is p as the connection's C type.
func connectionOf(p unsafe.Pointer) *C.weida_nats_connection { return (*C.weida_nats_connection)(p) }

// Info is the server's INFO as it now stands, a snapshot.
func (c *Connection) Info() (*RemoteInfo, error) {
	var out *C.weida_nats_info
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_connection_info(connectionOf(p), &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	return takeInfo(out), nil
}

// MaxPayload is INFO.max_payload as the last INFO left it: the largest
// publication the server accepts, which every publish is checked against
// before anything is written. It is here to be read, not re-applied.
func (c *Connection) MaxPayload() (uint64, error) {
	var out C.uint64_t
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_connection_max_payload(connectionOf(p), &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return 0, err
	}
	return uint64(out), nil
}

// HeadersSupported reports whether headers were negotiated: what HPUB
// needs, and what lets a NATS/1.0 503 arrive.
func (c *Connection) HeadersSupported() (bool, error) {
	return c.flag(func(p *C.weida_nats_connection) C.int { return C.weida_nats_connection_headers_supported(p) })
}

// IsLameDuck reports whether the server has said it is draining (INFO.ldm).
func (c *Connection) IsLameDuck() (bool, error) {
	return c.flag(func(p *C.weida_nats_connection) C.int { return C.weida_nats_connection_is_lame_duck(p) })
}

func (c *Connection) flag(get func(*C.weida_nats_connection) C.int) (bool, error) {
	rc := c.h.Call(func(p unsafe.Pointer) int { return int(get(connectionOf(p))) })
	if err := check(rc, nil); err != nil {
		return false, err
	}
	return rc == 1, nil
}

// State is where the connection is now.
func (c *Connection) State() (State, error) {
	var out *C.weida_nats_state
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_connection_state(connectionOf(p), &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return State{}, err
	}
	return takeState(out), nil
}

// Refusals is a reader of the refusals the server sends from now on: the
// -ERRs that leave the connection alone. Publishing succeeds when the
// operation was queued, and nothing more: this is where an application
// learns that a publish was not accepted.
func (c *Connection) Refusals() (*Refusals, error) {
	var out *C.weida_nats_refusals
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_connection_refusals(connectionOf(p), &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	r := &Refusals{}
	return internal.Track(r, &r.h, unsafe.Pointer(out), dropRefusals), nil
}

// Publish publishes payload on subject (PUB). Returning means the
// operation was queued for the driver and nothing more: Core NATS has no
// publish acknowledgement. Flush is how a caller learns the server read
// it, Refusals how it learns the server did not accept it. A payload above
// MaxPayload is ErrPayloadTooLarge (Error.Max the bound) before anything is
// written; a subject this client will not send ErrInvalidSubject.
func (c *Connection) Publish(ctx context.Context, subject string, payload []byte) error {
	s, err := cString("subject", subject)
	if err != nil {
		return err
	}
	defer internal.Free(s)
	var op *C.weida_nats_connection_publish_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_connection_publish(connectionOf(p), s, bytesIn(payload), C.size_t(len(payload)), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return err
	}
	return c.waitPublish(ctx, op)
}

// PublishOptions is what a publication says beyond its subject: Python's
// keywords of publish_with, and the status line of the header block.
type PublishOptions struct {
	// ReplyTo is the reply subject, "" for none: what makes a publication
	// a request, the subject a responder publishes its answer to.
	ReplyTo string
	// Headers is the header block in order (a name may repeat); nil sends
	// none (PUB), an empty, non-nil slice an empty block (HPUB). A block
	// needs HeadersSupported, else ErrHeadersUnsupported.
	Headers []Header
	// Status and Description are the block's status line after NATS/1.0:
	// a three-digit status, 0 for none, and the text after it, "" for none
	// (a description without a status is refused when it is published).
	// Either sends a block.
	Status      int
	Description string
	// Payload is the bytes, empty for nil.
	Payload []byte
}

// PublishWith publishes with a reply subject and a header block (PUB or
// HPUB), as Publish otherwise.
func (c *Connection) PublishWith(ctx context.Context, subject string, o PublishOptions) error {
	s, err := cString("subject", subject)
	if err != nil {
		return err
	}
	defer internal.Free(s)
	reply, err := optCString("ReplyTo", o.ReplyTo)
	if err != nil {
		return err
	}
	defer internal.Free(reply)
	var headers *C.weida_nats_headers
	if o.Headers != nil || o.Status != 0 || o.Description != "" {
		if headers, err = buildHeaders(o.Headers, o.Status, o.Description); err != nil {
			return err
		}
		defer dropHeaders(headers)
	}
	var op *C.weida_nats_connection_publish_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_connection_publish_with(connectionOf(p), s, reply, headers, bytesIn(o.Payload), C.size_t(len(o.Payload)), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return err
	}
	return c.waitPublish(ctx, op)
}

func (c *Connection) waitPublish(ctx context.Context, op *C.weida_nats_connection_publish_op) error {
	defer C.weida_nats_connection_publish_op_drop(op)
	return lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_nats_connection_publish_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_nats_connection_publish_op_wait(op, rec(e))) })
}

// Subscribe subscribes to subject, which may hold the wildcards `*` and
// `>` (SUB): one copy of every matching publication. A pattern this client
// will not send is ErrInvalidSubject, a full subscription table
// ErrTooManySubscriptions (Error.Max its size).
func (c *Connection) Subscribe(ctx context.Context, subject string) (*Subscription, error) {
	return c.subscribe(ctx, subject, nil)
}

// SubscribeWithQueueGroup subscribes joining the queue group queueGroup
// (SUB <subject> <queue group> <sid>): one copy per publication between
// all members of the group. A queue group is not a broker queue: an
// ordinary subscription beside one still gets its own copy, and which
// member receives a publication is the server's choice.
func (c *Connection) SubscribeWithQueueGroup(ctx context.Context, subject, queueGroup string) (*Subscription, error) {
	return c.subscribe(ctx, subject, &queueGroup)
}

func (c *Connection) subscribe(ctx context.Context, subject string, queueGroup *string) (*Subscription, error) {
	s, err := cString("subject", subject)
	if err != nil {
		return nil, err
	}
	defer internal.Free(s)
	var group *C.char
	if queueGroup != nil {
		if group, err = cString("queueGroup", *queueGroup); err != nil {
			return nil, err
		}
		defer internal.Free(group)
	}
	var op *C.weida_nats_connection_subscribe_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		if group != nil {
			return int(C.go_nats_connection_subscribe_with_queue_group(connectionOf(p), s, group, &op, rec(&e)))
		}
		return int(C.go_nats_connection_subscribe(connectionOf(p), s, &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	defer C.weida_nats_connection_subscribe_op_drop(op)
	var out *C.weida_nats_subscription
	err = lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_nats_connection_subscribe_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_nats_connection_subscribe_op_wait(op, &out, rec(e))) })
	if err != nil {
		return nil, err
	}
	return newSubscription(out)
}

// Request publishes a request on subject and waits for one reply, for at
// most window: the window is not optional, since a request that can hang
// is the failure it exists to prevent, and it is not ctx, which is the
// caller's own patience. Three outcomes, three facts: a reply;
// ErrNoResponders, in one round trip, where nobody was subscribed then
// (the server's 503, where headers and no-responders were negotiated); and
// ErrRequestTimeout, where the window closed and somebody may well have
// been listening. A negative window is ErrConfiguration.
func (c *Connection) Request(ctx context.Context, subject string, payload []byte, window time.Duration) (*Message, error) {
	s, err := cString("subject", subject)
	if err != nil {
		return nil, err
	}
	defer internal.Free(s)
	ms, err := millis("window", window)
	if err != nil {
		return nil, err
	}
	var op *C.weida_nats_connection_request_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_connection_request(connectionOf(p), s, bytesIn(payload), C.size_t(len(payload)), C.uint64_t(ms), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	defer C.weida_nats_connection_request_op_drop(op)
	var out *C.weida_nats_message
	err = lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_nats_connection_request_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_nats_connection_request_op_wait(op, &out, rec(e))) })
	if err != nil {
		return nil, err
	}
	return takeMessage(out)
}

// RequestMany publishes a request and collects every reply that arrives
// inside window, up to maxReplies: scatter-gather. It returns what arrived
// when the window closed, in arrival order, which may be nothing: the
// caller asked for a window, not for an answer. A NATS/1.0 503 is still
// ErrNoResponders. maxReplies of 0 or above 2^61 - 1 is ErrConfiguration.
func (c *Connection) RequestMany(ctx context.Context, subject string, payload []byte, window time.Duration, maxReplies uint64) ([]*Message, error) {
	s, err := cString("subject", subject)
	if err != nil {
		return nil, err
	}
	defer internal.Free(s)
	ms, err := millis("window", window)
	if err != nil {
		return nil, err
	}
	var op *C.weida_nats_connection_request_many_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_connection_request_many(connectionOf(p), s, bytesIn(payload), C.size_t(len(payload)),
			C.uint64_t(ms), C.uint64_t(maxReplies), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	defer C.weida_nats_connection_request_many_op_drop(op)
	var out *C.weida_nats_replies
	err = lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_nats_connection_request_many_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_nats_connection_request_many_op_wait(op, &out, rec(e))) })
	if err != nil {
		return nil, err
	}
	return takeReplies(out)
}

// Flush sends a PING and returns on its PONG: the protocol's only round
// trip, and so the only way to learn that the server has read everything
// written before it. Not a delivery confirmation: Core NATS has none. It
// is bounded by the connection's HandshakeTimeout (ErrHandshakeTimeout).
func (c *Connection) Flush(ctx context.Context) error {
	var op *C.weida_nats_connection_flush_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_connection_flush(connectionOf(p), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return err
	}
	defer C.weida_nats_connection_flush_op_drop(op)
	return lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_nats_connection_flush_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_nats_connection_flush_op_wait(op, rec(e))) })
}

// Shutdown ends the connection (the Python package's close): there is no
// CLOSE verb, so every operation queued before it is written first (within
// WriteTimeout) and the transport is closed; the subscriptions end.
// Idempotent: shutting a closed connection down succeeds. The handle stays
// for State; Close releases it.
func (c *Connection) Shutdown(ctx context.Context) error {
	var op *C.weida_nats_connection_close_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_connection_close(connectionOf(p), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return err
	}
	defer C.weida_nats_connection_close_op_drop(op)
	return lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_nats_connection_close_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_nats_connection_close_op_wait(op, rec(e))) })
}

// LameDuckNotice waits for the server to enter Lame Duck Mode: true when
// an INFO carried the notice (the server is draining its clients, and the
// caller has this much warning to redial, to RemoteInfo.ConnectURLs), false
// when the connection ended first. Unbounded, and finite all the same: a
// connection that never drains ends.
func (c *Connection) LameDuckNotice(ctx context.Context) (bool, error) {
	var op *C.weida_nats_connection_lame_duck_notice_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_connection_lame_duck_notice(connectionOf(p), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return false, err
	}
	defer C.weida_nats_connection_lame_duck_notice_op_drop(op)
	var notified C.int
	err := lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_nats_connection_lame_duck_notice_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int {
			return int(C.go_nats_connection_lame_duck_notice_op_wait(op, &notified, rec(e)))
		})
	if err != nil {
		return false, err
	}
	return notified == 1, nil
}

// Closed waits for the connection to stop being usable and returns the
// state it left to, which says why.
func (c *Connection) Closed(ctx context.Context) (State, error) {
	var op *C.weida_nats_connection_closed_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_connection_closed(connectionOf(p), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return State{}, err
	}
	defer C.weida_nats_connection_closed_op_drop(op)
	var out *C.weida_nats_state
	err := lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_nats_connection_closed_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_nats_connection_closed_op_wait(op, &out, rec(e))) })
	if err != nil {
		return State{}, err
	}
	return takeState(out), nil
}

// Close releases the connection's handle; every wait on it, an operation's
// included, returns ErrClosed. The connection ends with its last handle
// (subscriptions and refusals readers hold it too), after writing what was
// queued; Shutdown first for an end now.
func (c *Connection) Close() error {
	c.h.Close()
	c.released.Do(c.r.release)
	return nil
}

func (c *Connection) String() string {
	state, err := c.State()
	if err != nil {
		return "Connection(released)"
	}
	payload, _ := c.MaxPayload()
	return fmt.Sprintf("Connection(%s, max_payload=%d)", state, payload)
}
