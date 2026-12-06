package zmq

// #include "weida_zmq_go.h"
import "C"

import (
	"context"
	"errors"
	"sync"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// kind is one socket type or half: its names and its C functions
// (tables.go), each given the handle's pointer. A function the type does
// not have is nil.
type kind struct {
	name string // the Go type, "DealerSocket"
	zmq  string // the type ZMTP announces, "DEALER"; "" for a half
	drop func(p unsafe.Pointer)

	// The endpoint surface of a socket.
	newSocket    func(c *C.weida_zmq_context, o *C.weida_zmq_socket_options, e *C.weida_go_error) (unsafe.Pointer, C.int)
	bind         func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) (op, C.int)
	connect      func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int
	unbind       func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int
	disconnect   func(p unsafe.Pointer, endpoint *C.char, out *C.weida_zmq_discarded, e *C.weida_go_error) C.int
	lastEndpoint func(p unsafe.Pointer, out **C.weida_zmq_endpoint, e *C.weida_go_error) C.int
	peerCount    func(p unsafe.Pointer, out *C.uint64_t, e *C.weida_go_error) C.int
	connections  func(p unsafe.Pointer, out **C.weida_zmq_peers, e *C.weida_go_error) C.int
	socketType   func(p unsafe.Pointer) C.int
	monitor      func(p unsafe.Pointer, events C.uint16_t, out **C.weida_zmq_monitor, e *C.weida_go_error) C.int
	close        func(p unsafe.Pointer, e *C.weida_go_error) C.int
	asDevice     func(p unsafe.Pointer, out **C.weida_zmq_device, e *C.weida_go_error) C.int
	split        func(p unsafe.Pointer, e *C.weida_go_error) (unsafe.Pointer, unsafe.Pointer, C.int)

	// Receiving.
	fd            func(p unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int
	recv          func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int
	recvForwarded func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int
	refuse        func(p unsafe.Pointer, reason *C.char, e *C.weida_go_error) C.int

	// Sending: an op (blocking and reporting), a try, a publish.
	send          func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) (op, C.int)
	trySend       func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) C.int
	trySendReport func(p unsafe.Pointer, m *C.weida_zmq_message, out *C.int, e *C.weida_go_error) C.int
	publish       func(p unsafe.Pointer, m *C.weida_zmq_message, out *C.weida_zmq_published, e *C.weida_go_error) C.int

	// Subscriptions and peers.
	subscriberCount func(p unsafe.Pointer, out *C.uint64_t, e *C.weida_go_error) C.int
	anybodyWants    func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, out *C.int, e *C.weida_go_error) C.int
	subscribe       func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int
	unsubscribe     func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int
	subscriptions   func(p unsafe.Pointer, out **C.weida_zmq_byte_list, e *C.weida_go_error) C.int
	routingKeys     func(p unsafe.Pointer, out **C.weida_zmq_routing_keys, e *C.weida_go_error) C.int
}

// op is an operation in flight (a bind, a send): its pointer and its
// functions.
type op struct {
	p unsafe.Pointer
	k *opKind
}

type opKind struct {
	fd func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int
	// wait writes what the op yields to out, which points to the out-value
	// of its C type (an endpoint handle, an int), or is nil for none.
	wait func(o, out unsafe.Pointer, e *C.weida_go_error) C.int
	drop func(o unsafe.Pointer)
}

// portState is what became of a socket: open, closed by Close (every later
// call is ENOTSOCK, as libzmq answers), or retired by Split (every later
// call is ENOTSOCK naming the split).
type portState int

const (
	open portState = iota
	closed
	splitting
	split
)

// splitMessage is the cause of a call on a socket that was split.
const splitMessage = "this socket was split into a sending and a receiving half; use the halves Split returned"

// port is one socket or half: its handle, its kind, and what became of it.
// Its pointer is what the families of methods (receiver, transmitter, ...)
// a socket type embeds share.
type port struct {
	h internal.Handle
	k *kind

	// mu guards state; an op starts under its read lock, so Split, which
	// retires the socket under the write lock, knows no op starts after.
	mu    sync.RWMutex
	state portState
}

// newPort tracks a socket's or a half's C pointer.
func newPort(k *kind, p unsafe.Pointer) *port {
	pt := &port{k: k}
	return internal.Track(pt, &pt.h, p, k.drop)
}

func (p *port) currentState() portState {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.state
}

// err is err as this port answers it: on a socket split, a call on its
// consumed handle is ENOTSOCK naming the split; on a socket closed, a call
// on its released handle, or a wait it ended, is ENOTSOCK as the library's
// own answer after a close is.
func (p *port) err(err error) error {
	if err == nil {
		return nil
	}
	switch p.currentState() {
	case splitting, split:
		if errors.Is(err, ErrClosed) || errors.Is(err, ErrNotSock) {
			return notSock(splitMessage)
		}
	case closed:
		if errors.Is(err, ErrClosed) {
			return notSock("the socket is closed")
		}
	}
	return err
}

// call runs a plain call once: a nowait call, which answers ErrAgain where
// an op holds the socket rather than waiting for it.
func (p *port) call(call func(ptr unsafe.Pointer, e *C.weida_go_error) C.int) error {
	var e internal.Record
	rc := p.h.Call(func(ptr unsafe.Pointer) int { return int(call(ptr, rec(&e))) })
	return p.err(check(rc, &e))
}

// access runs a plain call that needs the socket, waiting for an op in
// flight that holds it (internal.Library.Access): ctx ends the wait.
func (p *port) access(ctx context.Context, call func(ptr unsafe.Pointer, e *C.weida_go_error) C.int) error {
	return p.err(lib.Access(ctx, &p.h, func(ptr unsafe.Pointer, e *internal.Record) int {
		return int(call(ptr, rec(e)))
	}))
}

// start starts an op that holds the socket, waiting for one in flight that
// holds it already, and counts it on the handle until ended is called, once
// the op was waited on and dropped. A socket that Split retired starts none.
func (p *port) start(ctx context.Context, start func(ptr unsafe.Pointer, e *C.weida_go_error) (op, C.int)) (o op, ended func(), err error) {
	err = lib.Access(ctx, &p.h, func(ptr unsafe.Pointer, e *internal.Record) int {
		p.mu.RLock()
		defer p.mu.RUnlock()
		if p.state == splitting || p.state == split {
			return -int(CodeNotSock)
		}
		started, rc := start(ptr, rec(e))
		if rc == 0 {
			o, ended = started, p.h.OpStarted()
		}
		return int(rc)
	})
	if err != nil {
		return op{}, nil, p.err(err)
	}
	return o, ended, nil
}

// wait waits for an op of this port to end and drops it; out receives what
// it yields. Closing the port ends the wait.
func (p *port) wait(ctx context.Context, o op, ended func(), out unsafe.Pointer) error {
	defer ended()
	defer o.k.drop(o.p)
	return p.err(lib.Wait(ctx, &p.h,
		func(fd *int64, e *internal.Record) int { return int(o.k.fd(o.p, (*C.int64_t)(fd), rec(e))) },
		func(e *internal.Record) int { return int(o.k.wait(o.p, out, rec(e))) }))
}

// receive takes the next message with take (k.recv or k.recvForwarded),
// parking until one arrives or ctx ends; a message taken in the instant ctx
// ended is returned, so nothing is lost.
func (p *port) receive(ctx context.Context, take func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int) (Multipart, error) {
	m, err := internal.Take(ctx, lib, &p.h,
		func(ptr unsafe.Pointer, fd *int64, e *internal.Record) int {
			return int(p.k.fd(ptr, (*C.int64_t)(fd), rec(e)))
		},
		func(ptr unsafe.Pointer, e *internal.Record) (*C.weida_zmq_message, int) {
			var out *C.weida_zmq_message
			rc := take(ptr, &out, rec(e))
			return out, int(rc)
		})
	if err != nil {
		return nil, p.err(err)
	}
	return takeMessage(m), nil
}

// receiveNow is ZMQ_DONTWAIT: one try.
func (p *port) receiveNow(take func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int) (Multipart, error) {
	var out *C.weida_zmq_message
	err := p.call(func(ptr unsafe.Pointer, e *C.weida_go_error) C.int { return take(ptr, &out, e) })
	if err != nil {
		return nil, err
	}
	return takeMessage(out), nil
}

// sendOp sends m through the op of k.send and waits for it; out receives
// what it yields.
func (p *port) sendOp(ctx context.Context, m Multipart, out unsafe.Pointer) error {
	return withMessage(m, func(msg *C.weida_zmq_message) error {
		o, ended, err := p.start(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) (op, C.int) {
			return p.k.send(ptr, msg, e)
		})
		if err != nil {
			return err
		}
		return p.wait(ctx, o, ended, out)
	})
}

// prefix is a call taking a prefix's bytes.
func (p *port) prefix(ctx context.Context, b []byte, call func(ptr unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int) error {
	data, n := bytesArg(b)
	return p.access(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) C.int { return call(ptr, data, n, e) })
}

// device is a device end of the socket, for Proxy; the caller drops it.
func (p *port) device(ctx context.Context) (*C.weida_zmq_device, error) {
	var out *C.weida_zmq_device
	err := p.access(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) C.int { return p.k.asDevice(ptr, &out, e) })
	return out, err
}

// splitInto splits the socket into its two halves of the kinds first and
// second (R6: the socket's handle is consumed). The socket is retired first,
// so that no op starts on it, then the ops in flight that hold it end (the C
// split would wait for them inside C), then it is split. ctx ending before
// the split leaves the socket as it was.
func (p *port) splitInto(ctx context.Context, first, second *kind) (*port, *port, error) {
	p.mu.Lock()
	switch p.state {
	case splitting, split:
		p.mu.Unlock()
		return nil, nil, notSock(splitMessage)
	case closed:
		p.mu.Unlock()
		return nil, nil, notSock("the socket is closed")
	}
	p.state = splitting
	p.mu.Unlock()
	// A plain access answers EAGAIN while an op holds the socket, so its
	// success is the moment none does; none can start since.
	var n C.uint64_t
	err := lib.Access(ctx, &p.h, func(ptr unsafe.Pointer, e *internal.Record) int {
		return int(p.k.peerCount(ptr, &n, rec(e)))
	})
	if err != nil {
		p.mu.Lock()
		p.state = open
		p.mu.Unlock()
		return nil, nil, p.err(err)
	}
	var a, b unsafe.Pointer
	var e internal.Record
	rc := p.h.Consume(func(ptr unsafe.Pointer) int {
		var rc C.int
		a, b, rc = p.k.split(ptr, rec(&e))
		return int(rc)
	})
	p.mu.Lock()
	p.state = split
	p.mu.Unlock()
	if err := check(rc, &e); err != nil {
		return nil, nil, p.err(err)
	}
	return newPort(first, a), newPort(second, b), nil
}

// closeSocket is zmq_close and the release of the handle: the C close ends
// a receive and an op in flight on the socket with ENOTSOCK, and a wait the
// release ends answers the same.
func (p *port) closeSocket() error {
	p.mu.Lock()
	if p.state == open {
		p.state = closed
	}
	state := p.state
	p.mu.Unlock()
	var err error
	if state == closed {
		var e internal.Record
		rc := p.h.Call(func(ptr unsafe.Pointer) int { return int(p.k.close(ptr, rec(&e))) })
		if rc != -int(CodeClosed) {
			err = check(rc, &e)
		}
	}
	p.h.Close()
	return err
}
