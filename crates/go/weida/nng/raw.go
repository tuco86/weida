package nng

// #include "weida_nng_go.h"
import "C"

import (
	"context"
	"fmt"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// RawSocket is a raw socket of one protocol (NNG_OPT_RAW): the protocol
// header is the application's. It takes and gives Message values, header
// and body, names a pipe by its id, and has no contexts. It is the
// building block of a forwarder: Device forwards between two of them.
type RawSocket struct{ socket }

// NewRawSocket opens a raw socket of protocol on c; nil options are the
// defaults. A protocol the library does not have is ErrInval.
func NewRawSocket(c *Context, protocol Protocol, options *SocketOptions) (*RawSocket, error) {
	if _, ok := protocolNames[protocol]; !ok {
		return nil, inval(fmt.Sprintf("protocol is one of the eleven of Protocols, not %#x", int(protocol)))
	}
	s := &RawSocket{}
	open := func(cp *C.weida_nng_context, o *C.weida_nng_socket_options, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_raw_socket_open(cp, C.int(protocol), o, (**C.weida_nng_raw_socket)(unsafe.Pointer(out)), e)
	}
	if err := openSocket(s, &s.socket, c, rawKind, options, open); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *RawSocket) raw(p unsafe.Pointer) *C.weida_nng_raw_socket {
	return (*C.weida_nng_raw_socket)(p)
}

// Send sends m to whichever pipe the protocol picks and returns that
// pipe's id.
func (s *RawSocket) Send(ctx context.Context, m Message) (uint32, error) {
	msg, err := m.build()
	if err != nil {
		return 0, err
	}
	var op *C.weida_nng_raw_socket_send_op
	err = s.call(func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_raw_socket_send(s.raw(p), msg, &op, e)
	})
	C.weida_nng_message_drop(msg)
	if err != nil {
		return 0, err
	}
	defer C.weida_nng_raw_socket_send_op_drop(op)
	var pipe C.uint32_t
	err = lib.Wait(ctx, &s.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_nng_raw_socket_send_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_nng_raw_socket_send_op_wait(op, &pipe, rec(e))) })
	if err != nil {
		return 0, err
	}
	return uint32(pipe), nil
}

// SendTo sends m to the pipe named pipe.
func (s *RawSocket) SendTo(ctx context.Context, pipe uint32, m Message) error {
	msg, err := m.build()
	if err != nil {
		return err
	}
	var op *C.weida_nng_raw_socket_send_to_op
	err = s.call(func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_raw_socket_send_to(s.raw(p), C.uint32_t(pipe), msg, &op, e)
	})
	C.weida_nng_message_drop(msg)
	if err != nil {
		return err
	}
	defer C.weida_nng_raw_socket_send_to_op_drop(op)
	return lib.Wait(ctx, &s.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_nng_raw_socket_send_to_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_nng_raw_socket_send_to_op_wait(op, rec(e))) })
}

// SendToAll sends a copy of m to every pipe and reports what became of
// them. It never waits.
func (s *RawSocket) SendToAll(m Message) (Broadcast, error) {
	return s.toAll(m, func(p unsafe.Pointer, msg *C.weida_nng_message, queued, dropped *C.size_t, e *C.weida_go_error) C.int {
		return C.go_nng_raw_socket_send_to_all(s.raw(p), msg, queued, dropped, e)
	})
}

// SendToAllExcluding is SendToAll to every pipe but pipe, which is what a
// forwarder wants for a message it just received on it.
func (s *RawSocket) SendToAllExcluding(pipe uint32, m Message) (Broadcast, error) {
	return s.toAll(m, func(p unsafe.Pointer, msg *C.weida_nng_message, queued, dropped *C.size_t, e *C.weida_go_error) C.int {
		return C.go_nng_raw_socket_send_to_all_excluding(s.raw(p), C.uint32_t(pipe), msg, queued, dropped, e)
	})
}

func (s *RawSocket) toAll(m Message, send func(p unsafe.Pointer, msg *C.weida_nng_message, queued, dropped *C.size_t, e *C.weida_go_error) C.int) (Broadcast, error) {
	msg, err := m.build()
	if err != nil {
		return Broadcast{}, err
	}
	defer C.weida_nng_message_drop(msg)
	var queued, dropped C.size_t
	if err := s.call(func(p unsafe.Pointer, e *C.weida_go_error) C.int { return send(p, msg, &queued, &dropped, e) }); err != nil {
		return Broadcast{}, err
	}
	return Broadcast{Queued: int(queued), Dropped: int(dropped)}, nil
}

// received is a raw receive's pipe and message.
type received struct {
	pipe C.uint32_t
	msg  *C.weida_nng_message
}

// Recv receives the next message whole and the pipe it came in on: the
// body exactly as it arrived, the protocol's header words in front of
// it. When ctx ends the take stays in flight and the next Recv continues
// it.
func (s *RawSocket) Recv(ctx context.Context) (uint32, Message, error) {
	r, err := internal.Take(ctx, lib, &s.h,
		func(p unsafe.Pointer, fd *int64, e *internal.Record) int {
			return int(C.go_nng_raw_socket_recv_fd(s.raw(p), (*C.int64_t)(fd), rec(e)))
		},
		func(p unsafe.Pointer, e *internal.Record) (received, int) {
			var r received
			rc := C.go_nng_raw_socket_recv(s.raw(p), &r.pipe, &r.msg, rec(e))
			return r, int(rc)
		})
	if err != nil {
		return 0, Message{}, err
	}
	return uint32(r.pipe), takeMessage(r.msg), nil
}

// Device forwards messages between two raw sockets until either is closed
// (CloseSocket) or ctx ends, which stops the forwarding, and returns how
// many messages it forwarded and dropped. The tag stack is passed through
// and the PAIR v1 hop count bounded by MaxTTL; ErrNotSup when the
// protocols do not pair. Device holds both sockets while it runs: closing
// a socket's Go value does not stop it.
func Device(ctx context.Context, first, second *RawSocket) (forwarded, dropped uint64, err error) {
	if first == nil || second == nil {
		return 0, 0, inval("Device forwards between two raw sockets, not nil")
	}
	var op *C.weida_nng_device_op
	var e internal.Record
	rc := internal.CallAll([]*internal.Handle{&first.h, &second.h}, func(ps []unsafe.Pointer) int {
		return int(C.go_nng_device((*C.weida_nng_raw_socket)(ps[0]), (*C.weida_nng_raw_socket)(ps[1]), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return 0, 0, err
	}
	defer C.weida_nng_device_op_drop(op)
	var f, d C.uint64_t
	err = lib.Wait(ctx, nil,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_nng_device_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_nng_device_op_wait(op, &f, &d, rec(e))) })
	if err != nil {
		return 0, 0, err
	}
	return uint64(f), uint64(d), nil
}
