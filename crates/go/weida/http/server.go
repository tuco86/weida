package http

// #include "weida_http_go.h"
import "C"

import (
	"context"
	"errors"
	"iter"
	"net/netip"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Server is an HTTP server, pull-style (Server): bound to listeners, it
// hands out one Exchange per request, which the caller takes with Accept or
// ranges over with Exchanges and answers once. There is no handler, no
// router and no middleware: a loop that takes exchanges is the program's.
// Every method is safe to call from any goroutine.
//
// Shutdown stops accepting and lets the exchanges in flight finish; Close
// releases this reference, and the listeners and connections end with the
// last one (a bind or a shutdown in flight holds one), so shut down first.
type Server struct{ h internal.Handle }

func dropServer(p unsafe.Pointer) { C.weida_http_server_drop((*C.weida_http_server)(p)) }

// NewServer creates a server on c's reactor, bound to nothing yet, with
// options (nil is the defaults), built and validated first: options the
// library cannot use are ErrConfiguration naming the option (Server::new).
// A nil c is a context of the server's own.
func NewServer(c *Context, options *ServerOptions) (*Server, error) {
	opts, err := options.build()
	if err != nil {
		return nil, err
	}
	defer C.weida_http_server_options_drop(opts)
	c, release, err := orOwn(c)
	if err != nil {
		return nil, err
	}
	defer release()
	var out *C.weida_http_server
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_http_server_new((*C.weida_http_context)(p), opts, &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	s := &Server{}
	return internal.Track(s, &s.h, unsafe.Pointer(out), dropServer), nil
}

// BindTCP serves plain HTTP/1.1 on address (Server::bind_tcp): "ip:port" or
// "[v6]:port", as net.JoinHostPort writes it, port 0 picking one. It returns
// the address bound. An address that is not an IP address and a port is
// ErrInval (the library takes no names); one the OS refuses ErrIO with its
// OSCode; ErrConnectionClosed after Shutdown.
func (s *Server) BindTCP(ctx context.Context, address string) (netip.AddrPort, error) {
	a, err := cString("address", address)
	if err != nil {
		return netip.AddrPort{}, err
	}
	defer internal.Free(a)
	var op *C.weida_http_server_bind_tcp_op
	var e internal.Record
	rc := s.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_http_server_bind_tcp((*C.weida_http_server)(p), a, &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return netip.AddrPort{}, err
	}
	defer C.weida_http_server_bind_tcp_op_drop(op)
	var port C.uint16_t
	var text *C.weida_http_text
	err = lib.Wait(ctx, &s.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_http_server_bind_tcp_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int {
			return int(C.go_http_server_bind_tcp_op_wait(op, &port, &text, rec(e)))
		})
	if err != nil {
		return netip.AddrPort{}, err
	}
	return addressOf(port, text)
}

// BindTLS serves HTTPS on address (Server::bind_tls): HTTP/1.1 and HTTP/2
// by ALPN, with the terms copied now and built by the bind (ErrTLS for
// terms with no identity or material the library refuses). address as
// BindTCP's.
func (s *Server) BindTLS(ctx context.Context, address string, terms *ServerTLS) (netip.AddrPort, error) {
	a, tls, err := bindArgs(address, terms)
	if err != nil {
		return netip.AddrPort{}, err
	}
	defer internal.Free(a)
	defer C.weida_http_tls_server_drop(tls)
	var op *C.weida_http_server_bind_tls_op
	var e internal.Record
	rc := s.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_http_server_bind_tls((*C.weida_http_server)(p), a, tls, &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return netip.AddrPort{}, err
	}
	defer C.weida_http_server_bind_tls_op_drop(op)
	var port C.uint16_t
	var text *C.weida_http_text
	err = lib.Wait(ctx, &s.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_http_server_bind_tls_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int {
			return int(C.go_http_server_bind_tls_op_wait(op, &port, &text, rec(e)))
		})
	if err != nil {
		return netip.AddrPort{}, err
	}
	return addressOf(port, text)
}

// BindQUIC serves HTTP/3 on the UDP address (Server::bind_quic), with the
// terms copied now and built by the bind: TLS 1.3 only (ErrTLS for terms
// that cannot drive it). address as BindTCP's; the address returned is the
// UDP port's.
func (s *Server) BindQUIC(ctx context.Context, address string, terms *ServerTLS) (netip.AddrPort, error) {
	a, tls, err := bindArgs(address, terms)
	if err != nil {
		return netip.AddrPort{}, err
	}
	defer internal.Free(a)
	defer C.weida_http_tls_server_drop(tls)
	var op *C.weida_http_server_bind_quic_op
	var e internal.Record
	rc := s.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_http_server_bind_quic((*C.weida_http_server)(p), a, tls, &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return netip.AddrPort{}, err
	}
	defer C.weida_http_server_bind_quic_op_drop(op)
	var port C.uint16_t
	var text *C.weida_http_text
	err = lib.Wait(ctx, &s.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_http_server_bind_quic_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int {
			return int(C.go_http_server_bind_quic_op_wait(op, &port, &text, rec(e)))
		})
	if err != nil {
		return netip.AddrPort{}, err
	}
	return addressOf(port, text)
}

// bindArgs are a TLS bind's address as a C string, which the caller frees,
// and its terms as a C handle, which the caller drops.
func bindArgs(address string, terms *ServerTLS) (*C.char, *C.weida_http_tls_server, error) {
	tls, err := terms.build()
	if err != nil {
		return nil, nil, err
	}
	a, err := cString("address", address)
	if err != nil {
		C.weida_http_tls_server_drop(tls)
		return nil, nil, err
	}
	return a, tls, nil
}

// Accept takes the next exchange (Server::accept). ErrConnectionClosed once
// Shutdown began, ErrClosed once the server is closed. An Accept whose
// context ends loses nothing: the take stays in flight in the library and
// the next Accept gets the exchange.
func (s *Server) Accept(ctx context.Context) (*Exchange, error) {
	p, err := internal.Take(ctx, lib, &s.h,
		func(p unsafe.Pointer, fd *int64, e *internal.Record) int {
			return int(C.go_http_server_fd((*C.weida_http_server)(p), (*C.int64_t)(fd), rec(e)))
		},
		func(p unsafe.Pointer, e *internal.Record) (*C.weida_http_exchange, int) {
			var out *C.weida_http_exchange
			rc := C.go_http_server_accept((*C.weida_http_server)(p), &out, rec(e))
			return out, int(rc)
		})
	if err != nil {
		return nil, err
	}
	return newExchange(p)
}

// Exchanges is the iterator of the exchanges, over Accept: it ends once
// Shutdown began, and yields any other failure, or ctx's error, then ends.
// Breaking out of the loop loses nothing. The loop body owns each exchange
// it is handed: it answers it, or hands it to a goroutine that does.
func (s *Server) Exchanges(ctx context.Context) iter.Seq2[*Exchange, error] {
	return internal.Seq(func() (*Exchange, bool, error) {
		x, err := s.Accept(ctx)
		if errors.Is(err, ErrConnectionClosed) {
			return nil, false, nil
		}
		return x, err == nil, err
	})
}

// Shutdown stops accepting, lets the exchanges in flight finish within the
// options' CloseTimeout, then drops the rest (Server::close), net/http's
// Server.Shutdown. Accept after it is ErrConnectionClosed. When ctx ends
// first, Shutdown stops waiting and the close runs on.
func (s *Server) Shutdown(ctx context.Context) error {
	var op *C.weida_http_server_close_op
	var e internal.Record
	rc := s.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_http_server_close((*C.weida_http_server)(p), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return err
	}
	defer C.weida_http_server_close_op_drop(op)
	return lib.Wait(ctx, &s.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_http_server_close_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_http_server_close_op_wait(op, rec(e))) })
}

// Close releases the server: a wait on it returns ErrClosed, and this
// reference is dropped.
func (s *Server) Close() error { return s.h.Close() }

func (s *Server) String() string { return "Server()" }

// Exchange is one request a server accepted (Exchange): its head, copied
// out when it arrived, its body, and the means to answer it once. The head
// is in HTTP/2's model for every version: on HTTP/1.1 Authority is the host
// field (or the absolute-form target's) and Scheme the connection's.
//
// Closing an exchange that was not answered answers 500 Internal Server
// Error and, on HTTP/1.1, closes the connection; so does one never closed,
// once it is unreachable.
type Exchange struct {
	// Method is the request method as written on the wire.
	Method string
	// Scheme is "http" or "https", the connection's.
	Scheme string
	// Authority is the host and, when not the default, the port.
	Authority string
	// Path is the path and query, starting with "/".
	Path string
	// Version is the version the request came over.
	Version HTTPVersion
	// Peer is the client's address as "ip:port" text, net/http's
	// RemoteAddr.
	Peer string
	// Header is the request's fields: no pseudo-fields, no host.
	Header *Fields
	// Body is the request's body.
	Body *Body

	responder internal.Handle
}

func dropResponder(p unsafe.Pointer) { C.weida_http_responder_drop((*C.weida_http_responder)(p)) }

// newExchange copies an exchange's head out, takes its body and its
// responder, and drops the exchange, which then holds nothing.
func newExchange(p *C.weida_http_exchange) (*Exchange, error) {
	defer C.weida_http_exchange_drop(p)
	var n C.size_t
	x := &Exchange{
		Scheme:  schemeOf(C.weida_http_exchange_scheme(p)),
		Version: HTTPVersion(C.weida_http_exchange_version(p)),
	}
	method := C.weida_http_exchange_method(p, &n)
	x.Method = internal.String(method, n)
	authority := C.weida_http_exchange_authority(p, &n)
	x.Authority = internal.String(authority, n)
	path := C.weida_http_exchange_path(p, &n)
	x.Path = internal.String(path, n)
	peer := C.weida_http_exchange_peer(p, &n)
	x.Peer = internal.String(peer, n)
	var list *C.weida_http_field_list
	var e internal.Record
	if err := check(C.go_http_exchange_fields(p, &list, rec(&e)), &e); err != nil {
		return nil, err
	}
	x.Header = readFields(list)
	var reader *C.weida_http_body_reader
	if err := check(C.go_http_exchange_take_body(p, &reader, rec(&e)), &e); err != nil {
		return nil, err
	}
	x.Body = newBody(reader)
	var responder *C.weida_http_responder
	if err := check(C.go_http_exchange_take_responder(p, &responder, rec(&e)), &e); err != nil {
		x.Body.Close()
		return nil, err
	}
	return internal.Track(x, &x.responder, unsafe.Pointer(responder), dropResponder), nil
}

// statusArg is s as the ABI's uint16_t, ErrInval for one it cannot hold.
func statusArg(s Status) (C.uint16_t, error) {
	if s < 0 || s > 0xFFFF {
		return 0, lib.Fail(internal.EINVAL, "the status is 0 to 65535")
	}
	return C.uint16_t(s), nil
}

// Respond answers with a whole response (Responder::respond_bytes):
// content-length is set from body (nil is empty), and it returns once the
// response reached the connection. A status the library refuses (outside
// 100 to 999, or interim) is ErrProtocol, as is a body on a 204 or 304, and
// the exchange is spent either way: a second answer is ErrClosed.
func (x *Exchange) Respond(ctx context.Context, status Status, header *Fields, body []byte) error {
	code, err := statusArg(status)
	if err != nil {
		return err
	}
	var op *C.weida_http_responder_respond_bytes_op
	err = withFields(header, func(fields *C.weida_http_fields) error {
		var e internal.Record
		rc := x.responder.Call(func(p unsafe.Pointer) int {
			return int(C.go_http_responder_respond_bytes((*C.weida_http_responder)(p), code, fields, bytesIn(body), C.size_t(len(body)), &op, rec(&e)))
		})
		return check(rc, &e)
	})
	if err != nil {
		return err
	}
	defer x.responder.Close()
	defer C.weida_http_responder_respond_bytes_op_drop(op)
	return lib.Wait(ctx, &x.responder,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_http_responder_respond_bytes_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_http_responder_respond_bytes_op_wait(op, rec(e))) })
}

// RespondStream sends the response head (Responder::respond) and returns a
// BodyWriter for the body once the head reached the connection. With a
// content-length field the body must be exactly that long; without one it
// is chunked, and may end with trailers. Responses to HEAD, 204 and 304
// carry no body. The exchange is spent, as by Respond.
func (x *Exchange) RespondStream(ctx context.Context, status Status, header *Fields) (*BodyWriter, error) {
	code, err := statusArg(status)
	if err != nil {
		return nil, err
	}
	var op *C.weida_http_responder_respond_op
	err = withFields(header, func(fields *C.weida_http_fields) error {
		var e internal.Record
		rc := x.responder.Call(func(p unsafe.Pointer) int {
			return int(C.go_http_responder_respond((*C.weida_http_responder)(p), code, fields, &op, rec(&e)))
		})
		return check(rc, &e)
	})
	if err != nil {
		return nil, err
	}
	defer x.responder.Close()
	defer C.weida_http_responder_respond_op_drop(op)
	var out *C.weida_http_body_writer
	err = lib.Wait(ctx, &x.responder,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_http_responder_respond_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_http_responder_respond_op_wait(op, &out, rec(e))) })
	if err != nil {
		return nil, err
	}
	w := &BodyWriter{}
	return internal.Track(w, &w.h, unsafe.Pointer(out), dropBodyWriter), nil
}

// Close releases the exchange: its body, and its responder, which answers
// 500 when the exchange was not answered.
func (x *Exchange) Close() error {
	x.Body.Close()
	return x.responder.Close()
}

func (x *Exchange) String() string {
	return "Exchange(" + x.Method + " " + x.Path + ", " + x.Version.String() + ")"
}
