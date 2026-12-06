package http

// #include "weida_http_go.h"
import "C"

import (
	"context"
	"io"
	"runtime"
	"strconv"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Context owns a reactor, the library's, on which every client and server
// made from it runs; no goroutine drives it. The reactor shuts down in the
// background once the context and every client, server, response and
// exchange made from it are closed (R13), so closing the context first is
// fine. Several clients and servers share a reactor by sharing a context.
type Context struct{ h internal.Handle }

func dropContext(p unsafe.Pointer) { C.weida_http_context_drop((*C.weida_http_context)(p)) }

// NewContext creates a context owning a reactor of workerThreads threads;
// 0 is one per logical CPU, a negative number ErrInval.
func NewContext(workerThreads int) (*Context, error) {
	if workerThreads < 0 {
		return nil, lib.Fail(internal.EINVAL, "the worker threads are at least one")
	}
	if workerThreads == 0 {
		workerThreads = runtime.NumCPU()
	}
	var out *C.weida_http_context
	var e internal.Record
	if err := check(C.go_http_context_owned(C.uint64_t(workerThreads), &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	c := &Context{}
	return internal.Track(c, &c.h, unsafe.Pointer(out), dropContext), nil
}

// CurrentContext always fails with ErrRuntime: libweida_http owns its
// reactor and has no constructor that joins an ambient one, and a Go program
// has none to join. Kept so that a caller who looks for it learns why.
func CurrentContext() (*Context, error) {
	return nil, lib.Fail(int(CodeRuntime), "there is no ambient reactor: a Context owns its own")
}

// Close releases the caller's reference to the reactor, which lives on
// while anything made from it does.
func (c *Context) Close() error { return c.h.Close() }

func (c *Context) String() string { return "Context()" }

// orOwn is c, or for a nil c a context of the caller's own (one worker per
// logical CPU), whose reference release drops once what the caller made
// from it holds the reactor.
func orOwn(c *Context) (_ *Context, release func(), _ error) {
	if c != nil {
		return c, func() {}, nil
	}
	own, err := NewContext(0)
	if err != nil {
		return nil, nil, err
	}
	return own, func() { own.Close() }, nil
}

// Client is an HTTP client: requests to any origin over pooled connections,
// HTTP/1.1, HTTP/2 over TLS (by ALPN) and HTTP/3 over QUIC. It follows no
// redirects and stores no cookies: a 3xx is a response. Every method is
// safe to call from any goroutine; one client serves them all.
//
// Closing the client releases this reference to its pool: requests waiting
// on it return ErrClosed, and what they already received stays the
// caller's.
type Client struct{ h internal.Handle }

func dropClient(p unsafe.Pointer) { C.weida_http_client_drop((*C.weida_http_client)(p)) }

// NewClient creates a client on c's reactor with options (nil is the
// defaults), built and validated first: options the library cannot use are
// ErrConfiguration naming the option (Client::new). A nil c is a context of
// the client's own, as Python's Client() makes.
func NewClient(c *Context, options *ClientOptions) (*Client, error) {
	opts, err := options.build()
	if err != nil {
		return nil, err
	}
	defer C.weida_http_client_options_drop(opts)
	c, release, err := orOwn(c)
	if err != nil {
		return nil, err
	}
	defer release()
	var out *C.weida_http_client
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_http_client_new((*C.weida_http_context)(p), opts, &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	client := &Client{}
	return internal.Track(client, &client.h, unsafe.Pointer(out), dropClient), nil
}

// Request sends a request with a complete body and returns the response
// once its head arrived (Client::request). method is a token (MethodGet or
// any other), url an absolute http or https URL, header the request's
// fields (nil for none), body its bytes (nil for none). The body goes with
// a content-length, always when it is not empty and for POST, PUT and PATCH
// when it is. A request the server refused unprocessed is sent once more on
// a fresh connection.
//
// A 3xx or a 4xx is a response, not an error. A method that is not a token
// is ErrEncode, a URL the client cannot request ErrInvalidURL, https without
// TLS terms in the options or a connection-specific field ErrConfiguration,
// CONNECT ErrUnsupported, and a connection that cannot be made ErrIO or
// ErrTimeout (with the step as Condition). When ctx ends first the request
// is abandoned (its connection may be closed) and ctx's error returned; the
// client serves on.
func (c *Client) Request(ctx context.Context, method, url string, header *Fields, body []byte) (*Response, error) {
	m, u, err := methodAndURL(method, url)
	if err != nil {
		return nil, err
	}
	defer internal.Free(m)
	defer internal.Free(u)
	var op *C.weida_http_client_request_op
	err = withFields(header, func(fields *C.weida_http_fields) error {
		var e internal.Record
		rc := c.h.Call(func(p unsafe.Pointer) int {
			return int(C.go_http_client_request((*C.weida_http_client)(p), m, u, fields, bytesIn(body), C.size_t(len(body)), &op, rec(&e)))
		})
		return check(rc, &e)
	})
	if err != nil {
		return nil, err
	}
	defer C.weida_http_client_request_op_drop(op)
	var out *C.weida_http_response
	err = lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_http_client_request_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_http_client_request_op_wait(op, &out, rec(e))) })
	if err != nil {
		return nil, err
	}
	return newResponse(out)
}

// Open starts a request whose body the caller writes, in parts, then
// finishes (Client::open): the arguments are Request's without a body, and
// it returns once the connection is there to write on. Without a
// content-length field the body is chunked on HTTP/1.1. Never retried.
func (c *Client) Open(ctx context.Context, method, url string, header *Fields) (*OpenRequest, error) {
	m, u, err := methodAndURL(method, url)
	if err != nil {
		return nil, err
	}
	defer internal.Free(m)
	defer internal.Free(u)
	var op *C.weida_http_client_open_op
	err = withFields(header, func(fields *C.weida_http_fields) error {
		var e internal.Record
		rc := c.h.Call(func(p unsafe.Pointer) int {
			return int(C.go_http_client_open((*C.weida_http_client)(p), m, u, fields, &op, rec(&e)))
		})
		return check(rc, &e)
	})
	if err != nil {
		return nil, err
	}
	defer C.weida_http_client_open_op_drop(op)
	var out *C.weida_http_open_request
	err = lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_http_client_open_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_http_client_open_op_wait(op, &out, rec(e))) })
	if err != nil {
		return nil, err
	}
	o := &OpenRequest{}
	return internal.Track(o, &o.h, unsafe.Pointer(out), dropOpenRequest), nil
}

// methodAndURL are the C strings of a request's method and URL, which the
// caller frees.
func methodAndURL(method, url string) (*C.char, *C.char, error) {
	m, err := cString("method", method)
	if err != nil {
		return nil, nil, err
	}
	u, err := cString("url", url)
	if err != nil {
		internal.Free(m)
		return nil, nil, err
	}
	return m, u, nil
}

// Close releases the client: requests waiting on it return ErrClosed.
func (c *Client) Close() error { return c.h.Close() }

func (c *Client) String() string { return "Client()" }

// OpenRequest is a request whose body is still being written
// (OpenRequest): its writes run in order, each returning once its part
// reached the connection, which is the backpressure. Finish ends the body
// and returns the response. Closing it unfinished abandons the request; a
// write or a finish that fails or whose context ends leaves it unusable.
type OpenRequest struct{ h internal.Handle }

func dropOpenRequest(p unsafe.Pointer) {
	C.weida_http_open_request_drop((*C.weida_http_open_request)(p))
}

// Write sends p as the next part of the body (OpenRequest::write; copied
// now) and returns once it was handed to the connection. ErrProtocol past a
// declared content-length, ErrConnectionClosed once the request was
// finished.
func (o *OpenRequest) Write(ctx context.Context, p []byte) error {
	var op *C.weida_http_open_request_write_op
	var e internal.Record
	rc := o.h.Call(func(r unsafe.Pointer) int {
		return int(C.go_http_open_request_write((*C.weida_http_open_request)(r), bytesIn(p), C.size_t(len(p)), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return err
	}
	defer C.weida_http_open_request_write_op_drop(op)
	return lib.Wait(ctx, &o.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_http_open_request_write_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_http_open_request_write_op_wait(op, rec(e))) })
}

// Writer is o as an io.Writer whose writes wait with ctx, for io.Copy and
// the like: each Write is one part.
func (o *OpenRequest) Writer(ctx context.Context) io.Writer {
	return writer(func(p []byte) error { return o.Write(ctx, p) })
}

// Finish ends the body, with trailers when not nil (OpenRequest::finish,
// finish_with_trailers; on HTTP/1.1 only a chunked body carries them,
// ErrUnsupported otherwise), and returns the response once its head
// arrived. The request is spent: a later Write or Finish is
// ErrConnectionClosed. ErrProtocol short of a declared content-length.
func (o *OpenRequest) Finish(ctx context.Context, trailers *Fields) (*Response, error) {
	var op *C.weida_http_open_request_finish_op
	err := withFields(trailers, func(fields *C.weida_http_fields) error {
		var e internal.Record
		rc := o.h.Call(func(r unsafe.Pointer) int {
			if fields == nil {
				return int(C.go_http_open_request_finish((*C.weida_http_open_request)(r), &op, rec(&e)))
			}
			return int(C.go_http_open_request_finish_with_trailers((*C.weida_http_open_request)(r), fields, &op, rec(&e)))
		})
		return check(rc, &e)
	})
	if err != nil {
		return nil, err
	}
	defer C.weida_http_open_request_finish_op_drop(op)
	var out *C.weida_http_response
	err = lib.Wait(ctx, &o.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_http_open_request_finish_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_http_open_request_finish_op_wait(op, &out, rec(e))) })
	if err != nil {
		return nil, err
	}
	return newResponse(out)
}

// Close releases the request; one not finished is abandoned.
func (o *OpenRequest) Close() error { return o.h.Close() }

func (o *OpenRequest) String() string { return "OpenRequest()" }

// writer is an io.Writer of a function that sends one part.
type writer func(p []byte) error

func (w writer) Write(p []byte) (int, error) {
	if err := w(p); err != nil {
		return 0, err
	}
	return len(p), nil
}

// Response is what a request yields (Response { head, version, body }): the
// status, the version the exchange used and the fields, copied out when the
// head arrived, and the body, a stream the caller reads and closes, as
// net/http's Response.Body.
type Response struct {
	Status  Status
	Version HTTPVersion
	// Header is the response's fields, in the order they arrived.
	Header *Fields
	// Body is the response's body. Close it when done: a body closed
	// unread tells the connection the caller is not reading it, and the
	// connection serves the next request.
	Body *Body
}

func (r *Response) String() string {
	return "Response(" + strconv.Itoa(int(r.Status)) + ", " + r.Version.String() + ")"
}

// newResponse copies a response's head out, takes its body and drops the
// response, whose body is then the reader's alone.
func newResponse(p *C.weida_http_response) (*Response, error) {
	defer C.weida_http_response_drop(p)
	r := &Response{
		Status:  Status(C.weida_http_response_status(p)),
		Version: HTTPVersion(C.weida_http_response_version(p)),
	}
	var list *C.weida_http_field_list
	var e internal.Record
	if err := check(C.go_http_response_fields(p, &list, rec(&e)), &e); err != nil {
		return nil, err
	}
	r.Header = readFields(list)
	var reader *C.weida_http_body_reader
	if err := check(C.go_http_response_take_body(p, &reader, rec(&e)), &e); err != nil {
		return nil, err
	}
	r.Body = newBody(reader)
	return r, nil
}
