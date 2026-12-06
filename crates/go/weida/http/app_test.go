//go:build integration

package http

// The test application of the integration tier: a server loop written the
// way a program writes it, answering every exchange its server accepts, each
// in a goroutine of its own, until the server shuts down (the Python
// package's tests/integration/apps.py).
//
//   - /three: abc, naming the method, path, version and scheme it saw in
//     fields;
//   - /echo: the request body collected under 8 MiB, with the request's
//     x-in field answered as x-out;
//   - /stream: one, two, three as three writes with no length, then the
//     trailer x-end: done;
//   - /trailers: the request body read by chunks, and its x-in trailer
//     answered as the body;
//   - /forget: an exchange nobody answers (the 500 of a closed exchange);
//   - /refuse: a status the library refuses, which fails the respond;
//   - anything else: 404.
//
// What a handler saw that it should not have (an unexpected failure) is
// reported by stop, which every test calls.

import (
	"context"
	"net"
	"strconv"
	"sync"
	"testing"
)

// pattern is n bytes, every position distinct enough that a reordered or
// truncated echo cannot compare equal.
func pattern(n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte(i % 251)
	}
	return out
}

type app struct {
	server *Server
	// refused receives the failure of the respond of /refuse: the library
	// answers the client 500 before the failed respond returns to the
	// handler, so the client can see its response first.
	refused chan error

	mu     sync.Mutex
	errors []error
	done   chan struct{}
}

// serve runs the application on server until it shuts down; the test's
// end closes the server.
func serve(t *testing.T, server *Server) *app {
	t.Helper()
	a := &app{server: server, refused: make(chan error, 8), done: make(chan struct{})}
	t.Cleanup(func() { server.Close() })
	go a.loop()
	return a
}

// startApp is a plain server on loopback with the application running, and
// its base URL.
func startApp(t *testing.T, options *ServerOptions) (*app, string) {
	t.Helper()
	server := must(NewServer(nil, options))(t)
	address := must(server.BindTCP(t.Context(), "127.0.0.1:0"))(t)
	return serve(t, server), "http://" + address.String()
}

func (a *app) loop() {
	defer close(a.done)
	ctx := context.Background()
	var handlers sync.WaitGroup
	for x, err := range a.server.Exchanges(ctx) {
		if err != nil {
			a.failed(err)
			break
		}
		handlers.Add(1)
		go func() {
			defer handlers.Done()
			defer x.Close()
			if err := a.handle(ctx, x); err != nil {
				a.failed(err)
			}
		}()
	}
	handlers.Wait()
}

func (a *app) failed(err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.errors = append(a.errors, err)
}

func (a *app) handle(ctx context.Context, x *Exchange) error {
	switch x.Path {
	case "/three":
		fields, err := NewFields("x-method", x.Method, "x-path", x.Path, "x-version", x.Version.String(), "x-scheme", x.Scheme)
		if err != nil {
			return err
		}
		return x.Respond(ctx, StatusOK, fields, []byte("abc"))
	case "/echo":
		body, err := x.Body.ReadAll(ctx, 8<<20)
		if err != nil {
			return err
		}
		var fields Fields
		if in, ok := x.Header.Get("x-in"); ok {
			if err := fields.Add("x-out", in); err != nil {
				return err
			}
		}
		return x.Respond(ctx, StatusOK, &fields, body)
	case "/stream":
		w, err := x.RespondStream(ctx, StatusOK, nil)
		if err != nil {
			return err
		}
		defer w.Close()
		for _, part := range []string{"one", "two", "three"} {
			if err := w.Write(ctx, []byte(part)); err != nil {
				return err
			}
		}
		trailers, err := NewFields("x-end", "done")
		if err != nil {
			return err
		}
		return w.Finish(ctx, trailers)
	case "/trailers":
		for _, err := range x.Body.Chunks(ctx) {
			if err != nil {
				return err
			}
		}
		trailers, err := x.Body.Trailers()
		if err != nil {
			return err
		}
		answer := "none"
		if trailers != nil {
			answer, _ = trailers.Get("x-in")
		}
		return x.Respond(ctx, StatusOK, nil, []byte(answer))
	case "/forget":
		return nil
	case "/refuse":
		a.refused <- x.Respond(ctx, 1000, nil, nil)
		return nil
	}
	return x.Respond(ctx, StatusNotFound, nil, []byte{})
}

// stop shuts the server down, waits for the application to leave its loop,
// and reports what its handlers saw that they should not have.
func (a *app) stop(t *testing.T) {
	t.Helper()
	if err := a.server.Shutdown(t.Context()); err != nil {
		t.Errorf("shutdown: %v", err)
	}
	<-a.done
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, err := range a.errors {
		t.Errorf("the application: %v", err)
	}
}

// newHTTPClient is a client with options on a context of its own, closed
// at the test's end.
func newHTTPClient(t *testing.T, options *ClientOptions) *Client {
	t.Helper()
	c := must(NewClient(nil, options))(t)
	t.Cleanup(func() { c.Close() })
	return c
}

// get requests url with GET and reads the body whole.
func get(t *testing.T, c *Client, url string) (*Response, []byte) {
	t.Helper()
	r := must(c.Request(t.Context(), MethodGet, url, nil, nil))(t)
	defer r.Body.Close()
	return r, must(r.Body.ReadAll(t.Context(), 1<<20))(t)
}

// freePort is a port nobody listens on: one the OS handed out and took
// back.
func freePort(t *testing.T) string {
	t.Helper()
	l := must(net.Listen("tcp", "127.0.0.1:0"))(t)
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return strconv.Itoa(port)
}
