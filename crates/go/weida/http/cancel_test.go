//go:build integration

package http

// The integration tier: waits whose context ends, handles closed under a
// wait, and many waits at once (the Python package's
// tests/integration/test_cancel.py and the deadlines of test_sync.py). A
// test acts on a wait only once testkit.UntilParked saw it parked, and a
// peer withholds what the wait waits for until then, so each outcome is
// certain; no test has a clock.

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

// boundServer is a server on loopback and its base URL; the test's end
// closes it.
func boundServer(t *testing.T) (*Server, string) {
	t.Helper()
	s := must(NewServer(nil, nil))(t)
	t.Cleanup(func() { s.Close() })
	return s, "http://" + must(s.BindTCP(t.Context(), "127.0.0.1:0"))(t).String()
}

// canceled runs wait in a goroutine of its own, cancels its context once
// the goroutine is parked inside caller, and returns what wait returned.
func canceled[T any](t *testing.T, caller string, wait func(ctx context.Context) (T, error)) (T, error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := testkit.Async(func() (T, error) { return wait(ctx) })
	testkit.UntilParked(t, caller, 1)
	cancel()
	return testkit.Await(result)
}

// heldStream answers the first exchange with "first", then "second" once
// release is closed.
func heldStream(t *testing.T, s *Server, release <-chan struct{}) <-chan testkit.Result[struct{}] {
	ctx := t.Context()
	return testkit.Async(func() (struct{}, error) {
		x, err := s.Accept(ctx)
		if err != nil {
			return struct{}{}, err
		}
		defer x.Close()
		w, err := x.RespondStream(ctx, StatusOK, nil)
		if err != nil {
			return struct{}{}, err
		}
		defer w.Close()
		if err := w.Write(ctx, []byte("first")); err != nil {
			return struct{}{}, err
		}
		<-release
		if err := w.Write(ctx, []byte("second")); err != nil {
			return struct{}{}, err
		}
		return struct{}{}, w.Finish(ctx, nil)
	})
}

func TestACanceledReceiveOfAChunkLosesNothing(t *testing.T) {
	s, base := boundServer(t)
	release := make(chan struct{})
	served := heldStream(t, s, release)
	r := must(newHTTPClient(t, nil).Request(t.Context(), MethodGet, base+"/", nil, nil))(t)
	defer r.Body.Close()
	if first := must(r.Body.Next(t.Context()))(t); string(first) != "first" {
		t.Fatalf("%q", first)
	}
	for range 3 {
		if _, err := canceled(t, "(*Body).Next", r.Body.Next); !errors.Is(err, context.Canceled) {
			t.Fatalf("%v, want context.Canceled", err)
		}
	}
	close(release)
	if second := must(r.Body.Next(t.Context()))(t); string(second) != "second" {
		t.Errorf("%q", second)
	}
	if _, err := r.Body.Next(t.Context()); err != io.EOF {
		t.Errorf("%v, want io.EOF", err)
	}
	must(testkit.Await(served))(t)
	must(0, s.Shutdown(t.Context()))(t)
}

func TestAReceiveWhoseContextEndsLeavesTheBodyToReadAll(t *testing.T) {
	s, base := boundServer(t)
	release := make(chan struct{})
	served := heldStream(t, s, release)
	r := must(newHTTPClient(t, nil).Request(t.Context(), MethodGet, base+"/", nil, nil))(t)
	defer r.Body.Close()
	must(r.Body.Next(t.Context()))(t)
	if _, err := canceled(t, "(*Body).Next", r.Body.Next); !errors.Is(err, context.Canceled) {
		t.Fatalf("%v, want context.Canceled", err)
	}
	close(release)
	if rest := must(r.Body.ReadAll(t.Context(), 100))(t); string(rest) != "second" {
		t.Errorf("%q", rest)
	}
	must(testkit.Await(served))(t)
	must(0, s.Shutdown(t.Context()))(t)
}

func TestACanceledAcceptLosesNothing(t *testing.T) {
	s, base := boundServer(t)
	for range 3 {
		if _, err := canceled(t, "(*Server).Accept", s.Accept); !errors.Is(err, context.Canceled) {
			t.Fatalf("%v, want context.Canceled", err)
		}
	}
	c := newHTTPClient(t, nil)
	request := testkit.Async(func() (*Response, error) { return c.Request(t.Context(), MethodGet, base+"/", nil, nil) })
	x := must(s.Accept(t.Context()))(t)
	must(0, x.Respond(t.Context(), StatusOK, nil, []byte("found")))(t)
	x.Close()
	r := must(testkit.Await(request))(t)
	defer r.Body.Close()
	if body := must(r.Body.ReadAll(t.Context(), 10))(t); string(body) != "found" {
		t.Errorf("%q", body)
	}
	must(0, s.Shutdown(t.Context()))(t)
}

func TestAnAcceptWhoseContextEndedLosesNothing(t *testing.T) {
	// A context that already ended tries once and does not wait.
	s, base := boundServer(t)
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Accept(ended); !errors.Is(err, context.Canceled) {
		t.Fatalf("%v, want context.Canceled", err)
	}
	c := newHTTPClient(t, nil)
	request := testkit.Async(func() (*Response, error) { return c.Request(t.Context(), MethodGet, base+"/", nil, nil) })
	x := must(s.Accept(t.Context()))(t)
	must(0, x.Respond(t.Context(), StatusOK, nil, []byte("late")))(t)
	x.Close()
	r := must(testkit.Await(request))(t)
	defer r.Body.Close()
	if body := must(r.Body.ReadAll(t.Context(), 10))(t); string(body) != "late" {
		t.Errorf("%q", body)
	}
	must(0, s.Shutdown(t.Context()))(t)
}

func TestACanceledRequestLeavesTheClientUsable(t *testing.T) {
	s, base := boundServer(t)
	c := newHTTPClient(t, nil)
	ctx, cancel := context.WithCancel(t.Context())
	slow := testkit.Async(func() (*Response, error) { return c.Request(ctx, MethodGet, base+"/", nil, nil) })
	held := must(s.Accept(t.Context()))(t) // the server has the request and says nothing
	testkit.UntilParked(t, "(*Client).Request", 1)
	cancel()
	if _, err := testkit.Await(slow); !errors.Is(err, context.Canceled) {
		t.Fatalf("%v, want context.Canceled", err)
	}
	held.Close()

	follow := testkit.Async(func() (*Response, error) { return c.Request(t.Context(), MethodGet, base+"/", nil, nil) })
	x := must(s.Accept(t.Context()))(t)
	must(0, x.Respond(t.Context(), StatusOK, nil, []byte("served")))(t)
	x.Close()
	r := must(testkit.Await(follow))(t)
	defer r.Body.Close()
	if body := must(r.Body.ReadAll(t.Context(), 10))(t); string(body) != "served" {
		t.Errorf("%q", body)
	}
	must(0, s.Shutdown(t.Context()))(t)
}

func TestARequestWhoseContextEndsIsAbandonedAndTheClientServesOn(t *testing.T) {
	// The server answers the abandoned request after the client gave up
	// on it (its connection may be gone: the answer may fail), then serves
	// the next one.
	s, base := boundServer(t)
	c := newHTTPClient(t, nil)
	accepted := make(chan struct{})
	release := make(chan struct{})
	serving := testkit.Async(func() (struct{}, error) {
		first, err := s.Accept(t.Context())
		close(accepted)
		if err != nil {
			return struct{}{}, err
		}
		<-release
		_ = first.Respond(t.Context(), StatusOK, nil, []byte("too late"))
		first.Close()
		for x, err := range s.Exchanges(t.Context()) {
			if err != nil {
				return struct{}{}, err
			}
			err = x.Respond(t.Context(), StatusOK, nil, []byte("served"))
			x.Close()
			if err != nil {
				return struct{}{}, err
			}
		}
		return struct{}{}, nil
	})
	ctx, cancel := context.WithCancel(t.Context())
	abandoned := testkit.Async(func() (*Response, error) { return c.Request(ctx, MethodGet, base+"/", nil, nil) })
	<-accepted // the server has the request and says nothing
	testkit.UntilParked(t, "(*Client).Request", 1)
	cancel()
	if _, err := testkit.Await(abandoned); !errors.Is(err, context.Canceled) {
		t.Fatalf("%v, want context.Canceled", err)
	}
	close(release)
	if _, body := get(t, c, base+"/"); string(body) != "served" {
		t.Errorf("%q", body)
	}
	must(0, s.Shutdown(t.Context()))(t)
	must(testkit.Await(serving))(t)
}

func TestACallerWhoStopsWaitingLeavesTheRequestRunning(t *testing.T) {
	// Python's wait_for(shield(request)): a caller whose own wait ends
	// stops waiting, and the request, whose context did not end, runs on.
	s, base := boundServer(t)
	c := newHTTPClient(t, nil)
	request := testkit.Async(func() (*Response, error) { return c.Request(t.Context(), MethodGet, base+"/", nil, nil) })
	x := must(s.Accept(t.Context()))(t)
	defer x.Close()
	waited, cancel := context.WithCancel(t.Context())
	cancel()
	select {
	case <-waited.Done():
	case r := <-request:
		t.Fatalf("the request ended unanswered: %v", r)
	}
	must(0, x.Respond(t.Context(), StatusOK, nil, []byte("x")))(t)
	r := must(testkit.Await(request))(t)
	r.Body.Close()
	if r.Status != StatusOK {
		t.Errorf("%s", r)
	}
	must(0, s.Shutdown(t.Context()))(t)
}

func TestAServerShutDownUnderAWaitingIterationEndsIt(t *testing.T) {
	s, _ := boundServer(t)
	drained := testkit.Async(func() ([]*Exchange, error) {
		var all []*Exchange
		for x, err := range s.Exchanges(t.Context()) {
			if err != nil {
				return all, err
			}
			all = append(all, x)
		}
		return all, nil
	})
	testkit.UntilParked(t, "(*Server).Accept", 1)
	must(0, s.Shutdown(t.Context()))(t)
	if all, err := testkit.Await(drained); err != nil || len(all) != 0 {
		t.Errorf("%v, %v", all, err)
	}
}

func TestAServerClosedUnderAWaitingAcceptEndsItWithClosed(t *testing.T) {
	s, _ := boundServer(t)
	accepting := testkit.Async(func() (*Exchange, error) { return s.Accept(t.Context()) })
	testkit.UntilParked(t, "(*Server).Accept", 1)
	s.Close()
	if _, err := testkit.Await(accepting); !errors.Is(err, ErrClosed) {
		t.Errorf("%v, want ErrClosed", err)
	}
}

func TestABodyClosedUnderAWaitingReceiveEndsItWithClosed(t *testing.T) {
	s, base := boundServer(t)
	release := make(chan struct{})
	served := heldStream(t, s, release)
	r := must(newHTTPClient(t, nil).Request(t.Context(), MethodGet, base+"/", nil, nil))(t)
	must(r.Body.Next(t.Context()))(t)
	receiving := testkit.Async(func() ([]byte, error) { return r.Body.Next(t.Context()) })
	testkit.UntilParked(t, "(*Body).Next", 1)
	r.Body.Close()
	if _, err := testkit.Await(receiving); !errors.Is(err, ErrClosed) {
		t.Errorf("%v, want ErrClosed", err)
	}
	close(release)
	testkit.Await(served) // the abandoned body may fail the server's write
	must(0, s.Shutdown(t.Context()))(t)
}

func TestTwoHundredRequestsInFlightAllFinish(t *testing.T) {
	// Every request waits for a reply the server of this process has to
	// make, and the server's own waits are as many. No assertion about
	// time: it ends or it hangs.
	a, base := startApp(t, nil)
	c := newHTTPClient(t, nil)
	results := make([]<-chan testkit.Result[[]byte], 200)
	for n := range results {
		results[n] = testkit.Async(func() ([]byte, error) {
			r, err := c.Request(t.Context(), MethodPost, base+"/echo", nil, pattern(1000+n))
			if err != nil {
				return nil, err
			}
			defer r.Body.Close()
			return r.Body.ReadAll(t.Context(), 1<<20)
		})
	}
	for n, result := range results {
		if body, err := testkit.Await(result); err != nil || !bytes.Equal(body, pattern(1000+n)) {
			t.Errorf("request %d: %v, %d bytes", n, err, len(body))
		}
	}
	a.stop(t)
}

func TestAHundredTakesWaitingLeaveRoomForTheNext(t *testing.T) {
	// A hundred response bodies each wait for a chunk, and then a second
	// server has to accept one request, a take that starts only now. No
	// assertion about time: it ends or it hangs.
	ctx := t.Context()
	s, base := boundServer(t)
	release := make(chan struct{})
	serving := testkit.Async(func() (struct{}, error) {
		done := make(chan error, 100)
		n := 0
		for x, err := range s.Exchanges(ctx) {
			if err != nil {
				return struct{}{}, err
			}
			n++
			go func() {
				defer x.Close()
				w, err := x.RespondStream(ctx, StatusOK, nil)
				if err != nil {
					done <- err
					return
				}
				defer w.Close()
				<-release
				if err := w.Write(ctx, []byte("x")); err != nil {
					done <- err
					return
				}
				done <- w.Finish(ctx, nil)
			}()
		}
		for range n {
			if err := <-done; err != nil {
				return struct{}{}, err
			}
		}
		return struct{}{}, nil
	})
	c := newHTTPClient(t, nil)
	responses := make([]*Response, 100)
	for i := range responses {
		responses[i] = must(c.Request(ctx, MethodGet, base+"/hold", nil, nil))(t)
	}
	takes := make([]<-chan testkit.Result[[]byte], 100)
	for i, r := range responses {
		takes[i] = testkit.Async(func() ([]byte, error) { return r.Body.Next(ctx) })
	}
	testkit.UntilParked(t, "(*Body).Next", 100)

	other, otherBase := boundServer(t)
	quick := testkit.Async(func() (*Response, error) { return c.Request(ctx, MethodGet, otherBase+"/quick", nil, nil) })
	x := must(other.Accept(ctx))(t)
	must(0, x.Respond(ctx, StatusOK, nil, []byte("ok")))(t)
	x.Close()
	r := must(testkit.Await(quick))(t)
	r.Body.Close()
	if r.Status != StatusOK {
		t.Errorf("%s", r)
	}
	must(0, other.Shutdown(ctx))(t)

	close(release)
	for i, take := range takes {
		if chunk, err := testkit.Await(take); err != nil || string(chunk) != "x" {
			t.Errorf("take %d: %q, %v", i, chunk, err)
		}
		responses[i].Body.Close()
	}
	must(0, s.Shutdown(ctx))(t)
	must(testkit.Await(serving))(t)
}
