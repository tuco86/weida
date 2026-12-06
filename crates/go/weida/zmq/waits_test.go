//go:build integration

package zmq

// The integration tier: what a wait promises a caller of this package (the
// Python package's tests/integration/test_waits.py, test_sync.py and
// test_proactor.py, as the JavaScript and JVM packages ported them): what
// one goroutine does while another waits on the same socket, the two
// timeouts, what a send given up on leaves behind, Lazy Pirate, and Close
// ending a parked call.

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

func TestAParkedReceiveDoesNotStopConnectOrSubscribeOnTheSameSocket(t *testing.T) {
	// The C layer cancels a receive that waits for any other plain call on
	// the socket and the next try resumes it.
	ctx := t.Context()
	c := newContext(t, nil)
	publisher := keep(t, must(NewPubSocket(c, nil))(t))
	endpoint := must(publisher.Bind(ctx, "inproc://parked-then-connected"))(t)
	subscriber := keep(t, must(NewSubSocket(c, nil))(t))
	parked := testkit.Async(func() (Multipart, error) { return subscriber.Recv(ctx) })
	testkit.UntilParked(t, "receiver.Recv", 1)
	ok(t, subscriber.Subscribe(ctx, []byte("weather.")))
	ok(t, subscriber.Connect(ctx, endpoint))
	publishedOnce(t, publisher, frames("weather.eu", "rain"))
	if got := must(testkit.Await(parked))(t); !got.Equal(frames("weather.eu", "rain")) {
		t.Errorf("the parked receive got %q", got)
	}
}

func TestASendIsNotHeldUpByAReceiveParkedOnTheSameSocket(t *testing.T) {
	// A receive is a try and a watch, never a held wait: the DEALER that
	// waits for its answer still sends its next request, from another
	// goroutine, and the send goes first (docs/c/zmq.md, "Sockets and
	// threads"). Five rounds, as the Python package's blocking receive on
	// one thread and send on another.
	for round := range 5 {
		ctx := t.Context()
		c := newContext(t, nil)
		router, dealer := pair(t, must(NewRouterSocket(c, nil))(t), must(NewDealerSocket(c, nil))(t),
			fmt.Sprintf("inproc://behind-a-receive-%d", round))
		parked := testkit.Async(func() (Multipart, error) { return dealer.Recv(ctx) })
		testkit.UntilParked(t, "receiver.Recv", 1)
		ok(t, dealer.Send(ctx, frames("ask")))
		request := must(router.Recv(ctx))(t)
		if string(request[1]) != "ask" {
			t.Fatalf("round %d: %q", round, request)
		}
		must(router.Send(ctx, Multipart{request[0], []byte("answer")}))(t)
		if got := must(testkit.Await(parked))(t); !got.Equal(frames("answer")) {
			t.Fatalf("round %d: the parked receive got %q", round, got)
		}
	}
}

func TestATimeoutOnASendThatHasNoRoomLeavesTheMessageTheCallers(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, nil)
	source := keep(t, must(NewPushSocket(c, nil))(t))
	must(source.Bind(ctx, "inproc://no-room"))(t) // no worker: nowhere to send
	message := frames("mine")
	bounded, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if err := source.Send(bounded, message); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a send past its deadline: %v", err)
	}
	if !message.Equal(frames("mine")) {
		t.Errorf("the message is now %q", message)
	}
	// The send was withdrawn, not left to go once a worker comes.
	sink := keep(t, must(NewPullSocket(c, nil))(t))
	ok(t, sink.Connect(ctx, "inproc://no-room"))
	ok(t, source.Send(ctx, frames("sent")))
	expect(t, sink, frames("sent"))
	if _, err := sink.RecvNowait(); !errors.Is(err, ErrAgain) {
		t.Errorf("the withdrawn send arrived after all: %v", err)
	}
}

func TestASendThatWaitedSndtimeoIsTheLibrarysEagain(t *testing.T) {
	ctx := t.Context()
	source := keep(t, must(NewPushSocket(newContext(t, nil), SocketOptions{"ZMQ_SNDTIMEO": 50 * time.Millisecond}))(t))
	must(source.Bind(ctx, "inproc://sndtimeo"))(t)
	err := source.Send(ctx, frames("nowhere"))
	if e := failed(t, err); e.Code != CodeAgain || e.Errno != "EAGAIN" {
		t.Errorf("a send past ZMQ_SNDTIMEO: %#v, want the library's own EAGAIN", e)
	}
}

func TestAReceiveLoopAndASendLoopRunAtOnce(t *testing.T) {
	// One goroutine per socket: one receives while another sends.
	ctx := t.Context()
	c := newContext(t, ContextOptions{"worker_threads": 2})
	sink, source := pair(t, must(NewPullSocket(c, nil))(t), must(NewPushSocket(c, nil))(t), "tcp://127.0.0.1:0")
	consumed := testkit.Async(func() ([]string, error) {
		var got []string
		for range 100 {
			m, err := sink.Recv(ctx)
			if err != nil {
				return got, err
			}
			got = append(got, string(m[0]))
		}
		return got, nil
	})
	for n := range 100 {
		ok(t, source.Send(ctx, frames(strconv.Itoa(n))))
	}
	got := must(testkit.Await(consumed))(t)
	for n, s := range got {
		if s != strconv.Itoa(n) {
			t.Fatalf("message %d is %q", n, s)
		}
	}
}

func TestAPlainCallWaitsForTheSendThatHoldsTheSocket(t *testing.T) {
	// A send waiting for room holds the socket, so a plain call meanwhile
	// waits for it (B-402) and is made once the send ends, here given up.
	ctx := t.Context()
	c := newContext(t, nil)
	source := keep(t, must(NewPushSocket(c, nil))(t))
	must(source.Bind(ctx, "inproc://held"))(t)
	sending, cancel := context.WithCancel(ctx)
	sent := testkit.Async(func() (struct{}, error) { return struct{}{}, source.Send(sending, frames("waits")) })
	testkit.UntilParked(t, "(*port).wait", 1)
	count := testkit.Async(func() (int, error) { return source.PeerCount(ctx) })
	// The peer count does not return while the send holds the socket; a
	// nowait call answers EAGAIN at once instead.
	if err := source.SendNowait(frames("x")); !errors.Is(err, ErrAgain) || failed(t, err).Errno != "" {
		t.Errorf("SendNowait while a send holds the socket: %v", err)
	}
	select {
	case r := <-count:
		t.Fatalf("the peer count returned while the send held the socket: %v", r)
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	if _, err := testkit.Await(sent); !errors.Is(err, context.Canceled) {
		t.Errorf("the send: %v", err)
	}
	if n := must(testkit.Await(count))(t); n != 0 {
		t.Errorf("%d peers", n)
	}
}

// lazyPirate is the zguide's Lazy Pirate client: send, wait with a
// timeout, and on expiry throw the socket away and open a new one ("the only
// way to recover is to close and reopen the socket"). Each attempt carries
// its number, so a reply to an earlier attempt is recognisable as the stale
// reply it is. It returns the attempt that got a reply and the reply, or ""
// and nil when the retries are spent.
func lazyPirate(t *testing.T, open func() *ReqSocket, request string, retries int, timeout time.Duration) (string, Multipart) {
	t.Helper()
	client := open()
	for attempt := 1; attempt <= retries; attempt++ {
		sent := fmt.Sprintf("%s-attempt-%d", request, attempt)
		ok(t, client.Send(t.Context(), frames(sent)))
		ctx, cancel := context.WithTimeout(t.Context(), timeout)
		reply, err := client.Recv(ctx)
		cancel()
		if err == nil {
			client.Close()
			return sent, reply
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		// A REQ that timed out is out of step; the recipe discards it.
		client.Close()
		client = open()
	}
	client.Close()
	return "", nil
}

func TestLazyPirateGetsTheReplyToItsOwnRequest(t *testing.T) {
	// The guide's claim: an in-order reply, or abandonment; never a stale
	// one, never a hang.
	ctx := t.Context()
	c := newContext(t, ContextOptions{"worker_threads": 2})
	server := keep(t, must(NewRepSocket(c, nil))(t))
	endpoint := must(server.Bind(ctx, "tcp://127.0.0.1:0"))(t)
	open := func() *ReqSocket {
		s := must(NewReqSocket(c, nil))(t)
		ok(t, s.Connect(ctx, endpoint))
		return s
	}
	const timeout = 500 * time.Millisecond
	// The zguide's unreliable server, as one that answers too late: the
	// first reply goes to a socket the client has thrown away already, so
	// anything of it reaching the retry would be a stale reply.
	serving := testkit.Async(func() (struct{}, error) {
		for answer := range 2 {
			request, err := server.Recv(ctx)
			if err != nil {
				return struct{}{}, err
			}
			if answer == 0 {
				time.Sleep(timeout * 3 / 2)
			}
			if _, err := server.Send(ctx, Multipart{append([]byte("reply-to-"), request[0]...)}); err != nil {
				return struct{}{}, err
			}
		}
		return struct{}{}, nil
	})
	sent, reply := lazyPirate(t, open, "request", 3, timeout)
	must(testkit.Await(serving))(t)
	if reply == nil {
		t.Fatal("three retries against one late answer must succeed")
	}
	if !reply.Equal(frames("reply-to-"+sent)) || sent != "request-attempt-2" {
		t.Errorf("attempt %q got %q", sent, reply)
	}
}

func TestLazyPirateAbandonsRatherThanHanging(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, nil)
	server := keep(t, must(NewRepSocket(c, nil))(t)) // bound, never answering
	endpoint := must(server.Bind(ctx, "tcp://127.0.0.1:0"))(t)
	open := func() *ReqSocket {
		s := must(NewReqSocket(c, nil))(t)
		ok(t, s.Connect(ctx, endpoint))
		return s
	}
	if sent, reply := lazyPirate(t, open, "into the void", 2, 200*time.Millisecond); reply != nil || sent != "" {
		t.Errorf("a server that never answers is abandoned, not %q %q", sent, reply)
	}
}

func TestCloseEndsAReceiveParkedOnTheSocketWithEnotsock(t *testing.T) {
	// The reader shutdown pattern: a goroutine parked in Recv on a quiet
	// socket with no deadline, and another closing the socket to stop it,
	// which libzmq answers with ENOTSOCK there.
	ctx := t.Context()
	sink := must(NewPullSocket(newContext(t, nil), nil))(t)
	must(sink.Bind(ctx, "inproc://close-parked-recv"))(t)
	parked := testkit.Async(func() (Multipart, error) { return sink.Recv(ctx) })
	testkit.UntilParked(t, "receiver.Recv", 1)
	ok(t, sink.Close())
	if _, err := testkit.Await(parked); !errors.Is(err, ErrNotSock) {
		t.Errorf("the parked receive ended with %v", err)
	}
	// And the socket stays what it is: closed.
	if _, err := sink.Recv(ctx); !errors.Is(err, ErrNotSock) {
		t.Errorf("a receive after the close: %v", err)
	}
	if _, err := sink.RecvNowait(); !errors.Is(err, ErrNotSock) {
		t.Errorf("RecvNowait after the close: %v", err)
	}
}

func TestCloseEndsASendThatHasNoRoomWithEnotsock(t *testing.T) {
	ctx := t.Context()
	source := must(NewPushSocket(newContext(t, nil), nil))(t)
	must(source.Bind(ctx, "inproc://close-parked-send"))(t) // no worker, nowhere to send
	parked := testkit.Async(func() (struct{}, error) { return struct{}{}, source.Send(ctx, frames("nobody takes this")) })
	testkit.UntilParked(t, "(*port).wait", 1)
	ok(t, source.Close())
	if _, err := testkit.Await(parked); !errors.Is(err, ErrNotSock) {
		t.Errorf("the parked send ended with %v", err)
	}
	if err := source.Send(ctx, frames("after the close")); !errors.Is(err, ErrNotSock) {
		t.Errorf("a send after the close: %v", err)
	}
}
