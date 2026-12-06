//go:build integration

package zmq

// The integration tier: the round trip over each transport, the endpoint
// surface of every socket type, the contexts, the REQ state machine and the
// peer snapshot (the Python package's tests/integration/test_sockets.py and
// test_options.py).

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

// ipcDir is a directory for ipc:// sockets, short enough for the 113-byte
// limit of an ipc endpoint (t.TempDir's path under macOS's temporary
// directory, with the test's name in it, is not).
func ipcDir(t *testing.T) string {
	t.Helper()
	dir := must(os.MkdirTemp("/tmp", "weida-zmq-"))(t)
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func TestReqRepRoundTripOverEveryTransport(t *testing.T) {
	for transport, endpoint := range map[string]string{
		"tcp":    "tcp://127.0.0.1:0",
		"ipc":    "ipc://" + filepath.Join(ipcDir(t), "round-trip.sock"),
		"inproc": "inproc://round-trip",
	} {
		t.Run(transport, func(t *testing.T) {
			ctx := t.Context()
			c := newContext(t, ContextOptions{"ZMQ_LINGER": time.Duration(0)})
			server := must(NewRepSocket(c, nil))(t)
			client := must(NewReqSocket(c, nil))(t)
			bound := must(server.Bind(ctx, endpoint))(t)
			ok(t, client.Connect(ctx, bound))
			for _, exchange := range [][2]string{{"Hello", "World"}, {"again", "and again"}} {
				// The REQ state machine is back in step after each exchange.
				ok(t, client.Send(ctx, frames(exchange[0])))
				expect(t, server, frames(exchange[0]))
				must(server.Send(ctx, frames(exchange[1])))(t)
				expect(t, client, frames(exchange[1]))
			}
			// A shutdown counts the sockets still open when its budget ran
			// out: a number, not an error. Closed, a socket is no longer
			// one of them.
			if n := must(c.Shutdown(ctx))(t); n != 2 {
				t.Errorf("a shutdown with two sockets open counts %d", n)
			}
			client.Close()
			server.Close()
			if n := must(c.Shutdown(ctx))(t); n != 0 {
				t.Errorf("a shutdown with both closed counts %d", n)
			}
		})
	}
}

func TestABoundTcpEndpointReportsThePortTheKernelChose(t *testing.T) {
	ctx := t.Context()
	socket := keep(t, must(NewRepSocket(newContext(t, nil), nil))(t))
	bound := must(socket.Bind(ctx, "tcp://127.0.0.1:0"))(t)
	if !strings.HasPrefix(bound, "tcp://127.0.0.1:") || bound == "tcp://127.0.0.1:0" {
		t.Errorf("bound %q", bound)
	}
	if last, found := must2(socket.LastEndpoint(ctx))(t); !found || last != bound {
		t.Errorf("the last endpoint %q, %v", last, found)
	}
}

func TestEverySocketTypeBindsConnectsAndDisconnects(t *testing.T) {
	// All eleven, with the endpoint surface every socket has.
	dir := ipcDir(t)
	c := newContext(t, nil)
	type endpointSocket interface {
		closer
		Bind(context.Context, string) (string, error)
		Connect(context.Context, string) error
		Unbind(context.Context, string) error
		Disconnect(context.Context, string) (Discarded, error)
		LastEndpoint(context.Context) (string, bool, error)
		SocketType() SocketType
	}
	makers := map[string]func() (endpointSocket, error){
		"REQ":    func() (endpointSocket, error) { return NewReqSocket(c, nil) },
		"REP":    func() (endpointSocket, error) { return NewRepSocket(c, nil) },
		"DEALER": func() (endpointSocket, error) { return NewDealerSocket(c, nil) },
		"ROUTER": func() (endpointSocket, error) { return NewRouterSocket(c, nil) },
		"PUB":    func() (endpointSocket, error) { return NewPubSocket(c, nil) },
		"SUB":    func() (endpointSocket, error) { return NewSubSocket(c, nil) },
		"XPUB":   func() (endpointSocket, error) { return NewXPubSocket(c, nil) },
		"XSUB":   func() (endpointSocket, error) { return NewXSubSocket(c, nil) },
		"PUSH":   func() (endpointSocket, error) { return NewPushSocket(c, nil) },
		"PULL":   func() (endpointSocket, error) { return NewPullSocket(c, nil) },
		"PAIR":   func() (endpointSocket, error) { return NewPairSocket(c, nil) },
	}
	for name, make := range makers {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			socket := keep(t, must(make())(t))
			if socket.SocketType().String() != name {
				t.Errorf("a %s announces %v", name, socket.SocketType())
			}
			if _, found := must2(socket.LastEndpoint(ctx))(t); found {
				t.Error("a fresh socket has a last endpoint")
			}
			bound := must(socket.Bind(ctx, "ipc://"+filepath.Join(dir, name+".sock")))(t)
			if last, _ := must2(socket.LastEndpoint(ctx))(t); last != bound {
				t.Errorf("the last endpoint %q, bound %q", last, bound)
			}
			ok(t, socket.Unbind(ctx, bound))
			// PAIR takes exactly one peer, so every type connects once.
			other := keep(t, must(make())(t))
			second := must(other.Bind(ctx, "inproc://"+name))(t)
			ok(t, socket.Connect(ctx, second))
			if d := must(socket.Disconnect(ctx, second))(t); d.Outgoing != 0 || d.Incoming != 0 {
				t.Errorf("a disconnect of an idle peer discarded %+v", d)
			}
		})
	}
}

func TestTheContextsAreTheConstructorsTheABIHas(t *testing.T) {
	ctx := t.Context()
	owned := newContext(t, ContextOptions{"ZMQ_MAX_SOCKETS": 17, "worker_threads": 2, "ZMQ_LINGER": 500 * time.Millisecond})
	if owned.MaxSockets() != 17 || owned.WorkerThreads() != 2 || owned.CloseBudget() != 500*time.Millisecond {
		t.Errorf("%v", owned)
	}
	// A context that shares another's worker threads is a context of its
	// own: its own ceiling and its own inproc:// namespace.
	shared := keep(t, must(owned.Sharing(ContextOptions{"ZMQ_MAX_SOCKETS": 3}))(t))
	socket := keep(t, must(NewPairSocket(shared, nil))(t))
	if bound := must(socket.Bind(ctx, "inproc://shared"))(t); bound != "inproc://shared" {
		t.Errorf("bound %q", bound)
	}
	// The same name is free in the other context: two contexts are two
	// ZeroMQ instances.
	twin := keep(t, must(NewPairSocket(owned, nil))(t))
	must(twin.Bind(ctx, "inproc://shared"))(t)
	if shared.SocketCount() != 1 || owned.SocketCount() != 1 || shared.MaxSockets() != 3 {
		t.Errorf("%v, %v", shared, owned)
	}
}

func TestTheReqStateMachineReportsEfsm(t *testing.T) {
	// EFSM is recoverable by discarding the socket, which Lazy Pirate needs.
	ctx := t.Context()
	c := newContext(t, nil)
	server, client := pair(t, must(NewRepSocket(c, nil))(t), must(NewReqSocket(c, nil))(t), "inproc://efsm")
	_, err := client.Recv(ctx)
	if e := failed(t, err); e.Kind != KindEFSM || e.Errno != "EFSM" {
		t.Errorf("a receive before a request: %#v", e)
	}
	ok(t, client.Send(ctx, frames("request")))
	if !must(client.AwaitingReply(ctx))(t) {
		t.Error("a REQ that sent its request awaits no reply")
	}
	if err := client.Send(ctx, frames("a second request")); !errors.Is(err, ErrFSM) {
		t.Errorf("a second request: %v", err)
	}
	expect(t, server, frames("request"))
	if !must(server.OwesReply(ctx))(t) {
		t.Error("a REP that received a request owes no reply")
	}
}

func TestAnIpcEndpointIsAPathThatExists(t *testing.T) {
	path := filepath.Join(ipcDir(t), "socket")
	socket := keep(t, must(NewRepSocket(newContext(t, nil), nil))(t))
	if bound := must(socket.Bind(t.Context(), "ipc://"+path))(t); bound != "ipc://"+path {
		t.Errorf("bound %q", bound)
	}
	if info := must(os.Stat(path))(t); info.Mode().Type() != os.ModeSocket {
		t.Errorf("%s is %v, not a socket", path, info.Mode())
	}
}

func TestAPeerSnapshotSaysWhatTheHandshakeAndTheKernelSay(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, nil)
	router := keep(t, must(NewRouterSocket(c, nil))(t))
	endpoint := must(router.Bind(ctx, "ipc://"+filepath.Join(ipcDir(t), "peers.sock")))(t)
	dealer := keep(t, must(NewDealerSocket(c, SocketOptions{"ZMQ_ROUTING_ID": []byte("worker-1")}))(t))
	ok(t, dealer.Connect(ctx, endpoint))
	ok(t, dealer.Send(ctx, frames("hello")))
	must(router.Recv(ctx))(t)

	accepted := must(router.Peers(ctx))(t)
	if len(accepted) != 1 {
		t.Fatalf("%d peers", len(accepted))
	}
	peer := accepted[0]
	if !peer.Connected || !peer.Announced || peer.RoutingID == nil || string(peer.RoutingID.Bytes()) != "worker-1" ||
		peer.Endpoint != "" || peer.UserID != nil {
		t.Errorf("the accepted peer %+v", peer)
	}
	// What the kernel says about a local peer: an observation, never a
	// reason to authorize. The process id is -1 where the platform reports
	// none.
	if cr := peer.Credentials; cr == nil || cr.UID != uint32(os.Getuid()) || cr.GID != uint32(os.Getgid()) ||
		(cr.PID != int64(os.Getpid()) && cr.PID != -1) {
		t.Errorf("the credentials %+v", peer.Credentials)
	}
	dialled := must(dealer.Peers(ctx))(t)
	if len(dialled) != 1 || dialled[0].Endpoint != endpoint || dialled[0].UserID != nil {
		t.Errorf("the dialled peer %+v", dialled)
	}
	if runtime.GOOS == "linux" && peer.Credentials.PID != int64(os.Getpid()) {
		t.Errorf("Linux reports the process id, not %d", peer.Credentials.PID)
	}
}

func TestAnHonouredRowChangesWhatTheSocketDoes(t *testing.T) {
	// ZMQ_RCVTIMEO set through the table, observed through a receive.
	ctx := t.Context()
	c := newContext(t, nil)
	sink := keep(t, must(NewPullSocket(c, SocketOptions{"ZMQ_RCVTIMEO": 50 * time.Millisecond}))(t))
	must(sink.Bind(ctx, "inproc://rcvtimeo"))(t)
	if _, err := sink.Recv(ctx); !errors.Is(err, ErrAgain) || failed(t, err).Errno != "EAGAIN" {
		t.Errorf("a receive past ZMQ_RCVTIMEO: %v", err)
	}
	// Without it the same receive waits, until its context ends.
	plain := keep(t, must(NewPullSocket(c, nil))(t))
	must(plain.Bind(ctx, "inproc://no-rcvtimeo"))(t)
	waiting, cancel := context.WithCancel(ctx)
	got := testkit.Async(func() (Multipart, error) { return plain.Recv(waiting) })
	testkit.UntilParked(t, "receiver.Recv", 1)
	cancel()
	if _, err := testkit.Await(got); !errors.Is(err, context.Canceled) {
		t.Errorf("a receive with no ZMQ_RCVTIMEO: %v", err)
	}
}

func TestASubscriptionSetAsAnOptionIsAppliedAtConstruction(t *testing.T) {
	c := newContext(t, nil)
	publisher, subscriber := pair(t, must(NewPubSocket(c, nil))(t),
		must(NewSubSocket(c, SocketOptions{"ZMQ_SUBSCRIBE": []byte("weather.")}))(t), "inproc://option-subscribe")
	publishedOnce(t, publisher, frames("weather.eu", "rain"))
	expect(t, subscriber, frames("weather.eu", "rain"))
}
