package zmq

// The unit tier: the context and the socket types, what they promise before
// any message crosses (the Python package's tests/unit/test_surface.py and
// test_shapes.py). No socket binds or connects.

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

// shapes is zmq_socket(3)'s table as the methods of each type: what it
// receives with, how it sends, whether it subscribes, splits, is a device
// end, and the rest of its own.
var shapes = map[any][]string{
	&ReqSocket{}:    {"Recv", "RecvNowait", "Send", "SendNowait", "AwaitingReply"},
	&RepSocket{}:    {"Recv", "RecvNowait", "Send", "OwesReply"},
	&DealerSocket{}: {"Recv", "RecvNowait", "Send", "SendNowait", "Split"},
	&RouterSocket{}: {"Recv", "RecvNowait", "Send", "SendNowait", "RoutingKeys", "Split"},
	&PubSocket{}:    {"Send", "SendNowait", "SubscriberCount", "AnybodyWants"},
	&SubSocket{}:    {"Recv", "RecvNowait", "Subscribe", "Unsubscribe", "Subscriptions"},
	&XPubSocket{}: {"Recv", "RecvNowait", "RecvForwarded", "Refuse", "Send", "SendNowait", "SubscriberCount",
		"AnybodyWants", "Subscribe", "Unsubscribe", "Split"},
	&XSubSocket{}:  {"Recv", "RecvNowait", "Send", "SendNowait", "Subscribe", "Unsubscribe", "Subscriptions", "Split"},
	&PushSocket{}:  {"Send", "SendNowait"},
	&PullSocket{}:  {"Recv", "RecvNowait"},
	&PairSocket{}:  {"Recv", "RecvNowait", "Send", "SendNowait", "HasPeer", "Split"},
	&DealerSend{}:  {"Send", "SendNowait"},
	&DealerRecv{}:  {"Recv", "RecvNowait"},
	&RouterSend{}:  {"Send", "SendNowait", "RoutingKeys"},
	&RouterRecv{}:  {"Recv", "RecvNowait", "RoutingKeys"},
	&PairSend{}:    {"Send", "SendNowait"},
	&PairRecv{}:    {"Recv", "RecvNowait"},
	&XPubPublish{}: {"Send", "SendNowait", "SubscriberCount", "AnybodyWants"},
	&XPubRecv{}:    {"Recv", "RecvNowait", "RecvForwarded", "Refuse", "Subscribe", "Unsubscribe"},
	&XSubSend{}:    {"Send", "SendNowait", "Subscribe", "Unsubscribe", "Subscriptions"},
	&XSubRecv{}:    {"Recv", "RecvNowait"},
}

// endpointMethods are what every socket has and no half has.
var endpointMethods = []string{"Bind", "Connect", "Unbind", "Disconnect", "LastEndpoint", "PeerCount", "Peers", "Monitor", "SocketType"}

func TestASocketTypeHasWhatItsPatternHas(t *testing.T) {
	for v, own := range shapes {
		typ := reflect.TypeOf(v)
		name := typ.Elem().Name()
		isHalf := !strings.HasSuffix(name, "Socket")
		want := map[string]bool{"Close": true, "String": true}
		for _, m := range own {
			want[m] = true
		}
		if !isHalf {
			for _, m := range endpointMethods {
				want[m] = true
			}
		}
		for i := range typ.NumMethod() {
			m := typ.Method(i).Name
			if !want[m] {
				t.Errorf("%s has %s, which its pattern has not", name, m)
			}
			delete(want, m)
		}
		for m := range want {
			t.Errorf("%s lacks %s", name, m)
		}
		// REQ and REP are not device ends (their alternation is the
		// application's to drive), nor is a half.
		_, device := v.(DeviceEnd)
		if device != (!isHalf && name != "ReqSocket" && name != "RepSocket") {
			t.Errorf("%s is a device end: %v", name, device)
		}
	}
	if len(shapes) != 21 {
		t.Errorf("%d types, want the eleven socket types and the ten halves", len(shapes))
	}
}

func TestEverySocketTypeSaysWhatItIs(t *testing.T) {
	c := newContext(t, nil)
	for _, s := range []struct {
		socket interface {
			SocketType() SocketType
			Close() error
		}
		zmq SocketType
	}{
		{must(NewReqSocket(c, nil))(t), SocketReq}, {must(NewRepSocket(c, nil))(t), SocketRep},
		{must(NewDealerSocket(c, nil))(t), SocketDealer}, {must(NewRouterSocket(c, nil))(t), SocketRouter},
		{must(NewPubSocket(c, nil))(t), SocketPub}, {must(NewSubSocket(c, nil))(t), SocketSub},
		{must(NewXPubSocket(c, nil))(t), SocketXPub}, {must(NewXSubSocket(c, nil))(t), SocketXSub},
		{must(NewPushSocket(c, nil))(t), SocketPush}, {must(NewPullSocket(c, nil))(t), SocketPull},
		{must(NewPairSocket(c, nil))(t), SocketPair},
	} {
		if got := s.socket.SocketType(); got != s.zmq {
			t.Errorf("%v announces %v", s.socket, got)
		}
		s.socket.Close()
	}
	pair := keep(t, must(NewPairSocket(c, nil))(t))
	if pair.String() != "zmq.PairSocket(PAIR)" {
		t.Errorf("%q", pair.String())
	}
	if got := c.String(); !strings.HasPrefix(got, "zmq.Context(sockets=1 max_sockets=1023") {
		t.Errorf("%q", got)
	}
}

func TestARefusedValueIsRefusedWhereItIsConfigured(t *testing.T) {
	_, err := NewContext(ContextOptions{"ZMQ_MAX_SOCKETS": 0})
	if e := failed(t, err); e.Kind != KindEINVAL || !strings.Contains(e.Message, "ZMQ_MAX_SOCKETS") {
		t.Errorf("ZMQ_MAX_SOCKETS 0: %#v", e)
	}
	if _, err := NewContext(ContextOptions{"worker_threads": 0}); !errors.Is(err, ErrInvalidValue) {
		t.Errorf("no worker threads: %v", err)
	}
	if _, err := NewContext(ContextOptions{"ZMQ_LINGER": -1}); !errors.Is(err, ErrInvalidValue) {
		t.Errorf("a negative close budget: %v", err)
	}
	if _, err := NewPairSocket(nil, nil); !errors.Is(err, ErrInval) {
		t.Errorf("a socket on no context: %v", err)
	}
}

func TestTheSocketCeilingIsTheContexts(t *testing.T) {
	c := newContext(t, ContextOptions{"ZMQ_MAX_SOCKETS": 1})
	first := keep(t, must(NewPairSocket(c, nil))(t))
	_, err := NewPairSocket(c, nil)
	if e := failed(t, err); e.Kind != KindEMFILE || e.Errno != "EMFILE" {
		t.Errorf("a second socket under a ceiling of one: %#v", e)
	}
	if first.SocketType() != SocketPair {
		t.Error(first)
	}
}

func TestCurrentAndSharingAreTheConstructorsTheABIHas(t *testing.T) {
	if _, err := CurrentContext(); !errors.Is(err, ErrMThread) || failed(t, err).Kind != KindEMTHREAD {
		t.Errorf("CurrentContext: %v", err)
	}
	owned := newContext(t, ContextOptions{"worker_threads": 2})
	shared := keep(t, must(owned.Sharing(ContextOptions{"ZMQ_MAX_SOCKETS": 3}))(t))
	if shared.WorkerThreads() != 2 || shared.MaxSockets() != 3 || owned.MaxSockets() != DefaultMaxSockets {
		t.Errorf("sharing %v: %v, %d workers", owned, shared, shared.WorkerThreads())
	}
}

func TestAContextMayShutDownAgainAndStaysReadable(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, nil)
	if c.SocketCount() != 0 || c.Terminated() {
		t.Errorf("a fresh context: %v", c)
	}
	if n := must(c.Shutdown(ctx))(t); n != 0 || !c.Terminated() {
		t.Errorf("a shutdown with no socket open: %d, terminated %v", n, c.Terminated())
	}
	// It stays readable after the shutdown, and a socket is refused.
	if c.MaxSockets() != DefaultMaxSockets {
		t.Errorf("max sockets after the shutdown: %d", c.MaxSockets())
	}
	if _, err := NewPairSocket(c, nil); !errors.Is(err, ErrTerm) {
		t.Errorf("a socket after the shutdown: %v", err)
	}
	if n := must(c.Shutdown(ctx))(t); n != 0 {
		t.Errorf("a second shutdown counts %d", n)
	}
}

func TestAClosedObjectIsRefusedWithoutCallingTheLibrary(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, nil)
	socket := must(NewPairSocket(c, nil))(t)
	socket.Close()
	socket.Close() // twice is nothing
	// A closed socket is not a socket, as libzmq answers.
	if _, err := socket.RecvNowait(); !errors.Is(err, ErrNotSock) {
		t.Errorf("RecvNowait on a closed socket: %v", err)
	}
	if err := socket.SendNowait(frames("x")); !errors.Is(err, ErrNotSock) {
		t.Errorf("SendNowait on a closed socket: %v", err)
	}
	if err := socket.Connect(ctx, "inproc://after"); !errors.Is(err, ErrNotSock) {
		t.Errorf("Connect on a closed socket: %v", err)
	}
	if c.SocketCount() != 0 {
		t.Errorf("a closed socket still counts: %d", c.SocketCount())
	}
	// A closed context and a closed monitor are the ABI's Closed.
	other := must(NewContext(nil))(t)
	other.Close()
	if _, err := NewPairSocket(other, nil); !errors.Is(err, ErrClosed) {
		t.Errorf("a socket on a closed context: %v", err)
	}
	if other.MaxSockets() != 0 || other.String() != "zmq.Context(closed)" {
		t.Errorf("a closed context reads %d, %v", other.MaxSockets(), other)
	}
	pull := keep(t, must(NewPullSocket(c, nil))(t))
	monitor := must(pull.Monitor(ctx))(t)
	monitor.Close()
	if _, err := monitor.Recv(ctx); !errors.Is(err, ErrClosed) {
		t.Errorf("Recv on a closed monitor: %v", err)
	}
}
