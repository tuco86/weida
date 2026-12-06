//go:build integration

package nng

// The integration tier: what a socket refuses when it opens or is told to
// dial (the Python package's tests/integration/test_refusals.py and
// test_endpoints.py): an option its protocol has no use for, a
// subscription on a socket with none, a transport the library does not
// speak, a TLS endpoint with no terms, and the receive limits of a socket
// and of one endpoint.

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestABufferAProtocolDoesNotHaveIsRefusedWhenTheSocketOpens(t *testing.T) {
	// REQ holds one transaction per context, so there is nothing to queue.
	c := newContext(t)
	o := &SocketOptions{SendDepth: ref(4)}
	_, err := NewReqSocket(c, o)
	if e := failed(t, err, KindENOTSUP); !strings.Contains(e.Message, "NNG_OPT_SENDBUF") {
		t.Errorf("%+v", e)
	}
	// The same options are fine on a socket type that has the buffer.
	held(NewPushSocket(c, o))(t)
}

func TestARefusedSocketDoesNotHoldAPlaceInTheContext(t *testing.T) {
	c := held(NewContext(&ContextConfig{MaxSockets: 1}))(t)
	_, err := NewReqSocket(c, &SocketOptions{SendDepth: ref(4)})
	failed(t, err, KindENOTSUP)
	_, err = NewPushSocket(c, &SocketOptions{Subscribe: [][]byte{[]byte("x")}})
	failed(t, err, KindENOTSUP)
	only := held(NewPullSocket(c, nil))(t)
	if c.SocketCount() != 1 {
		t.Errorf("%d sockets", c.SocketCount())
	}
	_, err = NewPullSocket(c, nil)
	failed(t, err, KindENOFILES)
	only.Close()
}

func TestASubscriptionOnASocketWithoutSubscriptionsIsRefusedByName(t *testing.T) {
	c := newContext(t)
	o := &SocketOptions{Subscribe: [][]byte{[]byte("weather.")}}
	_, err := NewPushSocket(c, o)
	if e := failed(t, err, KindENOTSUP); !strings.Contains(e.Message, "NNG_OPT_SUB_SUBSCRIBE") {
		t.Errorf("%+v", e)
	}
	held(NewSubSocket(c, o))(t)
}

func TestAnUnknownTransportIsRefusedWithWhatThisLibrarySpeaks(t *testing.T) {
	c := newContext(t)
	s := held(NewPullSocket(c, nil))(t)
	_, err := s.Listen(bg, "ws://127.0.0.1:0", nil)
	if e := failed(t, err, KindENOTSUP); !strings.Contains(strings.ToLower(e.Message), "websocket") {
		t.Errorf("%+v", e)
	}
}

func TestATLSEndpointWithNoTLSConfiguredIsRefused(t *testing.T) {
	// A TLS transport with no terms would be a TCP transport with a
	// different name, so the library refuses it rather than dialling.
	c := newContext(t)
	s := held(NewReqSocket(c, nil))(t)
	_, err := s.Dial(bg, "tls+tcp://127.0.0.1:9", nil)
	if e := failed(t, err, KindEINVAL); !strings.Contains(strings.ToLower(e.Message), "tls") {
		t.Errorf("%+v", e)
	}
	_, err = s.Listen(bg, "tls+tcp://127.0.0.1:0", nil)
	failed(t, err, KindEINVAL)
}

func TestAURLPastMaxAddrLenIsRefusedBeforeItIsParsed(t *testing.T) {
	c := newContext(t)
	s := held(NewPullSocket(c, nil))(t)
	_, err := s.Listen(bg, "inproc://"+strings.Repeat("n", MaxAddrLen), nil)
	if e := failed(t, err, KindEADDRINVAL); !strings.Contains(e.Message, fmt.Sprint(MaxAddrLen)) {
		t.Errorf("%+v", e)
	}
}

func TestRecvMaxSizeIsSettablePerSocketAndBoundsAPeersDeclaration(t *testing.T) {
	c := newContext(t)
	puller := held(NewPullSocket(c, &SocketOptions{RecvMaxSize: ref(uint64(64)), RecvTimeout: ref(time.Second)}))(t)
	pusher := held(NewPushSocket(c, nil))(t)
	connected(t, puller, pusher, "tcp://127.0.0.1:0")
	done(t, pusher.Send(bg, bytes.Repeat([]byte("x"), 128)))
	// The oversize message is refused from its declared length and the
	// connection ends; nothing arrives.
	_, err := puller.Recv(bg)
	failed(t, err, KindETIMEDOUT)
}

func TestAWrongProtocolPairingIsRefusedByTheDial(t *testing.T) {
	c := newContext(t)
	pull := held(NewPullSocket(c, nil))(t)
	url := must(pull.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	other := held(NewPullSocket(c, nil))(t)
	_, err := other.Dial(bg, url, nil)
	failed(t, err, KindEPROTO)
}

func TestNothingListeningIsARefusedConnection(t *testing.T) {
	// As Python's test: the listener's context is shut down, and the dial
	// comes from a second one. A socket's close promises only that it stops
	// dialling and accepting and destroys its pipes (docs/c/nng.md,
	// "Sockets", `_close`; weida_nng.h), not that the listening socket is
	// closed when it returns, so a dial on the same running context can
	// still reach it under load. A shutdown waits for the context's sockets
	// to be dropped (docs/c/nng.md, "The context").
	first := newContext(t)
	listener := must(NewPullSocket(first, nil))(t)
	url := must(listener.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	listener.Close()
	if outstanding := must(first.Shutdown(bg))(t); outstanding != 0 {
		t.Fatalf("%d sockets outlived the shutdown", outstanding)
	}
	dialer := held(NewPushSocket(newContext(t), nil))(t)
	_, err := dialer.Dial(bg, url, nil)
	failed(t, err, KindECONNREFUSED)
}

func TestASecondListenerOnOneAddressIsInUse(t *testing.T) {
	c := newContext(t)
	first := held(NewPullSocket(c, nil))(t)
	url := must(first.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	second := held(NewPullSocket(c, nil))(t)
	_, err := second.Listen(bg, url, nil)
	failed(t, err, KindEADDRINUSE)
}

func TestAListenerWithAReceiveLimitOfItsOwnEndsAConnectionThatExceedsIt(t *testing.T) {
	c := newContext(t)
	// The socket allows a megabyte; this listener allows 64 bytes.
	puller := held(NewPullSocket(c, &SocketOptions{RecvTimeout: ref(time.Second)}))(t)
	strict := must(puller.Listen(bg, "tcp://127.0.0.1:0", &EndpointOptions{RecvMaxSize: ref(uint64(64))}))(t)
	pusher := held(NewPushSocket(c, nil))(t)
	must(pusher.Dial(bg, strict, nil))(t)
	done(t, pusher.Send(bg, bytes.Repeat([]byte("x"), 128)))
	_, err := puller.Recv(bg)
	failed(t, err, KindETIMEDOUT)
	// Another listener of the same socket has the socket's limit.
	open := must(puller.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	other := held(NewPushSocket(c, nil))(t)
	must(other.Dial(bg, open, nil))(t)
	done(t, other.Send(bg, bytes.Repeat([]byte("y"), 128)))
	if got := must(puller.Recv(bg))(t); !bytes.Equal(got, bytes.Repeat([]byte("y"), 128)) {
		t.Fatalf("%q", got)
	}
}

func TestAnUnlimitedEndpointIsZero(t *testing.T) {
	c := newContext(t)
	puller := held(NewPullSocket(c, &SocketOptions{RecvMaxSize: ref(uint64(16)), RecvTimeout: ref(time.Second)}))(t)
	url := must(puller.Listen(bg, "tcp://127.0.0.1:0", &EndpointOptions{RecvMaxSize: ref(uint64(0))}))(t)
	pusher := held(NewPushSocket(c, nil))(t)
	must(pusher.Dial(bg, url, nil))(t)
	done(t, pusher.Send(bg, bytes.Repeat([]byte("z"), 4096)))
	if got := must(puller.Recv(bg))(t); len(got) != 4096 {
		t.Fatalf("%d bytes", len(got))
	}
}

func TestADiallerTakesEndpointOptionsToo(t *testing.T) {
	c := newContext(t)
	puller := held(NewPullSocket(c, &SocketOptions{RecvTimeout: ref(time.Second)}))(t)
	url := must(puller.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	// The dialler's limit bounds what it receives; a PUSH receives
	// nothing, so the dial with options simply works, as the listener's
	// does on the other side.
	pusher := held(NewPushSocket(c, nil))(t)
	must(pusher.Dial(bg, url, &EndpointOptions{RecvMaxSize: ref(uint64(8))}))(t)
	done(t, pusher.Send(bg, []byte("longer than eight bytes")))
	if got := must(puller.Recv(bg))(t); string(got) != "longer than eight bytes" {
		t.Fatalf("%q", got)
	}
	strict := held(NewPullSocket(c, &SocketOptions{RecvTimeout: ref(time.Second)}))(t)
	feeder := held(NewPushSocket(c, nil))(t)
	feeding := must(feeder.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	must(strict.Dial(bg, feeding, &EndpointOptions{RecvMaxSize: ref(uint64(8))}))(t)
	done(t, feeder.Send(bg, []byte("too long for this dialler")))
	_, err := strict.Recv(bg)
	failed(t, err, KindETIMEDOUT)
}
