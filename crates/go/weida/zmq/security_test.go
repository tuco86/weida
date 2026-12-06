//go:build integration

package zmq

// The integration tier: PLAIN, CURVE and a ZAP handler written in Go (the
// Python package's tests/integration/test_security.py). 27/ZAP is an
// in-process request-reply dialog over inproc://zeromq.zap.01, so a handler
// is a RepSocket of this package bound there and nothing else. A refusal is
// proved by the absence of the message, not by the status code alone.

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// zapHandler is a ZAP handler answering what decide says, serving in a
// goroutine of its own until the test ends.
type zapHandler struct {
	mu       sync.Mutex
	requests []*ZapRequest
}

func startZap(t *testing.T, c *Context, decide func(*ZapRequest) (Multipart, error)) *zapHandler {
	t.Helper()
	socket := must(NewRepSocket(c, nil))(t)
	must(socket.Bind(t.Context(), ZapEndpoint))(t)
	h := &zapHandler{}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			wire, err := socket.Recv(ctx)
			if err != nil {
				return
			}
			request, err := DecodeZapRequest(wire)
			if err != nil {
				t.Error(err)
				return
			}
			h.mu.Lock()
			h.requests = append(h.requests, request)
			h.mu.Unlock()
			reply, err := decide(request)
			if err != nil {
				t.Error(err)
				return
			}
			if _, err := socket.Send(ctx, reply); err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() {
		stop()
		<-done
		socket.Close()
	})
	return h
}

func (h *zapHandler) asked() []*ZapRequest {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*ZapRequest(nil), h.requests...)
}

func plainServer() SocketOptions {
	return SocketOptions{"ZMQ_PLAIN_SERVER": true, "ZMQ_ZAP_DOMAIN": "test"}
}

func plainClient() SocketOptions {
	return SocketOptions{"ZMQ_PLAIN_USERNAME": "admin", "ZMQ_PLAIN_PASSWORD": "secret"}
}

func TestAGoZapHandlerAnswers200AndTheMessageFlows(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, ContextOptions{"worker_threads": 2})
	handler := startZap(t, c, func(r *ZapRequest) (Multipart, error) {
		if r.Domain != "test" || r.Mechanism != "PLAIN" || r.Plain == nil ||
			string(r.Plain.Username) != "admin" || string(r.Plain.Password) != "secret" || len(r.Credentials) != 2 {
			t.Errorf("the request %+v", r)
		}
		return ZapAllowed(r.RequestID, "admin", nil)
	})
	sink := keep(t, must(NewPullSocket(c, plainServer()))(t))
	endpoint := must(sink.Bind(ctx, "tcp://127.0.0.1:0"))(t)
	source := keep(t, must(NewPushSocket(c, plainClient()))(t))
	ok(t, source.Connect(ctx, endpoint))
	ok(t, source.Send(ctx, frames("authorized")))
	expect(t, sink, frames("authorized"))
	if len(handler.asked()) == 0 {
		t.Error("the handler was not asked")
	}
	// The user id the handler issued is on the peer, as its own type, and
	// it is not the routing id.
	var user *ZapUserID
	for _, p := range must(sink.Peers(ctx))(t) {
		if p.UserID != nil {
			user = p.UserID
			if p.RoutingID != nil && string(p.RoutingID.Bytes()) == string(*p.UserID) {
				t.Error("the user id is the routing id")
			}
		}
	}
	if user == nil || *user != "admin" {
		t.Errorf("a 200 carries the user id, not %v", user)
	}
}

func TestARefusalStopsTheConnectionBeforeAnyMessageFlows(t *testing.T) {
	for _, status := range []ZapStatus{ZapAuthenticationFailure, ZapTemporaryError, ZapInternalError} {
		t.Run(status.String(), func(t *testing.T) {
			ctx := t.Context()
			c := newContext(t, ContextOptions{"worker_threads": 2})
			handler := startZap(t, c, func(r *ZapRequest) (Multipart, error) {
				return ZapRefused(r.RequestID, status, "no")
			})
			sink := keep(t, must(NewPullSocket(c, plainServer()))(t))
			endpoint := must(sink.Bind(ctx, "tcp://127.0.0.1:0"))(t)
			source := keep(t, must(NewPushSocket(c, plainClient()))(t))
			ok(t, source.Connect(ctx, endpoint))
			// The send is a local queue operation, or finds nowhere to send;
			// what must not happen is the message arriving.
			sending, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			if err := source.Send(sending, frames("unauthorized")); err != nil && !errors.Is(err, context.DeadlineExceeded) {
				t.Error(err)
			}
			cancel()
			absent, cancel := context.WithTimeout(ctx, time.Second)
			if _, err := sink.Recv(absent); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("a message arrived through a refused connection: %v", err)
			}
			cancel()
			if len(handler.asked()) == 0 {
				t.Error("the handler was not asked before anything flowed")
			}
			for _, p := range must(sink.Peers(ctx))(t) {
				if p.UserID != nil {
					t.Errorf("a peer of the server was authorized: %v", p)
				}
			}
		})
	}
}

func TestCurveAuthenticatesBothEndsAndZapSeesTheClientsKey(t *testing.T) {
	ctx := t.Context()
	serverPublic, serverSecret := must2(CurveKeypair())(t)
	clientPublic, clientSecret := must2(CurveKeypair())(t)
	c := newContext(t, ContextOptions{"worker_threads": 2})
	handler := startZap(t, c, func(r *ZapRequest) (Multipart, error) {
		if r.Mechanism != "CURVE" || len(r.Credentials) != 1 {
			t.Errorf("the request %+v", r)
		}
		return ZapAllowed(r.RequestID, "curve-client", nil)
	})
	sink := keep(t, must(NewPullSocket(c, SocketOptions{
		"ZMQ_CURVE_SERVER": true, "ZMQ_CURVE_SECRETKEY": serverSecret, "ZMQ_ZAP_DOMAIN": "test",
	}))(t))
	endpoint := must(sink.Bind(ctx, "tcp://127.0.0.1:0"))(t)
	source := keep(t, must(NewPushSocket(c, SocketOptions{
		"ZMQ_CURVE_SERVERKEY": serverPublic.Z85(), "ZMQ_CURVE_PUBLICKEY": clientPublic, "ZMQ_CURVE_SECRETKEY": clientSecret,
	}))(t))
	ok(t, source.Connect(ctx, endpoint))
	ok(t, source.Send(ctx, frames("encrypted")))
	expect(t, sink, frames("encrypted"))
	asked := handler.asked()
	if len(asked) == 0 || len(asked[0].Credentials) != 1 || !must(NewCurveKey(asked[0].Credentials[0]))(t).Equal(clientPublic) {
		t.Error("the handler did not see the client's public key")
	}
	if peers := must(sink.Peers(ctx))(t); len(peers) != 1 || peers[0].UserID == nil || *peers[0].UserID != "curve-client" {
		t.Errorf("the peers %v", peers)
	}
}

func TestARoutingIDSetAsAnOptionIsWhatThePeerAnnounces(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, nil)
	router := keep(t, must(NewRouterSocket(c, nil))(t))
	endpoint := must(router.Bind(ctx, "inproc://routing-id"))(t)
	id := must(NewRoutingID([]byte("worker-3")))(t)
	dealer := keep(t, must(NewDealerSocket(c, SocketOptions{"ZMQ_ROUTING_ID": id}))(t))
	ok(t, dealer.Connect(ctx, endpoint))
	ok(t, dealer.Send(ctx, frames("hello")))
	if request := must(router.Recv(ctx))(t); string(request[0]) != "worker-3" {
		t.Errorf("ROUTER addresses the id the peer chose, not %q", request[0])
	}
	peers := must(router.Peers(ctx))(t)
	if len(peers) != 1 || peers[0].RoutingID == nil || *peers[0].RoutingID != id {
		t.Errorf("the peers %v", peers)
	}
	keys := must(router.RoutingKeys(ctx))(t)
	if len(keys) != 1 || string(keys[0].Key) != "worker-3" || keys[0].Generated {
		t.Errorf("the routing keys %+v", keys)
	}
}

func TestPlainWithoutAHandlerRefusesRatherThanAdmits(t *testing.T) {
	// "The handler SHALL start before any server starts", and if it did
	// not.
	ctx := t.Context()
	c := newContext(t, ContextOptions{"worker_threads": 2})
	sink := keep(t, must(NewPullSocket(c, plainServer()))(t))
	endpoint := must(sink.Bind(ctx, "tcp://127.0.0.1:0"))(t)
	source := keep(t, must(NewPushSocket(c, plainClient()))(t))
	ok(t, source.Connect(ctx, endpoint))
	sending, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	if err := source.Send(sending, frames("never arrives")); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Error(err)
	}
	cancel()
	absent, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if _, err := sink.Recv(absent); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a message arrived without a handler: %v", err)
	}
}

func TestARefusedConnectionIsAMonitorEvent(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, ContextOptions{"worker_threads": 2})
	startZap(t, c, func(r *ZapRequest) (Multipart, error) {
		return ZapRefused(r.RequestID, ZapAuthenticationFailure, "no")
	})
	sink := keep(t, must(NewPullSocket(c, plainServer()))(t))
	events := keep(t, must(sink.Monitor(ctx, EventHandshakeFailedAuth))(t))
	endpoint := must(sink.Bind(ctx, "tcp://127.0.0.1:0"))(t)
	source := keep(t, must(NewPushSocket(c, plainClient()))(t))
	ok(t, source.Connect(ctx, endpoint))
	if ev := must(events.Recv(ctx))(t); ev.ID != EventHandshakeFailedAuth {
		t.Errorf("%v", ev)
	}
}
