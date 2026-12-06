//go:build integration

package mqtt

// The integration tier against scripted peers: a publish that is never
// acknowledged, arguments refused before anything starts, what an
// acknowledgement, a delivery and the CONNACK carry, and what a CONNECT
// says (the Python package's tests/integration/test_hardening.py and the
// JVM package's AcksTest). Each value the package reads through an
// out-pointer is checked here, where every platform's job runs it with no
// broker installed: read in the same C expression as the call that writes
// it, gcc on x86-64 reads it before the call.

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

func TestGettersAndDisconnectDoNotWaitForAStalledPublish(t *testing.T) {
	p := plain(t)
	c := newContext(t, 0)
	client, events := must2(c.Connect(t.Context(), p.address, &ConnectOptions{ClientID: "blocked-1"}, nil))(t)
	defer events.Close()
	defer client.Close()
	stalled := testkit.Async(func() (Completion, error) {
		return client.Publish(t.Context(), &Message{Topic: "t", Payload: []byte("x"), QoS: AtLeastOnce})
	})
	testkit.UntilParked(t, "(*Client).Publish", 1)
	// If a getter or the disconnect waited for the stalled publish this
	// would hang, and go test's -timeout is the guard.
	if client.ClientID() != "blocked-1" || !strings.Contains(client.String(), "blocked-1") || client.SessionPresent() || client.IsEncrypted() {
		t.Errorf("%v", client)
	}
	session := must(client.Session())(t)
	defer session.Close()
	if session.ClientID() != "blocked-1" {
		t.Errorf("the session of the connection: %v", session)
	}
	must(client.Subscriptions())(t)
	if err := client.Disconnect(t.Context()); err != nil {
		t.Error(err)
	}
	if _, err := testkit.Await(stalled); err == nil {
		t.Error("the publish the disconnect ended succeeded")
	}
	if d, err := events.Recv(t.Context()); err != io.EOF {
		t.Errorf("after the disconnect: %v, %v", d, err)
	}
}

func TestBadArgumentsAreRefusedBeforeAnythingStarts(t *testing.T) {
	p := plain(t)
	c := newContext(t, 1)
	client, events := must2(c.Connect(t.Context(), p.address, &ConnectOptions{ClientID: "arguments-1"}, nil))(t)
	defer events.Close()
	defer client.Close()
	ctx := t.Context()
	err := client.DisconnectWith(ctx, DisconnectOptions{ReasonCode: 0x05})
	if !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "0x05 is not a DISCONNECT reason code") {
		t.Errorf("a byte that is no DISCONNECT code: %v", err)
	}
	if err := client.DisconnectWith(ctx, DisconnectOptions{SessionExpiry: duration(-time.Second)}); !errors.Is(err, ErrInval) {
		t.Errorf("a negative session expiry: %v", err)
	}
	if _, err := client.Publish(ctx, nil); !errors.Is(err, ErrInval) {
		t.Errorf("a nil message: %v", err)
	}
	if _, err := client.Subscribe(ctx, Subscription{Filter: "a/+", RetainHandling: 3}); !errors.Is(err, ErrInval) {
		t.Errorf("Retain Handling 3: %v", err)
	}
	if _, err := client.Unsubscribe(ctx, "a\x00b"); !errors.Is(err, ErrInval) {
		t.Errorf("a filter with a NUL: %v", err)
	}
	// Still connected: nothing was started.
	if err := client.DisconnectWith(ctx, DisconnectOptions{ReasonCode: DisconnectWithWillMessage}); err != nil {
		t.Error(err)
	}
}

func TestTheCodesOfAnAcknowledgementAndTheIdentifiersOfADeliveryReachGo(t *testing.T) {
	var puback atomic.Int64
	puback.Store(-1)
	p := startPeer(t, nil, func(l *link) {
		l.must(pCONNECT)
		// Maximum Packet Size (3.2.2.3.6), 4096.
		l.send(connack(false, 0, props(prop{0x27, []byte{0, 0, 0x10, 0}})))
		for {
			kind, _, body, err := l.read()
			if err != nil {
				return
			}
			r := &reader{b: body}
			switch kind {
			case pSUBSCRIBE:
				l.send(suback(r.u16(), 1, 0x87))
				l.send(publishPacket("a/b", []byte("one"), 1, 7))
			case pPUBACK:
				puback.Store(int64(r.u16()))
			case pUNSUBSCRIBE:
				l.send(unsuback(r.u16(), 0, 0x11))
			}
		}
	})
	c := newContext(t, 0)
	client, events := must2(c.Connect(t.Context(), p.address, &ConnectOptions{ClientID: "acks-1"}, nil))(t)
	defer events.Close()
	defer client.Close()
	if got := client.Server().MaximumPacketSize; got != 4096 {
		t.Errorf("the server's Maximum Packet Size: %d", got)
	}
	granted := must(client.Subscribe(t.Context(), Subscription{Filter: "a/+", QoS: 1}, Subscription{Filter: "b", QoS: 1}))(t)
	if !slices.Equal(granted, []byte{1, 0x87}) {
		t.Errorf("one code per filter, a refusal among them: %v", granted)
	}
	d := must(events.Recv(t.Context()))(t)
	if d.Topic != "a/b" || d.QoS != AtLeastOnce || d.PacketID != 7 {
		t.Errorf("%v, packet %d", d, d.PacketID)
	}
	if codes := must(client.Unsubscribe(t.Context(), "a/+", "b"))(t); !slices.Equal(codes, []byte{0, 0x11}) {
		t.Errorf("the UNSUBACK's codes: %v", codes)
	}
	if err := client.Disconnect(t.Context()); err != nil {
		t.Error(err)
	}
	if _, err := events.Recv(t.Context()); err != io.EOF {
		t.Errorf("after the disconnect: %v", err)
	}
	client.Close()
	p.ok(t)
	if got := puback.Load(); got != 7 {
		t.Errorf("the delivery was acknowledged with the identifier %d, want 7", got)
	}
}

// connectSeen connects with options to a peer that records the CONNECT,
// and returns what it said.
func connectSeen(t *testing.T, options *ConnectOptions) connect {
	t.Helper()
	seen := make(chan connect, 1)
	p := startPeer(t, nil, func(l *link) {
		seen <- parseConnect(l.must(pCONNECT))
		l.send(connack(false, 0, props()))
		l.drain()
	})
	c := newContext(t, 1)
	client, events := must2(c.Connect(t.Context(), p.address, options, nil))(t)
	got := <-seen
	if err := client.Disconnect(t.Context()); err != nil {
		t.Error(err)
	}
	client.Close()
	events.Close()
	p.ok(t)
	return got
}

func TestEveryOptionReachesTheConnect(t *testing.T) {
	got := connectSeen(t, &ConnectOptions{
		ClientID:                   "c",
		NoCleanStart:               true,
		KeepAlive:                  30 * time.Second,
		SessionExpiry:              5 * time.Minute,
		UserName:                   "alice",
		Password:                   []byte("secret"),
		Will:                       &Will{Topic: "status/c", Payload: []byte("gone"), QoS: AtLeastOnce, Retain: true},
		UserProperties:             []UserProperty{{"a", "1"}, {"a", "2"}},
		ReceiveMaximum:             7,
		MaximumPacketSize:          1 << 20,
		TopicAliasMaximum:          4,
		RequestResponseInformation: true,
		NoProblemInformation:       true,
	})
	// The flags: User Name, Password, Will Retain, Will QoS 1, Will, Clean
	// Start 0 (3.1.2.3).
	if got.clientID != "c" || got.keepAlive != 30 || got.flags != 0x80|0x40|0x20|0x08|0x04 {
		t.Errorf("client id %q, keep alive %d, flags 0x%02X", got.clientID, got.keepAlive, got.flags)
	}
	for id, want := range map[byte][]any{
		0x11: {300},                                      // Session Expiry Interval
		0x21: {7},                                        // Receive Maximum
		0x27: {1 << 20},                                  // Maximum Packet Size
		0x22: {4},                                        // Topic Alias Maximum
		0x19: {1},                                        // Request Response Information
		0x17: {0},                                        // Request Problem Information
		0x26: {[2]string{"a", "1"}, [2]string{"a", "2"}}, // User Property, in order
	} {
		if !slices.Equal(got.properties[id], want) {
			t.Errorf("property 0x%02X: %v, want %v", id, got.properties[id], want)
		}
	}
}

func TestTheDefaultsAreTheProtocols(t *testing.T) {
	// Clean Start 1, a keep alive of 60 s, problem information asked for
	// and response information not.
	got := connectSeen(t, &ConnectOptions{ClientID: "defaults"})
	problem, response := got.properties[0x17], got.properties[0x19]
	if got.keepAlive != 60 || got.flags != 0x02 || (problem != nil && !slices.Equal(problem, []any{1})) ||
		(response != nil && !slices.Equal(response, []any{0})) {
		t.Errorf("keep alive %d, flags 0x%02X, %v", got.keepAlive, got.flags, got.properties)
	}
}

func TestANegativeKeepAliveTurnsItOff(t *testing.T) {
	// 3.1.2.10: Keep Alive 0 disables the mechanism, and with it the
	// server's liveness detection.
	if got := connectSeen(t, &ConnectOptions{ClientID: "off", KeepAlive: -1}); got.keepAlive != 0 {
		t.Errorf("keep alive %d", got.keepAlive)
	}
}

func TestAnEndedContextEndsAConnectWithoutWaiting(t *testing.T) {
	// The connect is tried once and dropped, which aborts it: a peer that
	// never answers is not waited for.
	p := startPeer(t, nil, func(l *link) { l.drain() })
	c := newContext(t, 1)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := c.Connect(ctx, p.address, nil, nil); !errors.Is(err, context.Canceled) {
		t.Errorf("%v, want context.Canceled", err)
	}
	// And a connect whose context ends while it waits.
	ctx, cancel = context.WithCancel(t.Context())
	waiting := testkit.Async(func() (*Client, error) {
		client, _, err := c.Connect(ctx, p.address, nil, nil)
		return client, err
	})
	testkit.UntilParked(t, "(*Context).connect", 1)
	cancel()
	if _, err := testkit.Await(waiting); !errors.Is(err, context.Canceled) {
		t.Errorf("%v, want context.Canceled", err)
	}
}
