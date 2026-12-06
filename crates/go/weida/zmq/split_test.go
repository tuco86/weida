//go:build integration

package zmq

// The integration tier: Split, a send and a receive in flight at once on
// the two halves of one socket's connections (the Python package's
// tests/integration/test_split.py and the JVM package's additions).

import (
	"context"
	"errors"
	"strings"
	"testing"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

func TestADealerSendsWhileItsReceiveIsParked(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, nil)
	server := keep(t, must(NewRouterSocket(c, nil))(t))
	must(server.Bind(ctx, "inproc://split-dealer"))(t)
	client := must(NewDealerSocket(c, nil))(t)
	ok(t, client.Connect(ctx, "inproc://split-dealer"))
	send, recv := must2(client.Split(ctx))(t)
	keep(t, send)
	keep(t, recv)
	parked := testkit.Async(func() (Multipart, error) { return recv.Recv(ctx) })
	testkit.UntilParked(t, "receiver.Recv", 1)
	ok(t, send.Send(ctx, frames("ask")))
	asked := must(server.Recv(ctx))(t)
	if string(asked[1]) != "ask" {
		t.Fatalf("%q", asked)
	}
	must(server.Send(ctx, Multipart{asked[0], []byte("answer")}))(t)
	if got := must(testkit.Await(parked))(t); !got.Equal(frames("answer")) {
		t.Errorf("the parked receive got %q", got)
	}
}

func TestPairHalvesCrossAtOnce(t *testing.T) {
	// Two PAIR sockets, each split, both directions in flight together.
	ctx := t.Context()
	c := newContext(t, nil)
	left := must(NewPairSocket(c, nil))(t)
	must(left.Bind(ctx, "inproc://split-pair"))(t)
	right := must(NewPairSocket(c, nil))(t)
	ok(t, right.Connect(ctx, "inproc://split-pair"))
	leftSend, leftRecv := must2(left.Split(ctx))(t)
	rightSend, rightRecv := must2(right.Split(ctx))(t)
	for _, h := range []closer{leftSend, leftRecv, rightSend, rightRecv} {
		keep(t, h)
	}
	atLeft := testkit.Async(func() (Multipart, error) { return leftRecv.Recv(ctx) })
	atRight := testkit.Async(func() (Multipart, error) { return rightRecv.Recv(ctx) })
	sends := []<-chan testkit.Result[struct{}]{
		testkit.Async(func() (struct{}, error) { return struct{}{}, leftSend.Send(ctx, frames("to-right")) }),
		testkit.Async(func() (struct{}, error) { return struct{}{}, rightSend.Send(ctx, frames("to-left")) }),
	}
	for _, s := range sends {
		must(testkit.Await(s))(t)
	}
	if got := must(testkit.Await(atRight))(t); !got.Equal(frames("to-right")) {
		t.Errorf("at the right %q", got)
	}
	if got := must(testkit.Await(atLeft))(t); !got.Equal(frames("to-left")) {
		t.Errorf("at the left %q", got)
	}
}

func TestAnXPubPublishesWhileSubscriptionsArrive(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, nil)
	publisher := must(NewXPubSocket(c, nil))(t)
	bound := must(publisher.Bind(ctx, "inproc://split-xpub"))(t)
	subscriber := keep(t, must(NewSubSocket(c, nil))(t))
	ok(t, subscriber.Subscribe(ctx, []byte("topic")))
	ok(t, subscriber.Connect(ctx, bound))
	publish, events := must2(publisher.Split(ctx))(t)
	keep(t, publish)
	keep(t, events)
	expect(t, events, frames("\x01topic"))
	if p := must(publish.Send(ctx, frames("topic", "body")))(t); p.Delivered != 1 {
		t.Errorf("%+v", p)
	}
	if n := must(publish.SubscriberCount(ctx))(t); n != 1 {
		t.Errorf("%d subscribers", n)
	}
	expect(t, subscriber, frames("topic", "body"))
}

func TestAnXSubSendsItsSubscriptionsFromItsSendingHalf(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, nil)
	publisher := keep(t, must(NewXPubSocket(c, nil))(t))
	bound := must(publisher.Bind(ctx, "inproc://split-xsub"))(t)
	xsub := must(NewXSubSocket(c, nil))(t)
	ok(t, xsub.Connect(ctx, bound))
	send, recv := must2(xsub.Split(ctx))(t)
	keep(t, send)
	keep(t, recv)
	ok(t, send.Subscribe(ctx, []byte("topic")))
	expect(t, publisher, frames("\x01topic"))
	if held := must(send.Subscriptions(ctx))(t); len(held) != 1 || string(held[0]) != "topic" {
		t.Errorf("%q", held)
	}
	publishedOnce(t, publisher, frames("topic", "body"))
	expect(t, recv, frames("topic", "body"))
}

func TestSplitRetiresTheSocket(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, nil)
	peer := keep(t, must(NewRouterSocket(c, nil))(t))
	bound := must(peer.Bind(ctx, "inproc://split-retired"))(t)
	socket := must(NewDealerSocket(c, nil))(t)
	ok(t, socket.Connect(ctx, bound))
	send, recv := must2(socket.Split(ctx))(t)
	keep(t, send)
	keep(t, recv)
	err := socket.Send(ctx, frames("through the old object"))
	if !errors.Is(err, ErrNotSock) || !strings.Contains(err.Error(), "split") {
		t.Errorf("a send on the split socket: %v", err)
	}
	if _, err := socket.RecvNowait(); !errors.Is(err, ErrNotSock) {
		t.Errorf("a receive on the split socket: %v", err)
	}
	// A second Split is the same refusal, not a second pair.
	if _, _, err := socket.Split(ctx); !errors.Is(err, ErrNotSock) {
		t.Errorf("a second split: %v", err)
	}
	// The halves work: retirement is about the old handle only.
	ok(t, send.SendNowait(frames("through the half")))
	if got := must(peer.Recv(ctx))(t); len(got) != 2 || string(got[1]) != "through the half" {
		t.Errorf("the peer received %q", got)
	}
}

func TestASplitWaitsForASendInFlightToEnd(t *testing.T) {
	// The C split waits inside C for an op that holds the socket; the
	// package retires the socket first, so no op starts after, and waits for
	// the ones in flight in Go.
	ctx := t.Context()
	c := newContext(t, nil)
	socket := must(NewPairSocket(c, nil))(t)
	must(socket.Bind(ctx, "inproc://split-waits"))(t) // no peer: a send waits
	sent := testkit.Async(func() (struct{}, error) { return struct{}{}, socket.Send(ctx, frames("first")) })
	testkit.UntilParked(t, "(*port).wait", 1)
	halves := testkit.Async(func() (*PairRecv, error) {
		send, recv, err := socket.Split(ctx)
		if send != nil {
			keep(t, send)
		}
		return recv, err
	})
	peer := keep(t, must(NewPairSocket(c, nil))(t))
	ok(t, peer.Connect(ctx, "inproc://split-waits"))
	must(testkit.Await(sent))(t)
	recv := keep(t, must(testkit.Await(halves))(t))
	expect(t, peer, frames("first"))
	ok(t, peer.Send(ctx, frames("back")))
	expect(t, recv, frames("back"))
}

func TestASplitWhoseContextEndsLeavesTheSocketAsItWas(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, nil)
	socket := keep(t, must(NewPairSocket(c, nil))(t))
	must(socket.Bind(ctx, "inproc://split-given-up"))(t)
	sending, cancelSend := context.WithCancel(ctx)
	sent := testkit.Async(func() (struct{}, error) { return struct{}{}, socket.Send(sending, frames("held")) })
	testkit.UntilParked(t, "(*port).wait", 1)
	splitting, cancelSplit := context.WithCancel(ctx)
	cancelSplit()
	if _, _, err := socket.Split(splitting); !errors.Is(err, context.Canceled) {
		t.Errorf("a split given up on: %v", err)
	}
	cancelSend()
	if _, err := testkit.Await(sent); !errors.Is(err, context.Canceled) {
		t.Errorf("the send: %v", err)
	}
	if _, err := socket.PeerCount(ctx); err != nil {
		t.Errorf("the socket a split gave up on: %v", err)
	}
}

func TestAClosedHalfIsClosed(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, nil)
	socket := must(NewDealerSocket(c, nil))(t)
	send, recv := must2(socket.Split(ctx))(t)
	keep(t, send)
	parked := testkit.Async(func() (Multipart, error) { return recv.Recv(ctx) })
	testkit.UntilParked(t, "receiver.Recv", 1)
	ok(t, recv.Close())
	if _, err := testkit.Await(parked); !errors.Is(err, ErrClosed) {
		t.Errorf("a receive parked on a closed half: %v", err)
	}
	if _, err := recv.RecvNowait(); !errors.Is(err, ErrClosed) {
		t.Errorf("a receive on a closed half: %v", err)
	}
}
