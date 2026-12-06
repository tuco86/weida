//go:build integration

package zmq

// The integration tier: sending and receiving on every pattern (the Python
// package's tests/integration/test_messages.py). A message crosses whole or
// not at all; the nowait calls are ZMQ_DONTWAIT; a receive whose context
// ends leaves the socket usable, which the next message on that same socket
// proves.

import (
	"context"
	"errors"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

// pair is a bound socket and a connected one, which the test closes at its
// end.
func pair[S, C closer](t *testing.T, server S, client C, endpoint string) (S, C) {
	t.Helper()
	keep(t, server)
	keep(t, client)
	bound := must(any(server).(interface {
		Bind(context.Context, string) (string, error)
	}).Bind(t.Context(), endpoint))(t)
	if err := any(client).(interface {
		Connect(context.Context, string) error
	}).Connect(t.Context(), bound); err != nil {
		t.Fatal(err)
	}
	return server, client
}

// publishedOnce publishes until a subscriber's queue took a copy: the
// zguide's slow joiner, which Published is the only way to know about.
func publishedOnce(t *testing.T, publisher interface {
	Send(context.Context, Multipart) (Published, error)
}, m Multipart) Published {
	t.Helper()
	for {
		p := must(publisher.Send(t.Context(), m))(t)
		if p.Delivered == 1 {
			return p
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// expect receives one message and holds it to want.
func expect(t *testing.T, r interface {
	Recv(context.Context) (Multipart, error)
}, want Multipart) {
	t.Helper()
	got := must(r.Recv(t.Context()))(t)
	if !got.Equal(want) {
		t.Fatalf("received %q, want %q", got, want)
	}
}

func TestAMultipartMessageCrossesWholeOrNotAtAll(t *testing.T) {
	c := newContext(t, nil)
	sink, source := pair(t, must(NewPullSocket(c, nil))(t), must(NewPushSocket(c, nil))(t), "inproc://atomic")
	ok(t, source.Send(t.Context(), frames("header", "", "body")))
	// One receive took the whole message, three frames and all, and a
	// second one has nothing to take.
	expect(t, sink, frames("header", "", "body"))
	if _, err := sink.RecvNowait(); !errors.Is(err, ErrAgain) {
		t.Errorf("a second receive: %v", err)
	}
}

func TestReqRep(t *testing.T) {
	c := newContext(t, nil)
	server, client := pair(t, must(NewRepSocket(c, nil))(t), must(NewReqSocket(c, nil))(t), "inproc://req-rep")
	ctx := t.Context()
	ok(t, client.Send(ctx, frames("question")))
	expect(t, server, frames("question"))
	if sent := must(server.Send(ctx, frames("answer")))(t); sent != Queued {
		t.Errorf("the reply was %v", sent)
	}
	expect(t, client, frames("answer"))
}

func TestDealerRouterCarryTheRoutingID(t *testing.T) {
	c := newContext(t, nil)
	router, dealer := pair(t, must(NewRouterSocket(c, nil))(t), must(NewDealerSocket(c, nil))(t), "inproc://dealer-router")
	ctx := t.Context()
	ok(t, dealer.Send(ctx, frames("work")))
	request := must(router.Recv(ctx))(t)
	if len(request) != 2 || string(request[1]) != "work" {
		t.Fatalf("ROUTER prepends the peer's routing key: %q", request)
	}
	if sent := must(router.Send(ctx, Multipart{request[0], []byte("result")}))(t); sent != Queued {
		t.Errorf("the reply was %v", sent)
	}
	expect(t, dealer, frames("result"))
	keys := must(router.RoutingKeys(ctx))(t)
	if len(keys) != 1 || string(keys[0].Key) != string(request[0]) || !keys[0].Generated {
		t.Errorf("the routing keys %+v, want the generated one of the DEALER", keys)
	}
}

func TestPushPull(t *testing.T) {
	c := newContext(t, nil)
	sink, source := pair(t, must(NewPullSocket(c, nil))(t), must(NewPushSocket(c, nil))(t), "inproc://pipeline")
	ok(t, source.Send(t.Context(), frames("task")))
	expect(t, sink, frames("task"))
}

func TestPubSubWithPrefixMatching(t *testing.T) {
	c := newContext(t, nil)
	publisher, subscriber := pair(t, must(NewPubSocket(c, nil))(t), must(NewSubSocket(c, nil))(t), "inproc://pub-sub")
	ctx := t.Context()
	ok(t, subscriber.Subscribe(ctx, []byte("weather.")))
	if p := publishedOnce(t, publisher, frames("weather.eu", "rain")); p.Dropped != 0 {
		t.Errorf("%+v", p)
	}
	expect(t, subscriber, frames("weather.eu", "rain"))
	// A topic nobody subscribed to reaches nobody, rather than being
	// filtered after it crossed.
	if p := must(publisher.Send(ctx, frames("sports.eu", "goal")))(t); p.Delivered != 0 || p.Unmatched != 1 {
		t.Errorf("an unmatched publish: %+v", p)
	}
	if n := must(publisher.SubscriberCount(ctx))(t); n != 1 {
		t.Errorf("%d subscribers", n)
	}
	if !must(publisher.AnybodyWants(ctx, []byte("weather.us")))(t) || must(publisher.AnybodyWants(ctx, []byte("sports")))(t) {
		t.Error("AnybodyWants does not say who wants what")
	}
	held := must(subscriber.Subscriptions(ctx))(t)
	if len(held) != 1 || string(held[0]) != "weather." {
		t.Errorf("the subscriptions held: %q", held)
	}
	ok(t, subscriber.Unsubscribe(ctx, []byte("weather.")))
}

func TestXPubXSubCarryTheSubscriptionItself(t *testing.T) {
	c := newContext(t, nil)
	xpub, xsub := pair(t, must(NewXPubSocket(c, nil))(t), must(NewXSubSocket(c, nil))(t), "inproc://xpub-xsub")
	ok(t, xsub.Subscribe(t.Context(), []byte("topic")))
	// An XPUB is given its subscribers' subscriptions as messages, in
	// libzmq's 1/0 form: what makes a pub/sub proxy possible.
	expect(t, xpub, frames("\x01topic"))
	publishedOnce(t, xpub, frames("topic", "payload"))
	expect(t, xsub, frames("topic", "payload"))
}

func TestPair(t *testing.T) {
	c := newContext(t, nil)
	left, right := pair(t, must(NewPairSocket(c, nil))(t), must(NewPairSocket(c, nil))(t), "inproc://pair")
	ctx := t.Context()
	ok(t, left.Send(ctx, frames("ping")))
	expect(t, right, frames("ping"))
	ok(t, right.Send(ctx, frames("pong")))
	expect(t, left, frames("pong"))
	if !must(left.HasPeer(ctx))(t) {
		t.Error("a connected PAIR has no peer")
	}
}

func TestTheNowaitCallsAreZmqDontwait(t *testing.T) {
	c := newContext(t, nil)
	ctx := t.Context()
	sink := keep(t, must(NewPullSocket(c, nil))(t))
	must(sink.Bind(ctx, "inproc://nowait"))(t)
	if _, err := sink.RecvNowait(); !errors.Is(err, ErrAgain) || failed(t, err).Kind != KindEAGAIN {
		t.Errorf("RecvNowait on an empty queue: %v", err)
	}
	source := keep(t, must(NewPushSocket(c, nil))(t))
	must(source.Bind(ctx, "inproc://nowait-send"))(t)
	if err := source.SendNowait(frames("task")); !errors.Is(err, ErrAgain) {
		t.Errorf("SendNowait with nowhere to send: %v", err)
	}
	// What is already there is taken.
	ok(t, source.Connect(ctx, "inproc://nowait"))
	ok(t, source.Send(ctx, frames("task")))
	for {
		m, err := sink.RecvNowait()
		if errors.Is(err, ErrAgain) {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if err != nil || !m.Equal(frames("task")) {
			t.Fatalf("%q, %v", m, err)
		}
		break
	}
}

func TestAReceiveWhoseContextEndsLeavesTheSocketUsable(t *testing.T) {
	// The proof is the next message on the same socket, not the absence of
	// an error.
	c := newContext(t, nil)
	server, client := pair(t, must(NewRepSocket(c, nil))(t), must(NewReqSocket(c, nil))(t), "inproc://canceled")
	ctx, cancel := context.WithCancel(t.Context())
	waiting := testkit.Async(func() (Multipart, error) { return server.Recv(ctx) })
	testkit.UntilParked(t, "receiver.Recv", 1)
	cancel()
	if _, err := testkit.Await(waiting); !errors.Is(err, context.Canceled) {
		t.Fatalf("a canceled receive: %v", err)
	}
	ok(t, client.Send(t.Context(), frames("after the cancellation")))
	expect(t, server, frames("after the cancellation"))
	must(server.Send(t.Context(), frames("still working")))(t)
	expect(t, client, frames("still working"))
}

func TestAReceiveThatTimesOutLosesNothing(t *testing.T) {
	c := newContext(t, nil)
	sink, source := pair(t, must(NewPullSocket(c, nil))(t), must(NewPushSocket(c, nil))(t), "inproc://timeouts")
	for range 3 {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		_, err := sink.Recv(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("a receive past its deadline: %v", err)
		}
	}
	ok(t, source.Send(t.Context(), frames("one")))
	ok(t, source.Send(t.Context(), frames("two")))
	expect(t, sink, frames("one"))
	expect(t, sink, frames("two"))
}

func TestTwoReceivesParkedOnOneSocketShareIt(t *testing.T) {
	// Queueing on one socket is serialisation, not a deadlock.
	c := newContext(t, nil)
	sink, source := pair(t, must(NewPullSocket(c, nil))(t), must(NewPushSocket(c, nil))(t), "inproc://two-receivers")
	first := testkit.Async(func() (Multipart, error) { return sink.Recv(t.Context()) })
	second := testkit.Async(func() (Multipart, error) { return sink.Recv(t.Context()) })
	testkit.UntilParked(t, "receiver.Recv", 2)
	ok(t, source.Send(t.Context(), frames("one")))
	ok(t, source.Send(t.Context(), frames("two")))
	got := map[string]bool{}
	for _, r := range []<-chan testkit.Result[Multipart]{first, second} {
		got[string(must(testkit.Await(r))(t)[0])] = true
	}
	if !got["one"] || !got["two"] {
		t.Errorf("the two receives took %v", got)
	}
}

func TestAMessageArrivingAsTheContextEndsIsReturnedOrLeftForTheNext(t *testing.T) {
	// Python's kept message, in Go: a receive that took a message in the
	// instant its context ended returns it, so a message is never taken and
	// dropped. 200 rounds of a cancel racing a message.
	c := newContext(t, nil)
	sink, source := pair(t, must(NewPullSocket(c, nil))(t), must(NewPushSocket(c, nil))(t), "inproc://race")
	for round := range 200 {
		ctx, cancel := context.WithCancel(t.Context())
		waiting := testkit.Async(func() (Multipart, error) { return sink.Recv(ctx) })
		ok(t, source.Send(t.Context(), frames("m")))
		cancel()
		if _, err := testkit.Await(waiting); err != nil {
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("round %d: %v", round, err)
			}
			expect(t, sink, frames("m"))
		}
	}
	if _, err := sink.RecvNowait(); !errors.Is(err, ErrAgain) {
		t.Errorf("a message left over after every round took its own: %v", err)
	}
}
