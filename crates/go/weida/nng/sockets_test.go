//go:build integration

package nng

// The integration tier: the eleven protocols over real connections (the
// Python package's tests/integration/test_sockets.py and test_sync.py).
// The first test is a REQ/REP round trip over each of the three transports
// this package exposes; the rest assert the sentence each protocol's
// manual page claims (PUSH never discards, PUB is best effort and says how
// many copies it lost, SUB filters at the receiver, a surveyor's deadline
// starts at the send, BUS travels one hop) rather than merely that bytes
// moved.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

func TestARequestReachesAReplierAndTheReplyComesBack(t *testing.T) {
	for transport, url := range map[string]func(t *testing.T) string{
		"tcp":    func(*testing.T) string { return "tcp://127.0.0.1:0" },
		"ipc":    func(t *testing.T) string { return "ipc://" + ipcDir(t) + "/round-trip.sock" },
		"inproc": func(*testing.T) string { return "inproc://round-trip" },
	} {
		t.Run(transport, func(t *testing.T) {
			c := newContext(t)
			server := held(NewRepSocket(c, nil))(t)
			client := held(NewReqSocket(c, nil))(t)
			bound := must(server.Listen(bg, url(t), nil))(t)
			must(client.Dial(bg, bound, nil))(t)

			done(t, client.Send(bg, []byte("ping")))
			if got := must(server.Recv(bg))(t); string(got) != "ping" {
				t.Fatalf("%q", got)
			}
			done(t, server.Send(bg, []byte("pong")))
			if got := must(client.Recv(bg))(t); string(got) != "pong" {
				t.Fatalf("%q", got)
			}
		})
	}
}

func TestAReplyNobodyAskedForIsRefusedByName(t *testing.T) {
	c := newContext(t)
	server := held(NewRepSocket(c, nil))(t)
	must(server.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	e := failed(t, server.Send(bg, []byte("unasked")), KindESTATE)
	if e.Condition != "NNG_ESTATE" || !errors.Is(e, ErrState) {
		t.Errorf("%+v", e)
	}
}

func TestWorkReachesAPullerAndAPushWithoutOneTimesOut(t *testing.T) {
	c := newContext(t)
	puller := held(NewPullSocket(c, nil))(t)
	pusher := held(NewPushSocket(c, nil))(t)
	connected(t, puller, pusher, "tcp://127.0.0.1:0")
	done(t, pusher.Send(bg, []byte("task")))
	if got := must(puller.Recv(bg))(t); string(got) != "task" {
		t.Fatalf("%q", got)
	}
	// A PUSH never discards: with no eligible peer it waits and then says
	// so.
	alone := held(NewPushSocket(c, &SocketOptions{SendTimeout: ref(200 * time.Millisecond)}))(t)
	failed(t, alone.Send(bg, []byte("nowhere")), KindETIMEDOUT)
	failed(t, alone.SendNowait([]byte("nowhere")), KindETIMEDOUT)
}

func TestASubscriberIsSentOnlyWhatItAskedFor(t *testing.T) {
	c := newContext(t)
	publisher := held(NewPubSocket(c, nil))(t)
	subscriber := held(NewSubSocket(c, &SocketOptions{Subscribe: [][]byte{[]byte("weather.")}}))(t)
	connected(t, publisher, subscriber, "tcp://127.0.0.1:0")
	if subs := must(subscriber.Subscriptions())(t); len(subs) != 1 || string(subs[0]) != "weather." {
		t.Fatalf("%q", subs)
	}
	published := must(publisher.Send([]byte("sports.result")))(t)
	if published.Queued != 1 {
		t.Errorf("%v: the filter is the subscriber's, not the publisher's", published)
	}
	must(publisher.Send([]byte("weather.rain")))(t)
	if got := must(subscriber.Recv(bg))(t); string(got) != "weather.rain" {
		t.Fatalf("%q", got)
	}
	if subscriber.Discarded() != 1 {
		t.Errorf("%d discarded: the unsubscribed publication was dropped here", subscriber.Discarded())
	}
}

func TestSubscriptionsAreHeldUntilCanceled(t *testing.T) {
	c := newContext(t)
	subscriber := held(NewSubSocket(c, nil))(t)
	done(t, subscriber.Subscribe(nil))
	done(t, subscriber.Subscribe([]byte("a")))
	if subs := must(subscriber.Subscriptions())(t); len(subs) != 2 || subs[0] == nil || len(subs[0]) != 0 || string(subs[1]) != "a" {
		t.Fatalf("%q: the empty prefix is a subscription", subs)
	}
	done(t, subscriber.Unsubscribe([]byte("a")))
	failed(t, subscriber.Unsubscribe([]byte("a")), KindENOENT)
	if subs := must(subscriber.Subscriptions())(t); len(subs) != 1 {
		t.Fatalf("%q", subs)
	}
}

func TestAPublicationWithNoSubscriberReachesNobodyAndSucceeds(t *testing.T) {
	c := newContext(t)
	publisher := held(NewPubSocket(c, nil))(t)
	must(publisher.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	if published := must(publisher.Send([]byte("nobody is listening")))(t); published != (Broadcast{}) {
		t.Errorf("%v", published)
	}
}

func TestAPairTalksBothWays(t *testing.T) {
	c := newContext(t)
	first := held(NewPair1Socket(c, nil))(t)
	second := held(NewPair1Socket(c, nil))(t)
	connected(t, first, second, "tcp://127.0.0.1:0")
	done(t, second.Send(bg, []byte("hello")))
	if got := must(first.Recv(bg))(t); string(got) != "hello" {
		t.Fatalf("%q", got)
	}
	done(t, first.SendNowait([]byte("hello back")))
	if got := must(second.Recv(bg))(t); string(got) != "hello back" {
		t.Fatalf("%q", got)
	}
}

func TestASurveyReachesEveryRespondentAndTheDeadlineEndsIt(t *testing.T) {
	c := newContext(t)
	// The answers must come inside the survey; the window is generous so
	// a slow machine still makes it, and the last collect waits it out.
	surveyor := held(NewSurveyorSocket(c, &SocketOptions{SurveyTime: ref(2 * time.Second)}))(t)
	url := must(surveyor.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	respondents := []*RespondentSocket{held(NewRespondentSocket(c, nil))(t), held(NewRespondentSocket(c, nil))(t)}
	for _, r := range respondents {
		must(r.Dial(bg, url, nil))(t)
	}
	untilPipes(surveyor, 2)
	done(t, surveyor.Send(bg, []byte("who is there")))
	for _, r := range respondents {
		if got := must(r.Recv(bg))(t); string(got) != "who is there" {
			t.Fatalf("%q", got)
		}
		done(t, r.Send(bg, []byte("here")))
	}
	for range 2 {
		if got := must(surveyor.Recv(bg))(t); string(got) != "here" {
			t.Fatalf("%q", got)
		}
	}
	// The deadline started at the send, so the third collect ends it.
	_, err := surveyor.Recv(bg)
	failed(t, err, KindETIMEDOUT)
}

func TestABusMessageReachesEveryDirectlyConnectedPeer(t *testing.T) {
	c := newContext(t)
	hub := held(NewBusSocket(c, nil))(t)
	url := must(hub.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	spokes := []*BusSocket{held(NewBusSocket(c, nil))(t), held(NewBusSocket(c, nil))(t)}
	for _, s := range spokes {
		must(s.Dial(bg, url, nil))(t)
	}
	untilPipes(hub, 2)
	if b := must(hub.Send([]byte("to everyone")))(t); b != (Broadcast{Queued: 2}) {
		t.Errorf("%v", b)
	}
	for _, s := range spokes {
		if got := must(s.Recv(bg))(t); string(got) != "to everyone" {
			t.Fatalf("%q", got)
		}
	}
}

func TestAClosedSocketSaysSoRatherThanHanging(t *testing.T) {
	c := newContext(t)
	puller := held(NewPullSocket(c, nil))(t)
	must(puller.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	done(t, puller.CloseSocket())
	_, err := puller.Recv(bg)
	failed(t, err, KindECLOSED)
}

func TestACanceledReceiveLeavesTheSocketUsable(t *testing.T) {
	c := newContext(t)
	puller := held(NewPullSocket(c, nil))(t)
	pusher := held(NewPushSocket(c, nil))(t)
	connected(t, puller, pusher, "tcp://127.0.0.1:0")
	ctx, cancel := context.WithCancel(bg)
	waiting := testkit.Async(func() ([]byte, error) { return puller.Recv(ctx) })
	untilReceiving(t, 1)
	cancel()
	if _, err := testkit.Await(waiting); !errors.Is(err, context.Canceled) {
		t.Fatalf("%v, want the context's error", err)
	}
	done(t, pusher.Send(bg, []byte("after the cancel")))
	if got := must(puller.Recv(bg))(t); string(got) != "after the cancel" {
		t.Fatalf("%q", got)
	}
}

func TestAMessageTakenByACanceledReceiveIsReadByTheNextOne(t *testing.T) {
	c := newContext(t)
	puller := held(NewPullSocket(c, nil))(t)
	pusher := held(NewPushSocket(c, nil))(t)
	connected(t, puller, pusher, "tcp://127.0.0.1:0")
	ctx, cancel := context.WithCancel(bg)
	waiting := testkit.Async(func() ([]byte, error) { return puller.Recv(ctx) })
	untilReceiving(t, 1)
	// The message and the cancel race: the receive returns it or leaves its
	// take in flight for the next one, which never loses it.
	done(t, pusher.SendNowait([]byte("m1")))
	cancel()
	got, err := testkit.Await(waiting)
	if err != nil {
		got = must(puller.Recv(bg))(t)
	}
	if string(got) != "m1" {
		t.Fatalf("%q, %v", got, err)
	}
}

func TestAReceiveWhoseContextEndedLosesNothing(t *testing.T) {
	c := newContext(t)
	puller := held(NewPullSocket(c, nil))(t)
	pusher := held(NewPushSocket(c, nil))(t)
	connected(t, puller, pusher, "tcp://127.0.0.1:0")
	ctx, cancel := context.WithTimeout(bg, 50*time.Millisecond)
	defer cancel()
	if _, err := puller.Recv(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%v, want the deadline", err)
	}
	done(t, pusher.Send(bg, []byte("late")))
	if got := must(puller.Recv(bg))(t); string(got) != "late" {
		t.Fatalf("%q", got)
	}
}

func TestAnEndedContextTriesOnceAndDoesNotWait(t *testing.T) {
	c := newContext(t)
	puller := held(NewPullSocket(c, nil))(t)
	pusher := held(NewPushSocket(c, nil))(t)
	connected(t, puller, pusher, "tcp://127.0.0.1:0")
	ended, cancel := context.WithCancel(bg)
	cancel()
	if _, err := puller.Recv(ended); !errors.Is(err, context.Canceled) {
		t.Fatalf("%v, want the context's error", err)
	}
	done(t, pusher.Send(bg, []byte("queued")))
	for {
		// Once the message is queued, the one try an ended context makes
		// takes it.
		got, err := puller.Recv(ended)
		if err == nil {
			if string(got) != "queued" {
				t.Fatalf("%q", got)
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestTwoGoroutinesMayUseOneSocketAtOnce(t *testing.T) {
	// SP has no thread rule, so a parked receive does not hold the socket.
	c := newContext(t)
	left := held(NewPair0Socket(c, nil))(t)
	right := held(NewPair0Socket(c, nil))(t)
	connected(t, left, right, "tcp://127.0.0.1:0")
	receiving := testkit.Async(func() ([]byte, error) { return left.Recv(bg) })
	untilReceiving(t, 1)
	done(t, left.Send(bg, []byte("outbound")))
	if got := must(right.Recv(bg))(t); string(got) != "outbound" {
		t.Fatalf("%q", got)
	}
	done(t, right.Send(bg, []byte("inbound")))
	if got := must(testkit.Await(receiving))(t); string(got) != "inbound" {
		t.Fatalf("%q", got)
	}
	if _, err := left.RecvNowait(); !errors.Is(err, ErrWouldBlock) {
		t.Errorf("an empty socket: %v", err)
	}
}

func TestAWildcardListenReportsThePortItGot(t *testing.T) {
	c := newContext(t)
	s := held(NewPullSocket(c, nil))(t)
	url := must(s.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	if !strings.HasPrefix(url, "tcp://127.0.0.1:") || url == "tcp://127.0.0.1:0" {
		t.Errorf("%q", url)
	}
}

func TestADialThatDoesNotWaitFindsItsPeerLater(t *testing.T) {
	c := newContext(t)
	puller := held(NewPullSocket(c, nil))(t)
	pusher := held(NewPushSocket(c, nil))(t)
	url := must(puller.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	if got := must(pusher.DialNowait(url))(t); got != url {
		t.Errorf("%q, want %q", got, url)
	}
	done(t, pusher.Send(bg, []byte("whenever")))
	if got := must(puller.Recv(bg))(t); string(got) != "whenever" {
		t.Fatalf("%q", got)
	}
}

func TestAStalledReceiveBecomesAnErrorRatherThanAHang(t *testing.T) {
	c := newContext(t)
	puller := held(NewPullSocket(c, &SocketOptions{RecvTimeout: ref(200 * time.Millisecond)}))(t)
	must(puller.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	_, err := puller.Recv(bg)
	if e := failed(t, err, KindETIMEDOUT); e.Code != CodeTimedOut {
		t.Errorf("the socket's bound is the library's ETIMEDOUT: %+v", e)
	}
}

func TestAStalledSendBecomesAnErrorRatherThanAHang(t *testing.T) {
	c := newContext(t)
	pusher := held(NewPushSocket(c, &SocketOptions{SendTimeout: ref(200 * time.Millisecond)}))(t)
	failed(t, pusher.Send(bg, []byte("nowhere")), KindETIMEDOUT)
}

func TestAGoroutineBlockedInAReceiveDoesNotStopAnother(t *testing.T) {
	c := newContext(t)
	puller := held(NewPullSocket(c, nil))(t)
	url := must(puller.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	received := testkit.Async(func() ([]byte, error) { return puller.Recv(bg) })
	untilReceiving(t, 1)
	// This goroutine runs while the other one waits.
	pusher := held(NewPushSocket(c, nil))(t)
	must(pusher.Dial(bg, url, nil))(t)
	done(t, pusher.Send(bg, []byte("from the other goroutine")))
	if got := must(testkit.Await(received))(t); string(got) != "from the other goroutine" {
		t.Fatalf("%q", got)
	}
}
