//go:build integration

package nng

// The integration tier: how things end (the Python package's
// tests/integration/test_lifecycle.py): a context's shutdown and the
// sockets it reports, a handle closed under a wait, a socket's protocol
// and its String, and the values that outlive the one they were made from.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

func TestAShutdownReportsTheSocketsStillOpenAndRefusesNewOnes(t *testing.T) {
	c := held(NewContext(&ContextConfig{CloseBudget: ref(50 * time.Millisecond)}))(t)
	open := held(NewPullSocket(c, nil))(t)
	if c.SocketCount() != 1 || c.Closed() {
		t.Fatalf("%d sockets, closed %v", c.SocketCount(), c.Closed())
	}
	if n := must(c.Shutdown(bg))(t); n != 1 {
		t.Errorf("%d sockets outlived the budget, want the one this test holds", n)
	}
	if !c.Closed() {
		t.Error("a shut context is not closed")
	}
	if n := must(c.Shutdown(bg))(t); n != 1 {
		t.Errorf("a second shutdown answers %d, not the first's", n)
	}
	_, err := NewPushSocket(c, nil)
	if e := failed(t, err, KindECLOSED); e.Code != CodeObjectClosed {
		t.Errorf("%+v", e)
	}
	if !strings.HasPrefix(c.String(), "Context(closed") {
		t.Errorf("%q", c.String())
	}
	if open.Protocol() != ProtocolPull {
		t.Error("the socket made before is no longer an object")
	}
}

func TestAShutdownWithEverySocketClosedReportsNone(t *testing.T) {
	c := newContext(t)
	s := must(NewPullSocket(c, nil))(t)
	s.Close()
	if n := must(c.Shutdown(bg))(t); n != 0 {
		t.Errorf("%d", n)
	}
}

func TestAClosedContextHasNoShutdownLeft(t *testing.T) {
	c := must(NewContext(nil))(t)
	c.Close()
	_, err := c.Shutdown(bg)
	failed(t, err, KindClosed)
}

func TestAContextClosedFirstDoesNotEndTheSocketsMadeFromIt(t *testing.T) {
	c := must(NewContext(nil))(t)
	server := held(NewRepSocket(c, nil))(t)
	client := held(NewReqSocket(c, nil))(t)
	connected(t, server, client, "tcp://127.0.0.1:0")
	c.Close()
	done(t, client.Send(bg, []byte("still here")))
	if got := must(server.Recv(bg))(t); string(got) != "still here" {
		t.Fatalf("%q", got)
	}
}

func TestAClosedSocketSaysSoOnEveryCallThatWaits(t *testing.T) {
	c := newContext(t)
	s := held(NewPair0Socket(c, nil))(t)
	done(t, s.CloseSocket())
	_, err := s.Recv(bg)
	failed(t, err, KindECLOSED)
	failed(t, s.Send(bg, []byte("to nobody")), KindECLOSED)
	_, err = s.Listen(bg, "tcp://127.0.0.1:0", nil)
	failed(t, err, KindECLOSED)
	done(t, s.CloseSocket())
}

func TestACloseEndsTheWaitOfABlockedGoroutineWithClosed(t *testing.T) {
	c := newContext(t)
	s := must(NewPullSocket(c, nil))(t)
	receiving := testkit.Async(func() ([]byte, error) { return s.Recv(bg) })
	untilReceiving(t, 1)
	s.Close()
	_, err := testkit.Await(receiving)
	failed(t, err, KindClosed)
}

// named is what every socket type says of itself.
type named interface {
	Protocol() Protocol
	String() string
	Close() error
}

// opened is a socket of any type as a named.
func opened[T named](s T, err error) (named, error) { return s, err }

func TestTheProtocolNamesAndStrings(t *testing.T) {
	c := newContext(t)
	for name, open := range map[string]func() (named, error){
		"ReqSocket":        func() (named, error) { return opened(NewReqSocket(c, nil)) },
		"RepSocket":        func() (named, error) { return opened(NewRepSocket(c, nil)) },
		"PushSocket":       func() (named, error) { return opened(NewPushSocket(c, nil)) },
		"PullSocket":       func() (named, error) { return opened(NewPullSocket(c, nil)) },
		"PubSocket":        func() (named, error) { return opened(NewPubSocket(c, nil)) },
		"SubSocket":        func() (named, error) { return opened(NewSubSocket(c, nil)) },
		"Pair0Socket":      func() (named, error) { return opened(NewPair0Socket(c, nil)) },
		"Pair1Socket":      func() (named, error) { return opened(NewPair1Socket(c, nil)) },
		"SurveyorSocket":   func() (named, error) { return opened(NewSurveyorSocket(c, nil)) },
		"RespondentSocket": func() (named, error) { return opened(NewRespondentSocket(c, nil)) },
		"BusSocket":        func() (named, error) { return opened(NewBusSocket(c, nil)) },
	} {
		s := must(open())(t)
		protocol := strings.ToLower(strings.TrimSuffix(name, "Socket"))
		if s.Protocol().String() != protocol || s.String() != name+"("+protocol+", pipes=0)" {
			t.Errorf("%s: %s, %q", name, s.Protocol(), s.String())
		}
		s.Close()
	}
}

func TestAContextObjectIsNamedAndCounted(t *testing.T) {
	c := newContext(t)
	client := held(NewReqSocket(c, nil))(t)
	first, second := held(client.Context())(t), held(client.Context())(t)
	if first.String() != fmt.Sprintf("ReqContext(id=%d)", first.ID()) || first.ID() == second.ID() {
		t.Errorf("%q, %d and %d", first.String(), first.ID(), second.ID())
	}
	replying := held(held(NewRepSocket(c, nil))(t).Context())(t)
	survey := held(held(NewSurveyorSocket(c, nil))(t).Context())(t)
	responding := held(held(NewRespondentSocket(c, nil))(t).Context())(t)
	if !strings.HasPrefix(replying.String(), "ReplyContext(") || !strings.HasPrefix(survey.String(), "SurveyContext(") ||
		!strings.HasPrefix(responding.String(), "ReplyContext(") {
		t.Errorf("%v %v %v", replying, survey, responding)
	}
	first.Close()
	if first.String() != "ReqContext(closed)" || first.ID() != 0 {
		t.Errorf("%q", first.String())
	}
}

func TestTheCountersTheLibraryKeepsStartAtZero(t *testing.T) {
	c := newContext(t)
	counters := map[string]func() uint64{
		"RepSocket.Dropped":            held(NewRepSocket(c, nil))(t).Dropped,
		"RespondentSocket.Dropped":     held(NewRespondentSocket(c, nil))(t).Dropped,
		"SurveyorSocket.DiscardedLate": held(NewSurveyorSocket(c, nil))(t).DiscardedLate,
		"Pair1Socket.DroppedOverTTL":   held(NewPair1Socket(c, nil))(t).DroppedOverTTL,
		"SubSocket.Discarded":          held(NewSubSocket(c, nil))(t).Discarded,
	}
	for name, counter := range counters {
		if n := counter(); n != 0 {
			t.Errorf("%s starts at %d", name, n)
		}
	}
}

func TestTheReadingsOfTheProtocolsAreTheOptionsInForce(t *testing.T) {
	c := newContext(t)
	o := &SocketOptions{ResendTime: 7 * time.Second, SurveyTime: ref(1500 * time.Millisecond), MaxTTL: 4}
	if got := held(NewReqSocket(c, o))(t).ResendTime(); got != 7*time.Second {
		t.Errorf("ResendTime %v", got)
	}
	if got := held(NewSurveyorSocket(c, o))(t).SurveyTime(); got != 1500*time.Millisecond {
		t.Errorf("SurveyTime %v", got)
	}
	if got := held(NewPair1Socket(c, o))(t).MaxTTL(); got != 4 {
		t.Errorf("MaxTTL %d", got)
	}
}

func TestACanceledReceiveOnAContextLeavesItUsable(t *testing.T) {
	c := newContext(t)
	server := held(NewRepSocket(c, nil))(t)
	client := held(NewReqSocket(c, nil))(t)
	connected(t, server, client, "tcp://127.0.0.1:0")
	receiving := held(server.Context())(t)
	ctx, cancel := context.WithCancel(bg)
	waiting := testkit.Async(func() ([]byte, error) { return receiving.Recv(ctx) })
	untilReceiving(t, 1)
	cancel()
	if _, err := testkit.Await(waiting); !errors.Is(err, context.Canceled) {
		t.Fatalf("%v", err)
	}
	asking := held(client.Context())(t)
	done(t, asking.Send(bg, []byte("after the cancel")))
	if got := must(receiving.Recv(bg))(t); string(got) != "after the cancel" {
		t.Fatalf("%q", got)
	}
	done(t, receiving.Send(bg, []byte("answered")))
	if got := must(asking.Recv(bg))(t); string(got) != "answered" {
		t.Fatalf("%q", got)
	}
}

func TestClosingAContextEndsItsWaitWithClosed(t *testing.T) {
	c := newContext(t)
	server := held(NewRepSocket(c, nil))(t)
	transaction := must(server.Context())(t)
	waiting := testkit.Async(func() ([]byte, error) { return transaction.Recv(bg) })
	untilReceiving(t, 1)
	transaction.Close()
	_, err := testkit.Await(waiting)
	failed(t, err, KindClosed)
}
