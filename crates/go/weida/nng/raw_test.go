//go:build integration

package nng

// The integration tier: raw sockets and Device, the protocol header is the
// application's and a forwarder is two raw sockets and one call (the
// Python package's tests/integration/test_raw.py). A raw REP hands out
// the request with the tag stack the protocol put in front of it (the
// request id, with its high bit set), and an answer is sent back with that
// header on it, to the pipe the request came in on. That is what a broker
// does, and Device does it for two raw sockets of protocols that pair.

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

func TestARawRepSeesTheRequestIDACookedReqPutInFrontOfTheBody(t *testing.T) {
	c := newContext(t)
	raw := held(NewRawSocket(c, ProtocolRep, nil))(t)
	client := held(NewReqSocket(c, nil))(t)
	connected(t, raw, client, "tcp://127.0.0.1:0")
	done(t, client.Send(bg, []byte("ping")))
	pipe, request := must2(raw.Recv(bg))(t)
	// A raw receive is the body exactly as it arrived: the request id, one
	// 32-bit word with its high bit set (the end of the tag stack), and
	// the payload behind it.
	if len(request.Body) != 4+len("ping") || !bytes.HasSuffix(request.Body, []byte("ping")) || request.Body[0]&0x80 == 0 || len(request.Header) != 0 {
		t.Fatalf("%v: % x", request, request.Body)
	}
	// The answer carries the id back, to the pipe the request came in on.
	answer := append(slices.Clone(request.Body[:4]), "pong"...)
	done(t, raw.SendTo(bg, pipe, Message{Body: answer}))
	if got := must(client.Recv(bg))(t); string(got) != "pong" {
		t.Fatalf("%q", got)
	}
	if pipes := must(raw.Pipes())(t); !slices.ContainsFunc(pipes, func(p PipeInfo) bool { return p.ID == pipe }) {
		t.Errorf("pipe %d is none of %v", pipe, pipes)
	}
}

func TestAMessageGoesOutHeaderFirst(t *testing.T) {
	c := newContext(t)
	raw := held(NewRawSocket(c, ProtocolRep, nil))(t)
	client := held(NewReqSocket(c, nil))(t)
	connected(t, raw, client, "tcp://127.0.0.1:0")
	done(t, client.Send(bg, []byte("ping")))
	pipe, request := must2(raw.Recv(bg))(t)
	done(t, raw.SendTo(bg, pipe, Message{Header: request.Body[:4], Body: []byte("pong")}))
	if got := must(client.Recv(bg))(t); string(got) != "pong" {
		t.Fatalf("%q", got)
	}
}

func TestARawSendNamesThePipeItChose(t *testing.T) {
	c := newContext(t)
	raw := held(NewRawSocket(c, ProtocolPush, nil))(t)
	pull := held(NewPullSocket(c, nil))(t)
	connected(t, pull, raw, "tcp://127.0.0.1:0")
	chosen := must(raw.Send(bg, Message{Body: []byte("task")}))(t)
	if pipes := must(raw.Pipes())(t); len(pipes) != 1 || pipes[0].ID != chosen {
		t.Errorf("pipe %d, the socket's %v", chosen, pipes)
	}
	if got := must(pull.Recv(bg))(t); string(got) != "task" {
		t.Fatalf("%q", got)
	}
}

func TestARawPubSendsToEveryPipeOrAllButOne(t *testing.T) {
	c := newContext(t)
	raw := held(NewRawSocket(c, ProtocolPub, nil))(t)
	url := must(raw.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	subscribers := []*SubSocket{
		held(NewSubSocket(c, &SocketOptions{Subscribe: [][]byte{{}}}))(t),
		held(NewSubSocket(c, &SocketOptions{Subscribe: [][]byte{{}}}))(t),
	}
	for _, s := range subscribers {
		must(s.Dial(bg, url, nil))(t)
	}
	untilPipes(raw, 2)
	if b := must(raw.SendToAll(Message{Body: []byte("all")}))(t); b != (Broadcast{Queued: 2}) {
		t.Errorf("%v", b)
	}
	pipes := must(raw.Pipes())(t)
	if b := must(raw.SendToAllExcluding(pipes[0].ID, Message{Body: []byte("not the first")}))(t); b != (Broadcast{Queued: 1}) {
		t.Errorf("%v", b)
	}
	for _, s := range subscribers {
		if got := must(s.Recv(bg))(t); string(got) != "all" {
			t.Fatalf("%q", got)
		}
	}
	// Exactly one of the two gets the second publication; the other has
	// nothing (a short wait shows nothing more arrives).
	var arrived []string
	for len(arrived) == 0 {
		for _, s := range subscribers {
			if got, err := s.RecvNowait(); err == nil {
				arrived = append(arrived, string(got))
			} else if !errors.Is(err, ErrWouldBlock) {
				t.Fatal(err)
			}
		}
	}
	time.Sleep(50 * time.Millisecond)
	for _, s := range subscribers {
		if got, err := s.RecvNowait(); err == nil {
			arrived = append(arrived, string(got))
		}
	}
	if !slices.Equal(arrived, []string{"not the first"}) {
		t.Errorf("%q", arrived)
	}
}

func TestADeviceForwardsARequestAndItsAnswerBetweenTwoRawSockets(t *testing.T) {
	c := newContext(t)
	front := held(NewRawSocket(c, ProtocolRep, nil))(t)
	back := held(NewRawSocket(c, ProtocolReq, nil))(t)
	frontURL := must(front.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	backURL := must(back.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	type counts struct{ forwarded, dropped uint64 }
	forwarding := testkit.Async(func() (counts, error) {
		f, d, err := Device(bg, front, back)
		return counts{f, d}, err
	})
	client := held(NewReqSocket(c, nil))(t)
	worker := held(NewRepSocket(c, nil))(t)
	must(client.Dial(bg, frontURL, nil))(t)
	must(worker.Dial(bg, backURL, nil))(t)
	untilPipes(front, 1)
	untilPipes(back, 1)
	done(t, client.Send(bg, []byte("through the broker")))
	if got := must(worker.Recv(bg))(t); string(got) != "through the broker" {
		t.Fatalf("%q", got)
	}
	done(t, worker.Send(bg, []byte("and back")))
	if got := must(client.Recv(bg))(t); string(got) != "and back" {
		t.Fatalf("%q", got)
	}
	done(t, front.CloseSocket())
	if n := must(testkit.Await(forwarding))(t); n.forwarded < 2 || n.dropped != 0 {
		t.Errorf("%+v", n)
	}
}

func TestADeviceRefusesProtocolsThatDoNotPair(t *testing.T) {
	c := newContext(t)
	first := held(NewRawSocket(c, ProtocolReq, nil))(t)
	second := held(NewRawSocket(c, ProtocolReq, nil))(t)
	_, _, err := Device(bg, first, second)
	failed(t, err, KindENOTSUP)
}

func TestADeviceStopsWhenItsContextEnds(t *testing.T) {
	c := newContext(t)
	front := held(NewRawSocket(c, ProtocolRep, nil))(t)
	back := held(NewRawSocket(c, ProtocolReq, nil))(t)
	ctx, cancel := context.WithCancel(bg)
	forwarding := testkit.Async(func() (uint64, error) {
		f, _, err := Device(ctx, front, back)
		return f, err
	})
	testkit.UntilParked(t, "nng.Device(", 1)
	cancel()
	if _, err := testkit.Await(forwarding); !errors.Is(err, context.Canceled) {
		t.Errorf("%v", err)
	}
}

func TestARawSocketIsMadeOfAProtocolTheLibraryHas(t *testing.T) {
	c := newContext(t)
	if p := held(NewRawSocket(c, ProtocolBus, nil))(t).Protocol(); p != ProtocolBus {
		t.Errorf("%s", p)
	}
	_, err := NewRawSocket(c, 12345, nil)
	failed(t, err, KindInvalidArgument)
}

func must2[A, B any](a A, b B, err error) func(*testing.T) (A, B) { return testkit.Must2(a, b, err) }
