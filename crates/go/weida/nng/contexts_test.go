//go:build integration

package nng

// The integration tier: nng_ctx, several transactions over one socket at
// once (the Python package's tests/integration/test_contexts.py). The
// claim is the one that matters to a caller: two goroutines that each
// hold their own context overlap, and each reply finds the context that
// asked for it, which is not true of the socket's implicit context, where
// the second request would have to wait.

import (
	"slices"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

func TestTwoContextsHaveTwoRequestsOutstandingAtOnce(t *testing.T) {
	c := newContext(t)
	server := held(NewRepSocket(c, nil))(t)
	client := held(NewReqSocket(c, nil))(t)
	connected(t, server, client, "tcp://127.0.0.1:0")
	first := held(client.Context())(t)
	second := held(client.Context())(t)
	if first.ID() == second.ID() {
		t.Fatalf("two contexts of id %d", first.ID())
	}
	// Both requests go out before either is answered, which is the whole
	// point: with one context the second send would cancel the first.
	done(t, first.Send(bg, []byte("first")))
	done(t, second.Send(bg, []byte("second")))
	answered := map[string]*ReplyContext{}
	for range 2 {
		transaction := held(server.Context())(t)
		answered[string(must(transaction.Recv(bg))(t))] = transaction
	}
	for body, transaction := range answered {
		done(t, transaction.Send(bg, []byte("re:"+body)))
	}
	if got := must(first.Recv(bg))(t); string(got) != "re:first" {
		t.Errorf("%q", got)
	}
	if got := must(second.Recv(bg))(t); string(got) != "re:second" {
		t.Errorf("%q", got)
	}
}

func TestAContextThatAnswersOutOfTurnIsRefusedAndItsNeighbourIsNot(t *testing.T) {
	c := newContext(t)
	server := held(NewRepSocket(c, nil))(t)
	client := held(NewReqSocket(c, nil))(t)
	connected(t, server, client, "tcp://127.0.0.1:0")
	idle := held(server.Context())(t)
	failed(t, idle.Send(bg, []byte("nobody asked")), KindESTATE)
	// The refusal was this context's, not the socket's.
	working := held(server.Context())(t)
	asking := held(client.Context())(t)
	done(t, asking.Send(bg, []byte("ping")))
	if got := must(working.Recv(bg))(t); string(got) != "ping" {
		t.Fatalf("%q", got)
	}
	done(t, working.Send(bg, []byte("pong")))
	if got := must(asking.Recv(bg))(t); string(got) != "pong" {
		t.Fatalf("%q", got)
	}
}

func TestASurveyContextCarriesItsOwnDeadline(t *testing.T) {
	c := newContext(t)
	surveyor := held(NewSurveyorSocket(c, &SocketOptions{SurveyTime: ref(2 * time.Second)}))(t)
	respondent := held(NewRespondentSocket(c, nil))(t)
	connected(t, surveyor, respondent, "tcp://127.0.0.1:0")
	early := held(surveyor.Context())(t)
	done(t, early.Send(bg, []byte("early")))
	if got := must(respondent.Recv(bg))(t); string(got) != "early" {
		t.Fatalf("%q", got)
	}
	done(t, respondent.Send(bg, []byte("here")))
	if got := must(early.Recv(bg))(t); string(got) != "here" {
		t.Fatalf("%q", got)
	}
	// A second survey is a second deadline, started now rather than when
	// the first one was sent.
	late := held(surveyor.Context())(t)
	done(t, late.Send(bg, []byte("late")))
	if got := must(respondent.Recv(bg))(t); string(got) != "late" {
		t.Fatalf("%q", got)
	}
	_, err := late.Recv(bg)
	failed(t, err, KindETIMEDOUT)
}

func TestARespondentAnswersOnTheContextThatReceived(t *testing.T) {
	c := newContext(t)
	surveyor := held(NewSurveyorSocket(c, &SocketOptions{SurveyTime: ref(2 * time.Second)}))(t)
	respondent := held(NewRespondentSocket(c, nil))(t)
	connected(t, surveyor, respondent, "tcp://127.0.0.1:0")
	done(t, surveyor.Send(bg, []byte("question")))
	answering := held(respondent.Context())(t)
	if got := must(answering.Recv(bg))(t); string(got) != "question" {
		t.Fatalf("%q", got)
	}
	done(t, answering.Send(bg, []byte("answer")))
	if got := must(surveyor.Recv(bg))(t); string(got) != "answer" {
		t.Fatalf("%q", got)
	}
}

func TestTwoGoroutinesRunTwoTransactionsOnOneSocketAContextEach(t *testing.T) {
	c := newContext(t)
	server := held(NewRepSocket(c, nil))(t)
	client := held(NewReqSocket(c, nil))(t)
	connected(t, server, client, "tcp://127.0.0.1:0")
	answer := func() (struct{}, error) {
		transaction, err := server.Context()
		if err != nil {
			return struct{}{}, err
		}
		defer transaction.Close()
		body, err := transaction.Recv(bg)
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, transaction.Send(bg, append([]byte("re:"), body...))
	}
	ask := func(question string) func() (string, error) {
		return func() (string, error) {
			transaction, err := client.Context()
			if err != nil {
				return "", err
			}
			defer transaction.Close()
			if err := transaction.Send(bg, []byte(question)); err != nil {
				return "", err
			}
			reply, err := transaction.Recv(bg)
			return string(reply), err
		}
	}
	answering := []<-chan testkit.Result[struct{}]{testkit.Async(answer), testkit.Async(answer)}
	asking := []<-chan testkit.Result[string]{testkit.Async(ask("one")), testkit.Async(ask("two"))}
	var replies []string
	for _, a := range asking {
		replies = append(replies, must(testkit.Await(a))(t))
	}
	for _, a := range answering {
		must(testkit.Await(a))(t)
	}
	slices.Sort(replies)
	if !slices.Equal(replies, []string{"re:one", "re:two"}) {
		t.Errorf("%q", replies)
	}
}

func TestTheImplicitContextIsTheOneTheSocketsOwnSendAndRecvUse(t *testing.T) {
	c := newContext(t)
	server := held(NewRepSocket(c, nil))(t)
	client := held(NewReqSocket(c, nil))(t)
	connected(t, server, client, "tcp://127.0.0.1:0")
	implicit := held(client.ImplicitContext())(t)
	done(t, client.Send(bg, []byte("ping")))
	serving := held(server.ImplicitContext())(t)
	if got := must(serving.Recv(bg))(t); string(got) != "ping" {
		t.Fatalf("%q", got)
	}
	done(t, server.Send(bg, []byte("pong")))
	if got := must(implicit.Recv(bg))(t); string(got) != "pong" {
		t.Fatalf("the reply to the socket's own request: %q", got)
	}
}
