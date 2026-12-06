//go:build integration

package nng

// The integration tier: pipes, what a socket knows of its connections, and
// the pipe-event gate that lets an application accept or reject one
// before it becomes a pipe (the Python package's
// tests/integration/test_pipes.py, and the JavaScript and JVM packages'
// additions). The gate is the library's pipe-event queue served by a loop
// of the caller's while the dial waits (docs/c/nng.md, "The pipe-event
// queue").

import (
	"context"
	"errors"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

func TestAPipeSaysWhoItIsAndWhereItGoes(t *testing.T) {
	c := newContext(t)
	server := held(NewRepSocket(c, nil))(t)
	client := held(NewReqSocket(c, nil))(t)
	url := connected(t, server, client, "tcp://127.0.0.1:0")
	dialled := must(client.Pipes())(t)
	accepted := must(server.Pipes())(t)
	if len(dialled) != 1 || len(accepted) != 1 {
		t.Fatalf("%v %v", dialled, accepted)
	}
	d, a := dialled[0], accepted[0]
	if d.Role != RoleDial || a.Role != RoleListen || d.Peer != ProtocolRep || a.Peer != ProtocolReq || d.URL != url {
		t.Errorf("%+v %+v", d, a)
	}
	if d.RemoteAddr == "" || a.RemoteAddr == "" || d.ID == 0 || a.ID == 0 {
		t.Errorf("%+v %+v", d, a)
	}
	// A TCP pipe has no kernel credentials and no TLS.
	for _, p := range []PipeInfo{d, a} {
		if p.UID != nil || p.GID != nil || p.PID != nil || p.TLSVerified != nil || len(p.TLSAltNames) != 0 {
			t.Errorf("%+v", p)
		}
	}
}

func TestAnIPCPipeCarriesThePeerCredentialsTheKernelReported(t *testing.T) {
	c := newContext(t)
	server := held(NewPullSocket(c, nil))(t)
	client := held(NewPushSocket(c, nil))(t)
	connected(t, server, client, "ipc://"+ipcDir(t)+"/credentials.sock")
	accepted := must(server.Pipes())(t)[0]
	if accepted.UID == nil || *accepted.UID != uint32(os.Getuid()) || accepted.GID == nil || *accepted.GID != uint32(os.Getgid()) {
		t.Errorf("%+v", accepted)
	}
	// The process id is an observation, never what to authorize on, but
	// on Linux it is this process.
	if runtime.GOOS == "linux" && (accepted.PID == nil || *accepted.PID != uint32(os.Getpid())) {
		t.Errorf("the peer's pid %v", accepted.PID)
	}
}

func TestThePipesOfASocketAreASnapshotInIDOrder(t *testing.T) {
	c := newContext(t)
	hub := held(NewBusSocket(c, nil))(t)
	url := must(hub.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	for range 3 {
		must(held(NewBusSocket(c, nil))(t).Dial(bg, url, nil))(t)
	}
	untilPipes(hub, 3)
	pipes := must(hub.Pipes())(t)
	if len(pipes) != 3 || !slices.IsSortedFunc(pipes, func(a, b PipeInfo) int { return int(a.ID) - int(b.ID) }) {
		t.Errorf("%v", pipes)
	}
	done(t, hub.CloseSocket())
	if pipes := must(hub.Pipes())(t); len(pipes) != 0 {
		t.Errorf("%v", pipes)
	}
}

// seen is what a loop over a gate was told.
type seen struct {
	kind PipeEventKind
	role Role
	peer Protocol
}

// gate serves events in a goroutine of its own, answering each question
// with answer; it records what it saw and yields the loop's end.
type gate struct {
	mu   sync.Mutex
	got  []seen
	done <-chan testkit.Result[error]
}

func serve(ctx context.Context, events *PipeEvents, answer func(e *PipeEvent) bool) *gate {
	g := &gate{}
	g.done = testkit.Async(func() (error, error) {
		for event, err := range events.Serve(ctx) {
			if err != nil {
				return err, nil
			}
			g.mu.Lock()
			g.got = append(g.got, seen{event.Kind(), event.Pipe().Role, event.Pipe().Peer})
			g.mu.Unlock()
			if !answer(event) {
				break
			}
		}
		return nil, nil
	})
	return g
}

func (g *gate) events() []seen {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.got)
}

func (g *gate) until(kind PipeEventKind) {
	for !slices.ContainsFunc(g.events(), func(s seen) bool { return s.kind == kind }) {
		time.Sleep(5 * time.Millisecond)
	}
}

func accept(e *PipeEvent) bool {
	if e.Kind() == AddPre {
		e.Accept()
	}
	return true
}

func TestAnAddPreQuestionIsAnsweredAndThePipeIsToldOfAfterwards(t *testing.T) {
	c := newContext(t)
	server := held(NewPullSocket(c, nil))(t)
	client := held(NewPushSocket(c, nil))(t)
	events := must(server.PipeEvents(0))(t)
	url := must(server.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	g := serve(bg, events, accept)
	must(client.Dial(bg, url, nil))(t)
	done(t, client.Send(bg, []byte("admitted")))
	if got := must(server.Recv(bg))(t); string(got) != "admitted" {
		t.Fatalf("%q", got)
	}
	client.Close()
	g.until(RemPost)
	want := []seen{{AddPre, RoleListen, ProtocolPush}, {AddPost, RoleListen, ProtocolPush}, {RemPost, RoleListen, ProtocolPush}}
	if got := g.events(); !slices.Equal(got, want) {
		t.Errorf("%v, want %v", got, want)
	}
	events.Close()
	if err := must(testkit.Await(g.done))(t); err != nil {
		t.Errorf("closing the gate ends its loop with %v", err)
	}
}

func TestARejectedPipeNeverBecomesOneAndTheDialSaysWhy(t *testing.T) {
	c := newContext(t)
	gated := held(NewPushSocket(c, nil))(t)
	server := held(NewPullSocket(c, nil))(t)
	url := must(server.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	events := must(gated.PipeEvents(0))(t)
	g := serve(bg, events, func(e *PipeEvent) bool {
		if e.Kind() == AddPre {
			e.Reject("this peer is not on the list")
		}
		return true
	})
	_, err := gated.Dial(bg, url, nil)
	if e := failed(t, err, KindEPEERAUTH); !strings.Contains(e.Message, "this peer is not on the list") || e.Cause != nil {
		t.Errorf("%+v", e)
	}
	if gated.PipeCount() != 0 {
		t.Error("a rejected pipe became one")
	}
	events.Close()
	must(testkit.Await(g.done))(t)
}

func TestAnAnswerMayComeFromAnotherGoroutine(t *testing.T) {
	c := newContext(t)
	server := held(NewPullSocket(c, nil))(t)
	client := held(NewPushSocket(c, nil))(t)
	events := must(server.PipeEvents(0))(t)
	url := must(server.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	questions := make(chan *PipeEvent, 1)
	serve(bg, events, func(e *PipeEvent) bool {
		if e.Kind() == AddPre {
			questions <- e
		}
		return true
	})
	go func() { (<-questions).Accept() }()
	must(client.Dial(bg, url, nil))(t)
	untilPipes(server, 1)
}

func TestAQuestionNobodyAnswersRejectsThePipeWhenItsBoundRunsOut(t *testing.T) {
	c := newContext(t)
	gated := held(NewPushSocket(c, nil))(t)
	server := held(NewPullSocket(c, nil))(t)
	url := must(server.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	events := must(gated.PipeEvents(100 * time.Millisecond))(t)
	_, err := gated.Dial(bg, url, nil)
	failed(t, err, KindEPEERAUTH)
	if gated.PipeCount() != 0 || events.Dropped() != 0 {
		t.Errorf("%d pipes, %d dropped", gated.PipeCount(), events.Dropped())
	}
}

func TestAnEventAnswersOnce(t *testing.T) {
	c := newContext(t)
	server := held(NewPullSocket(c, nil))(t)
	client := held(NewPushSocket(c, nil))(t)
	events := must(server.PipeEvents(0))(t)
	url := must(server.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	dialling := testkit.Async(func() (string, error) { return client.Dial(bg, url, nil) })
	asked := make(chan *PipeEvent)
	told := make(chan *PipeEvent)
	serve(bg, events, func(e *PipeEvent) bool {
		if e.Kind() == AddPre {
			asked <- e
		} else {
			told <- e
		}
		return true
	})
	question := <-asked
	if question.Answered() {
		t.Error("a question is answered before its answer")
	}
	done(t, question.Accept())
	if !question.Answered() {
		t.Error("an accepted question is not answered")
	}
	failed(t, question.Accept(), KindClosed)
	failed(t, question.Reject("too late"), KindClosed)
	must(testkit.Await(dialling))(t)
	statement := <-told
	if statement.Kind() != AddPost || !statement.Answered() {
		t.Errorf("%v answered %v", statement, statement.Answered())
	}
	failed(t, statement.Accept(), KindClosed)
}

func TestASocketHasOneGateUntilItIsClosed(t *testing.T) {
	c := newContext(t)
	s := held(NewPullSocket(c, nil))(t)
	events := must(s.PipeEvents(0))(t)
	_, err := s.PipeEvents(0)
	failed(t, err, KindESTATE)
	events.Close()
	again := must(s.PipeEvents(0))(t)
	again.Close()
}

func TestAGateIsServedByOneLoop(t *testing.T) {
	c := newContext(t)
	s := held(NewPullSocket(c, nil))(t)
	events := held(s.PipeEvents(0))(t)
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	g := serve(ctx, events, accept)
	untilServing(t, 1)
	for _, err := range events.Serve(bg) {
		failed(t, err, KindInvalidArgument)
	}
	cancel()
	must(testkit.Await(g.done))(t)
}

func TestALoopThatStopsUnansweredRejectsWithItsCause(t *testing.T) {
	c := newContext(t)
	gated := held(NewPushSocket(c, nil))(t)
	server := held(NewPullSocket(c, nil))(t)
	url := must(server.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	events := held(gated.PipeEvents(0))(t)
	g := serve(bg, events, func(*PipeEvent) bool { return false })
	_, err := gated.Dial(bg, url, nil)
	e := failed(t, err, KindEPEERAUTH)
	if !errors.Is(err, ErrPipeEventsStopped) || e.Cause != ErrPipeEventsStopped {
		t.Errorf("%+v, want the stopped loop as its cause", e)
	}
	must(testkit.Await(g.done))(t)
	// The gate fails closed: a later pipe is refused too.
	_, err = gated.Dial(bg, url, nil)
	if !errors.Is(err, ErrPeerAuth) || !errors.Is(err, ErrPipeEventsStopped) {
		t.Errorf("a later dial: %v", err)
	}
}

func TestALoopWhoseContextEndsIsTheCause(t *testing.T) {
	c := newContext(t)
	gated := held(NewPushSocket(c, nil))(t)
	server := held(NewPullSocket(c, nil))(t)
	url := must(server.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	events := held(gated.PipeEvents(0))(t)
	why := errors.New("the operator withdrew the allow-list")
	ctx, cancel := context.WithCancelCause(bg)
	g := serve(ctx, events, func(*PipeEvent) bool { return true })
	untilServing(t, 1)
	cancel(why)
	if err := must(testkit.Await(g.done))(t); !errors.Is(err, context.Canceled) {
		t.Errorf("the loop ended with %v", err)
	}
	_, err := gated.Dial(bg, url, nil)
	if e := failed(t, err, KindEPEERAUTH); e.Cause != why {
		t.Errorf("%+v, want the context's cause", e)
	}
}

func TestClosingTheGateEndsAWaitingLoopAndAdmitsLaterPipes(t *testing.T) {
	c := newContext(t)
	server := held(NewPullSocket(c, nil))(t)
	client := held(NewPushSocket(c, nil))(t)
	events := must(server.PipeEvents(0))(t)
	url := must(server.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	g := serve(bg, events, accept)
	untilServing(t, 1)
	done(t, events.Close())
	if err := must(testkit.Await(g.done))(t); err != nil {
		t.Errorf("the loop ended with %v", err)
	}
	must(client.Dial(bg, url, nil))(t)
	untilPipes(server, 1)
}

func TestAClosedSocketClosesItsGateFirst(t *testing.T) {
	c := newContext(t)
	s := must(NewPullSocket(c, nil))(t)
	events := must(s.PipeEvents(0))(t)
	g := serve(bg, events, accept)
	untilServing(t, 1)
	s.Close()
	if err := must(testkit.Await(g.done))(t); err != nil {
		t.Errorf("the loop ended with %v", err)
	}
	if events.String() != "PipeEvents(closed)" {
		t.Errorf("%q", events.String())
	}
}
