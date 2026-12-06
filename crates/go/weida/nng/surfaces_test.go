package nng

// The unit tier: the shape of the surface and the context (the Python
// package's tests/unit/test_surfaces.py). NNG's direction table is the
// method sets, which the compiler holds a caller to; these tests hold the
// package to it, and to the module's convention that every method that
// waits takes a context.Context first.

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"
)

// socketTypes are the twelve socket types, by name.
var socketTypes = map[string]reflect.Type{
	"ReqSocket":        reflect.TypeFor[*ReqSocket](),
	"RepSocket":        reflect.TypeFor[*RepSocket](),
	"PushSocket":       reflect.TypeFor[*PushSocket](),
	"PullSocket":       reflect.TypeFor[*PullSocket](),
	"PubSocket":        reflect.TypeFor[*PubSocket](),
	"SubSocket":        reflect.TypeFor[*SubSocket](),
	"Pair0Socket":      reflect.TypeFor[*Pair0Socket](),
	"Pair1Socket":      reflect.TypeFor[*Pair1Socket](),
	"SurveyorSocket":   reflect.TypeFor[*SurveyorSocket](),
	"RespondentSocket": reflect.TypeFor[*RespondentSocket](),
	"BusSocket":        reflect.TypeFor[*BusSocket](),
	"RawSocket":        reflect.TypeFor[*RawSocket](),
}

func has(typ reflect.Type, method string) bool {
	_, ok := typ.MethodByName(method)
	return ok
}

func TestAPubHasNoRecvAndAPullHasNoSend(t *testing.T) {
	receives := map[string]bool{"ReqSocket": true, "RepSocket": true, "PullSocket": true, "SubSocket": true, "Pair0Socket": true,
		"Pair1Socket": true, "SurveyorSocket": true, "RespondentSocket": true, "BusSocket": true, "RawSocket": true}
	sends := map[string]bool{"ReqSocket": true, "RepSocket": true, "PushSocket": true, "PubSocket": true, "Pair0Socket": true,
		"Pair1Socket": true, "SurveyorSocket": true, "RespondentSocket": true, "BusSocket": true, "RawSocket": true}
	for name, typ := range socketTypes {
		if has(typ, "Recv") != receives[name] || has(typ, "Send") != sends[name] {
			t.Errorf("%s: Recv %v, Send %v", name, has(typ, "Recv"), has(typ, "Send"))
		}
	}
}

func TestWhatNeverWaitsIsAPlainMethodAndTheRestTakeAContext(t *testing.T) {
	ctxType := reflect.TypeFor[context.Context]()
	waiting := map[string]bool{"Dial": true, "Listen": true, "Send": true, "Recv": true, "SendTo": true}
	for name, typ := range socketTypes {
		for i := range typ.NumMethod() {
			m := typ.Method(i)
			takesContext := m.Type.NumIn() > 1 && m.Type.In(1) == ctxType
			broadcast := m.Name == "Send" && (name == "PubSocket" || name == "BusSocket")
			if takesContext != (waiting[m.Name] && !broadcast) {
				t.Errorf("%s.%s: takes a context %v", name, m.Name, takesContext)
			}
		}
	}
	for _, typ := range []reflect.Type{reflect.TypeFor[*ReqContext](), reflect.TypeFor[*ReplyContext](), reflect.TypeFor[*SurveyContext]()} {
		for _, m := range []string{"Send", "Recv"} {
			method, _ := typ.MethodByName(m)
			if method.Type.In(1) != ctxType {
				t.Errorf("%s.%s takes no context", typ, m)
			}
		}
	}
	shutdown, _ := reflect.TypeFor[*Context]().MethodByName("Shutdown")
	serve, _ := reflect.TypeFor[*PipeEvents]().MethodByName("Serve")
	if shutdown.Type.In(1) != ctxType || serve.Type.In(1) != ctxType || reflect.TypeOf(Device).In(0) != ctxType {
		t.Error("Shutdown, Serve and Device take a context")
	}
}

func TestOnlyTheFourProtocolsThatHaveThemOpenContexts(t *testing.T) {
	for name, typ := range socketTypes {
		want := name == "ReqSocket" || name == "RepSocket" || name == "SurveyorSocket" || name == "RespondentSocket"
		if has(typ, "Context") != want || has(typ, "ImplicitContext") != want {
			t.Errorf("%s: Context %v", name, has(typ, "Context"))
		}
	}
}

func TestOnlySubSubscribes(t *testing.T) {
	for name, typ := range socketTypes {
		if has(typ, "Subscribe") != (name == "SubSocket") {
			t.Errorf("%s: Subscribe %v", name, has(typ, "Subscribe"))
		}
	}
}

func TestEveryHandleTypeHasClose(t *testing.T) {
	types := []reflect.Type{reflect.TypeFor[*Context](), reflect.TypeFor[*ReqContext](), reflect.TypeFor[*ReplyContext](),
		reflect.TypeFor[*SurveyContext](), reflect.TypeFor[*PipeEvents](), reflect.TypeFor[*PipeEvent]()}
	for _, typ := range socketTypes {
		types = append(types, typ)
	}
	for _, typ := range types {
		if m, ok := typ.MethodByName("Close"); !ok || m.Type.NumIn() != 1 || m.Type.NumOut() != 1 {
			t.Errorf("%s has no Close() error", typ)
		}
	}
}

func TestTheAmbientReactorIsAbsent(t *testing.T) {
	_, err := CurrentContext()
	if e := failed(t, err, KindESTATE); !strings.Contains(e.Message, "reactor") {
		t.Errorf("%+v", e)
	}
}

func TestSharingAReactorIsRefusedWithAReason(t *testing.T) {
	c := held(NewContext(&ContextConfig{WorkerThreads: 1}))(t)
	_, err := SharingContext(c)
	if e := failed(t, err, KindENOTSUP); !strings.Contains(e.Message, "reactor") {
		t.Errorf("%+v", e)
	}
}

func TestAContextReadsItsConfigurationBack(t *testing.T) {
	c := held(NewContext(&ContextConfig{MaxSockets: 7, WorkerThreads: 2, CloseBudget: ref(250 * time.Millisecond)}))(t)
	if c.MaxSockets() != 7 || c.WorkerThreads() != 2 || c.CloseBudget() != 250*time.Millisecond {
		t.Errorf("%d %d %v", c.MaxSockets(), c.WorkerThreads(), c.CloseBudget())
	}
	if c.SocketCount() != 0 || c.Closed() || c.MaxInprocNameBytes() <= 0 {
		t.Errorf("%d sockets, closed %v, %d bytes of inproc name", c.SocketCount(), c.Closed(), c.MaxInprocNameBytes())
	}
	if s := c.String(); s != "Context(sockets=0, max_sockets=7)" {
		t.Errorf("%q", s)
	}
	zero := held(NewContext(&ContextConfig{CloseBudget: ref(time.Duration(0))}))(t)
	if zero.CloseBudget() != 0 {
		t.Errorf("a close budget of 0 is %v", zero.CloseBudget())
	}
}

func TestTheDefaultsAreTheLibrarys(t *testing.T) {
	c := newContext(t)
	if c.MaxSockets() != DefaultMaxSockets || c.CloseBudget() != DefaultCloseBudget || c.WorkerThreads() < 1 {
		t.Errorf("%d %v %d", c.MaxSockets(), c.CloseBudget(), c.WorkerThreads())
	}
}

func TestOwnedIsTheConstructorWithItsWorkerThreads(t *testing.T) {
	c := held(NewOwnedContext(1))(t)
	if c.WorkerThreads() != 1 {
		t.Errorf("%d worker threads", c.WorkerThreads())
	}
}

func TestTheCountsAreNotNegative(t *testing.T) {
	_, err := NewContext(&ContextConfig{MaxSockets: -1})
	failed(t, err, KindInvalidArgument)
	_, err = NewOwnedContext(-1)
	failed(t, err, KindInvalidArgument)
}

func TestASocketNeedsAContext(t *testing.T) {
	_, err := NewPullSocket(nil, nil)
	failed(t, err, KindInvalidArgument)
	_, err = NewRawSocket(newContext(t), 12345, nil)
	if e := failed(t, err, KindInvalidArgument); !strings.Contains(e.Message, "protocol") {
		t.Errorf("%+v", e)
	}
}

func TestAClosedContextRefusesASocketWithClosed(t *testing.T) {
	c := must(NewContext(nil))(t)
	c.Close()
	_, err := NewPullSocket(c, nil)
	failed(t, err, KindClosed)
	if c.SocketCount() != 0 {
		t.Error("a closed context counts sockets")
	}
}

func TestAClosedHandleRefusesUseWithClosed(t *testing.T) {
	c := newContext(t)
	s := must(NewPullSocket(c, nil))(t)
	s.Close()
	s.Close()
	if _, err := s.RecvNowait(); err == nil {
		t.Fatal("a closed socket received")
	}
	_, err := s.Recv(bg)
	failed(t, err, KindClosed)
	_, err = s.Pipes()
	failed(t, err, KindClosed)
	if s.PipeCount() != 0 || s.Protocol() != 0 || s.String() != "PullSocket(closed)" {
		t.Errorf("%d pipes, protocol %v, %q", s.PipeCount(), s.Protocol(), s.String())
	}
}
