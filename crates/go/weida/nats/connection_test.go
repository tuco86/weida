//go:build integration

package nats

// The integration tier against the scripted server of scripted_test.go
// (the Python package's tests/integration/test_asyncio.py and
// test_sync.py, which are one surface here, and the JavaScript and JVM
// packages' additions). What is asserted beyond "a message crossed": the
// two wildcards reach the subscription that asked for them, delivered by a
// server that routes; a queue group's name is on the wire; a request has
// three outcomes and they are three errors; UnsubscribeAfter(1) ends the
// subscription; headers cross in both directions, names and order kept; a
// receive whose context ends leaves the subscription usable and loses
// nothing; closing a connection ends every wait on it.

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

// patient is a request's window where the test expects an answer: the
// window is the library's argument, not a time limit of the test.
const patient = time.Hour

// connected connects to s; the test's end closes the connection.
func connected(t *testing.T, s *server, options *ConnectOptions) *Connection {
	t.Helper()
	c, err := Connect(t.Context(), "127.0.0.1", s.port, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// subscribed subscribes c to subject; the test's end closes it.
func subscribed(t *testing.T, c *Connection, subject string) *Subscription {
	t.Helper()
	s := must(c.Subscribe(t.Context(), subject))(t)
	t.Cleanup(func() { s.Close() })
	return s
}

// next is the subscription's next message, which must come.
func next(t *testing.T, s *Subscription) *Message {
	t.Helper()
	return must(s.Next(t.Context()))(t)
}

func shutdown(t *testing.T, c *Connection) {
	t.Helper()
	if err := c.Shutdown(t.Context()); err != nil {
		t.Error(err)
	}
}

func TestAPublishReachesASubscription(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	if state := must(c.State())(t); state.Kind != StateConnected || !state.IsUsable() {
		t.Errorf("state %v", state)
	}
	if !must(c.HeadersSupported())(t) || must(c.MaxPayload())(t) != 1048576 || *must(c.Info())(t).ServerName != "scripted" {
		t.Error("the INFO did not reach the connection")
	}
	orders := subscribed(t, c, "orders.created")
	must(0, c.Publish(t.Context(), "orders.created", []byte("one")))(t)
	m := next(t, orders)
	if m.Subject != "orders.created" || string(m.Payload) != "one" || m.SID != orders.SID() || m.ReplyTo != nil ||
		m.Headers != nil || m.Status != -1 || m.Description != nil || m.IsNoResponders {
		t.Errorf("%+v", m)
	}
	shutdown(t, c)
	if state := must(c.State())(t); state.Kind != StateClosed {
		t.Errorf("after Shutdown: %v", state)
	}
	if got := s.rendered("PUB"); !slices.Equal(got, []string{"CONNECT", "PING", "SUB orders.created - 1", "PUB orders.created - one"}) {
		t.Errorf("the wire: %q", got)
	}
}

func TestTheTwoWildcardsReachTheRightSubscription(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	oneToken := subscribed(t, c, "orders.*")
	theRest := subscribed(t, c, "orders.>")
	exact := subscribed(t, c, "orders.created")
	must(0, c.Publish(t.Context(), "orders.created", []byte("shallow")))(t)
	must(0, c.Publish(t.Context(), "orders.eu.created", []byte("deep")))(t)
	must(0, c.Flush(t.Context()))(t)
	// `*` is exactly one token, so only the shallow subject reaches it.
	if m := next(t, oneToken); string(m.Payload) != "shallow" {
		t.Errorf("orders.*: %s", m.Payload)
	}
	// `>` is one or more, so both do, in the order they were published.
	if a, b := next(t, theRest), next(t, theRest); string(a.Payload) != "shallow" || string(b.Payload) != "deep" {
		t.Errorf("orders.>: %s, %s", a.Payload, b.Payload)
	}
	// A literal subject is not a pattern at all.
	if m := next(t, exact); string(m.Payload) != "shallow" {
		t.Errorf("orders.created: %s", m.Payload)
	}
	// Both publications were routed before the second message above
	// arrived, so nothing else is on its way.
	for name, sub := range map[string]*Subscription{"orders.*": oneToken, "orders.created": exact} {
		if m, err := sub.TryNext(); m != nil || err != nil {
			t.Errorf("%s: a second message %v, %v", name, m, err)
		}
	}
	if got := s.rendered("SUB"); got[len(got)-1] != "SUB orders.* - 1" {
		t.Errorf("the wire: %q", got)
	}
	shutdown(t, c)
}

func TestAQueueGroupTravelsInTheSubLine(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	workers := must(c.SubscribeWithQueueGroup(t.Context(), "work.>", "builders"))(t)
	defer workers.Close()
	if group, ok := workers.QueueGroup(); !ok || group != "builders" || workers.Subject() != "work.>" {
		t.Errorf("queue group %q %v, subject %q", group, ok, workers.Subject())
	}
	// A second member of the same group: the server sends one copy between
	// them, which is what a queue group is.
	second := must(c.SubscribeWithQueueGroup(t.Context(), "work.>", "builders"))(t)
	defer second.Close()
	loner := subscribed(t, c, "work.>")
	if _, ok := loner.QueueGroup(); ok {
		t.Error("a plain subscription has a queue group")
	}
	must(0, c.Publish(t.Context(), "work.item", []byte("job")))(t)
	if m := next(t, workers); string(m.Payload) != "job" {
		t.Errorf("%s", m.Payload)
	}
	// An ordinary subscription beside a group still gets its own copy.
	if m := next(t, loner); string(m.Payload) != "job" {
		t.Errorf("%s", m.Payload)
	}
	if m, err := second.TryNext(); m != nil || err != nil {
		t.Errorf("the second member got a copy: %v, %v", m, err)
	}
	var subs []string
	for _, op := range s.opsUntil("PUB") {
		if op.verb == "SUB" {
			subs = append(subs, op.render())
		}
	}
	if !slices.Equal(subs, []string{"SUB work.> builders 1", "SUB work.> builders 2", "SUB work.> - 3"}) {
		t.Errorf("the wire: %q", subs)
	}
	shutdown(t, c)
}

func TestASubscriptionIsAnIteratorThatEndsWithIt(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	orders := subscribed(t, c, "orders.>")
	must(0, c.Publish(t.Context(), "orders.a", []byte("1")))(t)
	must(0, c.Publish(t.Context(), "orders.b", []byte("2")))(t)
	must(0, c.Flush(t.Context()))(t)
	var seen []string
	for m, err := range orders.Messages(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		seen = append(seen, string(m.Payload))
		if len(seen) == 2 {
			must(0, orders.Unsubscribe(t.Context()))(t)
		}
	}
	// The loop ends by itself once the subscription does: an ended
	// iteration is not a failure.
	if !slices.Equal(seen, []string{"1", "2"}) {
		t.Errorf("%q", seen)
	}
	shutdown(t, c)
}

func TestBreakingOutOfTheIteratorLosesNothing(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	orders := subscribed(t, c, "orders.>")
	for _, p := range []string{"1", "2"} {
		must(0, c.Publish(t.Context(), "orders.a", []byte(p)))(t)
	}
	for m, err := range orders.Messages(t.Context()) {
		if err != nil || string(m.Payload) != "1" {
			t.Errorf("%v, %v", m, err)
		}
		break
	}
	if m := next(t, orders); string(m.Payload) != "2" {
		t.Errorf("after the break: %s", m.Payload)
	}
	shutdown(t, c)
}

func TestUnsubscribeAfterOneEndsTheSubscription(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	orders := subscribed(t, c, "orders.>")
	must(0, orders.UnsubscribeAfter(t.Context(), 1))(t)
	// The flush makes the UNSUB a fact on the server before anything is
	// published: PING and PONG are the protocol's only round trip.
	must(0, c.Flush(t.Context()))(t)
	must(0, c.Publish(t.Context(), "orders.a", []byte("1")))(t)
	if m := next(t, orders); string(m.Payload) != "1" {
		t.Errorf("%s", m.Payload)
	}
	// The count is the client's too, so the subscription is over whether
	// or not the server sends more; the end is io.EOF, not a failure.
	if m, err := orders.Next(t.Context()); err != io.EOF {
		t.Errorf("after the count: %v, %v, want io.EOF", m, err)
	}
	if m, err := orders.TryNext(); err != io.EOF {
		t.Errorf("a try after the end: %v, %v, want io.EOF", m, err)
	}
	if !slices.Contains(s.rendered("PUB"), "UNSUB 1 1") {
		t.Error("no UNSUB 1 1 on the wire")
	}
	shutdown(t, c)
}

func TestARequestIsAnswered(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	echo := subscribed(t, c, "service.echo")
	answered := testkit.Async(func() (struct{}, error) {
		request, err := echo.Next(t.Context())
		if err != nil {
			return struct{}{}, err
		}
		if request.ReplyTo == nil {
			return struct{}{}, errors.New("a request without a reply subject")
		}
		return struct{}{}, c.Publish(t.Context(), *request.ReplyTo, append([]byte("pong:"), request.Payload...))
	})
	reply := must(c.Request(t.Context(), "service.echo", []byte("ping"), patient))(t)
	must(testkit.Await(answered))(t)
	if string(reply.Payload) != "pong:ping" || !strings.HasPrefix(reply.Subject, InboxPrefix) {
		t.Errorf("%v: %s", reply, reply.Payload)
	}
	shutdown(t, c)
}

func TestARequestAnsweredByAResponderElsewhere(t *testing.T) {
	// The responder is the server: what a requester alone in its goroutine
	// sees (Python's synchronous surface).
	s := startServer(t, nil, nil)
	s.respondTo("service.echo", []byte("pong"))
	c := connected(t, s, nil)
	reply := must(c.Request(t.Context(), "service.echo", []byte("ping"), patient))(t)
	if string(reply.Payload) != "pong" || !strings.HasPrefix(reply.Subject, InboxPrefix) || reply.Status != -1 {
		t.Errorf("%v", reply)
	}
	shutdown(t, c)
}

func TestARequestWithoutAResponderTimesOut(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	// Somebody is subscribed, so there is no 503: the window simply closes,
	// which is the other fact entirely. The subscription is kept: closing
	// it unsubscribes.
	listening := subscribed(t, c, "service.slow")
	must(0, c.Flush(t.Context()))(t)
	_, err := c.Request(t.Context(), "service.slow", []byte("ping"), 200*time.Millisecond)
	if !errors.Is(err, ErrRequestTimeout) || !errors.Is(err, KindRequestTimeout) || errors.Is(err, KindNoResponders) {
		t.Errorf("%v, want RequestTimeout", err)
	}
	if listening.SID() != 1 {
		t.Errorf("sid %d", listening.SID())
	}
	shutdown(t, c)
}

func TestA503IsNoRespondersAndNotTheTimeoutKind(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	// A window nobody reaches: 503 means nobody was listening, now.
	_, err := c.Request(t.Context(), "nobody.listening", []byte("ping"), patient)
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindNoResponders || errors.Is(err, KindRequestTimeout) {
		t.Errorf("%v, want NoResponders", err)
	}
	shutdown(t, c)
}

func TestRequestManyCollectsWhatArrivedInTheWindow(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	fan := subscribed(t, c, "service.fan")
	answered := testkit.Async(func() (struct{}, error) {
		request, err := fan.Next(t.Context())
		if err != nil {
			return struct{}{}, err
		}
		for _, p := range []string{"first", "second"} {
			if err := c.Publish(t.Context(), *request.ReplyTo, []byte(p)); err != nil {
				return struct{}{}, err
			}
		}
		return struct{}{}, nil
	})
	replies := must(c.RequestMany(t.Context(), "service.fan", []byte("ping"), patient, 2))(t)
	must(testkit.Await(answered))(t)
	if len(replies) != 2 || string(replies[0].Payload) != "first" || string(replies[1].Payload) != "second" {
		t.Errorf("%v", replies)
	}
	// The server's own responders, two of them.
	s.respondTo("service.both", []byte("one"))
	s.respondTo("service.both", []byte("two"))
	replies = must(c.RequestMany(t.Context(), "service.both", []byte("ping"), patient, 2))(t)
	if len(replies) != 2 || string(replies[0].Payload) != "one" || string(replies[1].Payload) != "two" {
		t.Errorf("%v", replies)
	}
	// A window that closes on nothing is a result, not a failure.
	subscribed(t, c, "service.quiet")
	must(0, c.Flush(t.Context()))(t)
	if replies := must(c.RequestMany(t.Context(), "service.quiet", nil, 100*time.Millisecond, 3))(t); len(replies) != 0 {
		t.Errorf("%v", replies)
	}
	shutdown(t, c)
}

func TestHeadersCrossInBothDirections(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	traced := subscribed(t, c, "orders.>")
	sent := []Header{{"Trace-Id", "abc"}, {"Link", "a"}, {"Link", "b"}}
	must(0, c.PublishWith(t.Context(), "orders.created", PublishOptions{Headers: sent, Payload: []byte("body")}))(t)
	m := next(t, traced)
	// Order and duplicates survive: the block is a list and not a map.
	if !slices.Equal(m.Headers, sent) || string(m.Payload) != "body" || m.Status != -1 {
		t.Errorf("%+v", m)
	}
	if v, ok := m.Header("link", true); !ok || v != "a" {
		t.Errorf("the first Link: %q %v", v, ok)
	}
	// A block of no entries is a block, and a status line travels.
	must(0, c.PublishWith(t.Context(), "orders.created", PublishOptions{Headers: []Header{}, Status: 404, Description: "Not Found"}))(t)
	m = next(t, traced)
	if m.Headers == nil || len(m.Headers) != 0 || m.Status != 404 || m.Description == nil || *m.Description != "Not Found" || len(m.Payload) != 0 {
		t.Errorf("an empty block with a status: %+v", m)
	}
	var written []*wireOp
	for _, op := range s.opsUntil("HPUB") {
		if op.verb == "HPUB" {
			written = append(written, op)
		}
	}
	if !slices.Equal(written[0].headers, sent) || string(written[0].payload) != "body" {
		t.Errorf("the wire: %+v", written[0])
	}
	if op := s.op(); op.verb != "HPUB" || op.status != 404 || op.description != "Not Found" || len(op.headers) != 0 {
		t.Errorf("the wire: %+v", op)
	}
	shutdown(t, c)
}

func TestAPublishWithAReplySubjectCarriesIt(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	listening := subscribed(t, c, "service.echo")
	must(0, c.PublishWith(t.Context(), "service.echo", PublishOptions{ReplyTo: "replies.here", Payload: []byte("ask")}))(t)
	m := next(t, listening)
	if m.ReplyTo == nil || *m.ReplyTo != "replies.here" || string(m.Payload) != "ask" || m.Headers != nil {
		t.Errorf("%+v", m)
	}
	if got := s.rendered("PUB"); got[len(got)-1] != "PUB service.echo replies.here ask" {
		t.Errorf("the wire: %q", got)
	}
	shutdown(t, c)
}

func TestEmptyBytesArriveAsEmptyBytes(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	orders := subscribed(t, c, "orders.>")
	for _, payload := range [][]byte{nil, {}} {
		must(0, c.Publish(t.Context(), "orders.empty", payload))(t)
		if m := next(t, orders); m.Payload == nil || len(m.Payload) != 0 {
			t.Errorf("%#v", m.Payload)
		}
	}
	shutdown(t, c)
}

func TestACanceledNextLeavesTheSubscriptionUsable(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	orders := subscribed(t, c, "orders.>")
	ctx, cancel := context.WithCancel(t.Context())
	pending := testkit.Async(func() (*Message, error) { return orders.Next(ctx) })
	testkit.UntilParked(t, "(*Subscription).Next", 1)
	// While one goroutine waits, a try finds nothing: nothing came.
	if m, err := orders.TryNext(); m != nil || err != nil {
		t.Errorf("a try beside a waiting receive: %v, %v", m, err)
	}
	cancel()
	if _, err := testkit.Await(pending); !errors.Is(err, context.Canceled) {
		t.Errorf("the canceled receive: %v", err)
	}
	must(0, c.Publish(t.Context(), "orders.a", []byte("after")))(t)
	if m := next(t, orders); string(m.Payload) != "after" {
		t.Errorf("%s", m.Payload)
	}
	shutdown(t, c)
}

func TestAMessageTakenByACanceledNextIsNotLost(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	orders := subscribed(t, c, "orders.created")
	ctx, cancel := context.WithCancel(t.Context())
	pending := testkit.Async(func() (*Message, error) { return orders.Next(ctx) })
	testkit.UntilParked(t, "(*Subscription).Next", 1)
	// The cancel and the message race: either the canceled receive's last
	// attempt returns it, or the take it left in flight in the library
	// keeps it for the next.
	cancel()
	s.sendMsg("orders.created", orders.SID(), []byte("kept"))
	got, err := testkit.Await(pending)
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if got == nil {
		got = next(t, orders)
	}
	if string(got.Payload) != "kept" {
		t.Errorf("%s", got.Payload)
	}
	if m, err := orders.TryNext(); m != nil || err != nil {
		t.Errorf("a second copy: %v, %v", m, err)
	}
	shutdown(t, c)
}

func TestAReceiveWhoseContextEndsLosesNothing(t *testing.T) {
	// Python's next_msg(timeout) that raises RequestTimeout: here the
	// caller's context ends the wait with its own error.
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	quiet := subscribed(t, c, "orders.>")
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if m, err := quiet.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("%v, %v, want the context's deadline", m, err)
	}
	// A context that already ended tries once and does not wait.
	ended, stop := context.WithCancel(t.Context())
	stop()
	if _, err := quiet.Next(ended); !errors.Is(err, context.Canceled) {
		t.Errorf("an ended context: %v", err)
	}
	must(0, c.Publish(t.Context(), "orders.a", []byte("there")))(t)
	must(0, c.Flush(t.Context()))(t)
	if m := next(t, quiet); string(m.Payload) != "there" {
		t.Errorf("%s", m.Payload)
	}
	shutdown(t, c)
}

func TestACanceledRequestLeavesTheConnectionUsable(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	subscribed(t, c, "service.slow")
	ctx, cancel := context.WithCancel(t.Context())
	pending := testkit.Async(func() (*Message, error) { return c.Request(ctx, "service.slow", nil, patient) })
	testkit.UntilParked(t, "(*Connection).Request", 1)
	cancel()
	if _, err := testkit.Await(pending); !errors.Is(err, context.Canceled) {
		t.Errorf("the canceled request: %v", err)
	}
	s.respondTo("service.echo", []byte("pong"))
	if reply := must(c.Request(t.Context(), "service.echo", nil, patient))(t); string(reply.Payload) != "pong" {
		t.Errorf("%s", reply.Payload)
	}
	shutdown(t, c)
}

func TestAPayloadAboveMaxPayloadIsRefusedBeforeTheWire(t *testing.T) {
	info := fullInfo()
	info["max_payload"] = 16
	s := startServer(t, info, nil)
	c := connected(t, s, nil)
	if got := must(c.MaxPayload())(t); got != 16 {
		t.Errorf("max payload %d", got)
	}
	err := c.Publish(t.Context(), "orders.created", bytes.Repeat([]byte("x"), 17))
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindPayloadTooLarge || failure.Max != 16 || !strings.Contains(failure.Message, "17") {
		t.Errorf("%v, want PayloadTooLarge with the bound 16", err)
	}
	// The connection is still usable, which is the point of checking
	// locally: the server would have answered -ERR and closed.
	must(0, c.Publish(t.Context(), "orders.created", bytes.Repeat([]byte("x"), 16)))(t)
	shutdown(t, c)
}

func TestASubjectThisClientWillNotSendIsRefused(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	for _, subject := range []string{"", "a..b", "orders.*", "orders.>.created"} {
		var failure *Error
		if err := c.Publish(t.Context(), subject, []byte("x")); !errors.As(err, &failure) || failure.Kind != KindInvalidSubject || failure.Condition == "" {
			t.Errorf("publish to %q: %v, want InvalidSubject naming the rule", subject, err)
		}
	}
	if _, err := c.Subscribe(t.Context(), "orders.>.created"); !errors.Is(err, ErrInvalidSubject) {
		t.Errorf("subscribe: %v", err)
	}
	if _, err := c.SubscribeWithQueueGroup(t.Context(), "orders.>", "two words"); !errors.Is(err, ErrInvalidSubject) {
		t.Errorf("a queue group: %v", err)
	}
	// The ABI takes UTF-8 only, so octets that are not are the ABI's own
	// refusal (Python's InvalidArgument).
	if err := c.Publish(t.Context(), "orders.\xff", []byte("x")); !errors.Is(err, ErrInval) {
		t.Errorf("a subject that is not UTF-8: %v, want ErrInval", err)
	}
	if err := c.Publish(t.Context(), "orders.\x00", []byte("x")); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "subject") {
		t.Errorf("a NUL: %v, want ErrInval naming the subject", err)
	}
	shutdown(t, c)
}

func TestASubjectThatIsNotUTF8ReadsBackUnchanged(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	orders := subscribed(t, c, "orders.>")
	s.sendMsg("orders.\xff", orders.SID(), []byte("x"))
	if m := next(t, orders); m.Subject != "orders.\xff" {
		t.Errorf("%q", m.Subject)
	}
	shutdown(t, c)
}

func TestAConnectionOptionReachesTheConnectLine(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, &ConnectOptions{Name: "go", Echo: no(), Verbose: false})
	must(0, c.Flush(t.Context()))(t)
	line := s.connectLine()
	if line["name"] != "go" || line["echo"] != false || line["verbose"] != false || line["headers"] != true || line["no_responders"] != true {
		t.Errorf("CONNECT %v", line)
	}
	shutdown(t, c)
	// Echo left nil sends nothing: the server's default.
	plain := connected(t, s, nil)
	must(0, plain.Flush(t.Context()))(t)
	if _, sent := s.connectLine()["echo"]; sent {
		t.Errorf("CONNECT %v", s.connectLine())
	}
	shutdown(t, plain)
}

func TestALaterInfoCarriesTheLameDuckNotice(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	if must(c.IsLameDuck())(t) {
		t.Error("lame duck before the notice")
	}
	notified := testkit.Async(func() (bool, error) { return c.LameDuckNotice(t.Context()) })
	testkit.UntilParked(t, "(*Connection).LameDuckNotice", 1)
	// An asynchronous INFO, which is how a draining server says so. It
	// names nothing else, and nothing else changes: a topology notice that
	// omits headers must not revoke them.
	s.sendInfo(map[string]any{"ldm": true})
	if !must(testkit.Await(notified))(t) {
		t.Error("no notice")
	}
	if !must(c.IsLameDuck())(t) || !must(c.HeadersSupported())(t) || must(c.MaxPayload())(t) != 1048576 || !must(c.Info())(t).LameDuck {
		t.Error("the later INFO did not merge")
	}
	shutdown(t, c)
}

func TestTheAmbientReactorIsAbsentAndASecondConnectionCanShareTheFirstOnes(t *testing.T) {
	if _, err := ConnectCurrent(); !errors.Is(err, ErrRuntime) {
		t.Errorf("%v", err)
	}
	s := startServer(t, nil, nil)
	other := startServer(t, nil, nil)
	first := connected(t, s, nil)
	second := must(ConnectSharing(t.Context(), first, "127.0.0.1", other.port, nil))(t)
	defer second.Close()
	sub := subscribed(t, second, "orders.>")
	must(0, second.Publish(t.Context(), "orders.a", []byte("shared")))(t)
	if m := next(t, sub); string(m.Payload) != "shared" {
		t.Errorf("%s", m.Payload)
	}
	// The reactor lives with the last connection on it.
	first.Close()
	third := must(ConnectSharing(t.Context(), second, "127.0.0.1", s.port, nil))(t)
	defer third.Close()
	must(0, third.Flush(t.Context()))(t)
	if _, err := ConnectSharing(t.Context(), first, "127.0.0.1", s.port, nil); !errors.Is(err, ErrClosed) {
		t.Errorf("sharing a closed connection's reactor: %v, want ErrClosed", err)
	}
	shutdown(t, second)
	shutdown(t, third)
}

func TestTheConnectionEndsWhenTheServerGoesAway(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	ending := testkit.Async(func() (State, error) { return c.Closed(t.Context()) })
	testkit.UntilParked(t, "(*Connection).Closed", 1)
	s.stop()
	state := must(testkit.Await(ending))(t)
	if state.IsUsable() || (state.Kind != StateClosed && state.Kind != StateFailed) {
		t.Errorf("%v", state)
	}
	// Nothing further can be sent on it, and saying so is not a hang.
	if err := c.Publish(t.Context(), "orders.a", []byte("late")); !errors.As(err, new(*Error)) {
		t.Errorf("%v, want a refusal", err)
	}
}

func TestAFailedConnectionKeepsTheReasonInItsState(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	ending := testkit.Async(func() (State, error) { return c.Closed(t.Context()) })
	testkit.UntilParked(t, "(*Connection).Closed", 1)
	s.send([]byte("-ERR 'Authorization Violation'\r\n"))
	state := must(testkit.Await(ending))(t)
	if state.Kind != StateFailed || state.Why == "" || state.IsUsable() || !strings.Contains(state.String(), "failed") {
		t.Errorf("%v", state)
	}
	if now := must(c.State())(t); now.Why != state.Why {
		t.Errorf("%v, then %v", state, now)
	}
}

func TestInfoIsASnapshotOfEveryFieldTheServerSent(t *testing.T) {
	info := fullInfo()
	info["host"], info["port"], info["auth_required"], info["tls_available"] = "0.0.0.0", 4222, true, true
	info["connect_urls"] = []string{"10.0.0.2:4222", "10.0.0.3:4222"}
	s := startServer(t, info, nil)
	c := connected(t, s, &ConnectOptions{Token: "t"})
	i := must(c.Info())(t)
	if *i.ServerID != "SCRIPTED" || *i.ServerName != "scripted" || *i.Version != "2.14.0" || i.Proto != 1 ||
		*i.Host != "0.0.0.0" || i.Port == nil || *i.Port != 4222 || i.MaxPayload != 1048576 {
		t.Errorf("%+v", i)
	}
	if !i.Headers || !i.AuthRequired || !i.TLSAvailable || i.TLSRequired || i.TLSVerify || i.LameDuck || i.Nonce != nil {
		t.Errorf("%+v", i)
	}
	if !slices.Equal(i.ConnectURLs, []string{"10.0.0.2:4222", "10.0.0.3:4222"}) {
		t.Errorf("%q", i.ConnectURLs)
	}
	// A later INFO merges into the connection's; the snapshot taken before
	// does not move.
	s.sendInfo(map[string]any{"connect_urls": []string{"10.0.0.4:4222"}})
	must(0, c.Flush(t.Context()))(t)
	if !slices.Equal(i.ConnectURLs, []string{"10.0.0.2:4222", "10.0.0.3:4222"}) {
		t.Errorf("the snapshot moved: %q", i.ConnectURLs)
	}
	if now := must(c.Info())(t); !slices.Equal(now.ConnectURLs, []string{"10.0.0.4:4222"}) || now.MaxPayload != 1048576 {
		t.Errorf("the merged INFO: %+v", now)
	}
	if s.connectLine()["auth_token"] != "t" {
		t.Errorf("CONNECT %v", s.connectLine())
	}
	shutdown(t, c)
}

func TestASubscriptionOutlivesTheConnectionObject(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	orders := subscribed(t, c, "orders.>")
	c.Close()
	s.sendMsg("orders.a", orders.SID(), []byte("still here"))
	if m := next(t, orders); string(m.Payload) != "still here" {
		t.Errorf("%s", m.Payload)
	}
}

func TestShuttingDownTwiceIsNotAFailure(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	shutdown(t, c)
	shutdown(t, c)
	if state := must(c.State())(t); state.Kind != StateClosed {
		t.Errorf("%v", state)
	}
	if err := c.Publish(t.Context(), "orders.a", []byte("late")); !errors.As(err, new(*Error)) {
		t.Errorf("%v, want a refusal", err)
	}
}

func TestABadWindowOrCountIsAConfigurationError(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	if _, err := c.Request(t.Context(), "service.echo", nil, -time.Second); !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "window") {
		t.Errorf("a negative window: %v", err)
	}
	for _, count := range []uint64{0, 1 << 62} {
		if _, err := c.RequestMany(t.Context(), "service.echo", nil, time.Second, count); !errors.Is(err, ErrConfiguration) {
			t.Errorf("%d replies: %v, want ErrConfiguration", count, err)
		}
	}
	shutdown(t, c)
}

func TestAnUnsubscribeDoesNotWaitBehindAPendingReceive(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	orders := subscribed(t, c, "orders.>")
	pending := testkit.Async(func() (*Message, error) { return orders.Next(t.Context()) })
	testkit.UntilParked(t, "(*Subscription).Next", 1)
	must(0, orders.Unsubscribe(t.Context()))(t)
	if m, err := testkit.Await(pending); err != io.EOF {
		t.Errorf("the pending receive: %v, %v, want io.EOF", m, err)
	}
	shutdown(t, c)
}

func TestClosingAConnectionEndsItsPendingWaitsWithClosed(t *testing.T) {
	// B-403: a wait on an operation of a closed Connection ends with
	// ErrClosed, as in JavaScript, the JVM and the mqtt package (Python and
	// BEAM let it run to its own end).
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	slow := subscribed(t, c, "service.slow")
	request := testkit.Async(func() (*Message, error) { return c.Request(t.Context(), "service.slow", nil, patient) })
	notice := testkit.Async(func() (bool, error) { return c.LameDuckNotice(t.Context()) })
	ended := testkit.Async(func() (State, error) { return c.Closed(t.Context()) })
	testkit.UntilParked(t, "(*Connection).Request", 1)
	testkit.UntilParked(t, "(*Connection).LameDuckNotice", 1)
	testkit.UntilParked(t, "(*Connection).Closed", 1)
	c.Close()
	if _, err := testkit.Await(request); !errors.Is(err, ErrClosed) || !errors.Is(err, KindClosed) {
		t.Errorf("the request: %v, want ErrClosed", err)
	}
	if _, err := testkit.Await(notice); !errors.Is(err, ErrClosed) {
		t.Errorf("the lame duck notice: %v, want ErrClosed", err)
	}
	if _, err := testkit.Await(ended); !errors.Is(err, ErrClosed) {
		t.Errorf("the end: %v, want ErrClosed", err)
	}
	if err := c.Publish(t.Context(), "orders.a", nil); !errors.Is(err, ErrClosed) {
		t.Errorf("a publish on a closed connection: %v", err)
	}
	if c.String() != "Connection(released)" {
		t.Errorf("String: %s", c)
	}
	// The subscription kept the library's connection: the request reached
	// it. A closed subscription ends its take the same way.
	if m := next(t, slow); m.ReplyTo == nil {
		t.Errorf("the request without its reply subject: %v", m)
	}
	pending := testkit.Async(func() (*Message, error) { return slow.Next(t.Context()) })
	testkit.UntilParked(t, "(*Subscription).Next", 1)
	slow.Close()
	if _, err := testkit.Await(pending); !errors.Is(err, ErrClosed) {
		t.Errorf("the take of a closed subscription: %v, want ErrClosed", err)
	}
}

func TestAnEndedContextEndsAConnectWithoutWaiting(t *testing.T) {
	// A peer that accepts and never sends its INFO.
	port := listenSilently(t)
	ctx, cancel := context.WithCancel(t.Context())
	pending := testkit.Async(func() (*Connection, error) { return Connect(ctx, "127.0.0.1", port, nil) })
	testkit.UntilParked(t, "(*connectStart).connect", 1)
	cancel()
	if c, err := testkit.Await(pending); !errors.Is(err, context.Canceled) {
		t.Errorf("%v, %v, want the context's error", c, err)
	}
}
