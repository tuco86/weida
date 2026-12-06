//go:build integration

package amqp

// The integration tier: connections, sessions and links against the
// scripted peer: what a send returns, who grants credit, what the
// answering attach and begin say, how a close, an end and a detach are
// reported and sent, and every settling call as the disposition it puts
// on the wire (the Python package's tests/integration/test_asyncio.py, and
// the BEAM package's weida_amqp_link_io_tests).

import (
	"context"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

func TestASendReturnsTheOutcomeThePeerCommittedTo(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.receivingPeer(1)
		if payload := c.readTransfer(); !strings.Contains(string(payload), "an order") {
			panic("the payload: " + string(payload))
		}
		c.settle(described(pACCEPTED))
		c.expectClose()
	})
	conn, _, sender := attached(t, p, "orders", Sender, "/queues/orders", nil)
	// The whole point: an outcome, not a boolean.
	outcome := must(sender.Send(t.Context(), &Message{Body: Data([]byte("an order"))}))(t)
	if outcome == nil || outcome.Kind != Accepted || outcome.String() != "accepted" || outcome.MayBeRedelivered || outcome.IncrementsDeliveryCount {
		t.Errorf("%+v", outcome)
	}
	done(t, p, conn)
}

func TestARejectionArrivesAsAnOutcomeWithItsReason(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.receivingPeer(1)
		c.readTransfer()
		c.settle(described(pREJECTED, perror("amqp:decode-error", "not json")))
		c.expectClose()
	})
	conn, _, sender := attached(t, p, "orders", Sender, "/queues/orders", nil)
	outcome := must(sender.Send(t.Context(), &Message{Body: Data([]byte("bad"))}))(t)
	// The message will not come back, and this attempt counts against a
	// redelivery limit.
	if outcome.Kind != Rejected || outcome.MayBeRedelivered || !outcome.IncrementsDeliveryCount {
		t.Errorf("%+v", outcome)
	}
	if outcome.Error == nil || outcome.Error.String() != "amqp:decode-error: not json" {
		t.Errorf("the reason: %+v", outcome.Error)
	}
	done(t, p, conn)
}

func TestNothingArrivesBeforeCreditIsGranted(t *testing.T) {
	granted := make(chan struct{})
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.answerBegin(400)
		c.answerAttach(true)
		// The client's flow granting credit: until it arrives this peer may
		// send nothing at all, the scheme's own starting point.
		c.expect(pFLOW)
		close(granted)
		c.sendTransfer(dataSection([]byte("an invoice")), false)
		c.expectClose()
	})
	conn, _, receiver := attached(t, p, "invoices", Receiver, "/queues/invoices", nil)
	credit := must(receiver.Credit(t.Context()))(t)
	if credit.LinkCredit != 0 || credit.Role != Receiver {
		t.Errorf("a fresh link carries no permission: %+v", credit)
	}
	select {
	case <-granted:
		t.Fatal("this package granted credit by itself")
	default:
	}
	if err := receiver.GrantCredit(t.Context(), 5); err != nil {
		t.Fatal(err)
	}
	delivery := must(receiver.NextDelivery(t.Context()))(t)
	sections := must(delivery.Sections())(t)
	if string(sections.Body.Bytes()) != "an invoice" || delivery.ID != 0 || delivery.Settled {
		t.Errorf("%v %+v", delivery, sections.Body)
	}
	if after := must(receiver.Credit(t.Context()))(t); after.LinkCredit != 4 {
		t.Errorf("one message, one unit of credit: %+v", after)
	}
	if err := receiver.Accept(t.Context(), delivery.ID); err != nil {
		t.Fatal(err)
	}
	done(t, p, conn)
}

func TestTheDeliveriesAreAnIteratorAndABreakLeavesTheLinkUsable(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.sendingPeer()
		for n := range 4 {
			c.sendTransfer(valueSection("invoice-"+string(rune('0'+n))), true)
		}
		c.expectClose()
	})
	conn, _, receiver := attached(t, p, "invoices", Receiver, "/queues/invoices", nil)
	if err := receiver.GrantCredit(t.Context(), 4); err != nil {
		t.Fatal(err)
	}
	var seen []any
	for delivery, err := range receiver.Deliveries(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		// A settled delivery needs no answer: the sender has already
		// forgotten it.
		if !delivery.Settled {
			t.Error("not settled")
		}
		seen = append(seen, must(delivery.Sections())(t).Body.Value)
		if len(seen) == 3 {
			break
		}
	}
	if !reflect.DeepEqual(seen, []any{"invoice-0", "invoice-1", "invoice-2"}) {
		t.Errorf("%v", seen)
	}
	// The fourth: still the link's, never lost by the break.
	fourth := must(receiver.NextDelivery(t.Context()))(t)
	if v := must(fourth.Sections())(t).Body.Value; v != "invoice-3" {
		t.Errorf("%v", v)
	}
	done(t, p, conn)
}

func TestTheAnsweringAttachIsDataAndIsReadable(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.answerBegin(400)
		c.answerAttach(false)
		c.expectClose()
	})
	conn, _, sender := attached(t, p, "orders", Sender, "/queues/orders", &AttachOptions{RcvSettleMode: Second})
	negotiated := must(sender.Negotiated(t.Context()))(t)
	// The peer answered first, so second is not in force however it was
	// asked for: a caller that did not look would believe it had a
	// guarantee it does not have.
	if negotiated == nil || negotiated.RcvSettleMode != First || negotiated.SndSettleMode != Mixed || negotiated.TargetAddress() != "q" {
		t.Fatalf("%+v", negotiated)
	}
	if negotiated.RemoteTarget.Durable != DurableNone || negotiated.SourceAddress() != "q" {
		t.Errorf("%+v", negotiated.RemoteTarget)
	}
	if source := must(sender.RemoteSource(t.Context()))(t); source == nil || source.Address != "q" {
		t.Errorf("%+v", source)
	}
	if target := must(sender.RemoteTarget(t.Context()))(t); target == nil || target.Address != "q" {
		t.Errorf("%+v", target)
	}
	// The two handle spaces are independent, and the numbers differ.
	input, ok, err := sender.InputHandle(t.Context())
	if sender.OutputHandle() != 0 || input != peerLinkHandle || !ok || err != nil {
		t.Errorf("output %d, input %d %v %v", sender.OutputHandle(), input, ok, err)
	}
	if sender.Name() != "orders" || sender.Role() != Sender {
		t.Errorf("%v", sender)
	}
	if state := must(sender.State(t.Context()))(t); state.Kind != LinkAttached || !state.Usable || state.Condition != nil {
		t.Errorf("%+v", state)
	}
	done(t, p, conn)
}

func TestTheSessionWindowsAreReadable(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.answerBegin(1)
		c.expectClose()
	})
	conn, session := begun(t, p)
	// One frame of room: a sender that stalls with credit in hand is
	// diagnosed here.
	windows := must(session.Windows(t.Context()))(t)
	if windows.RemoteIncomingWindow != 1 || windows.IncomingWindow != DefaultWindow || !windows.SeenRemoteBegin || windows.WireNextIncomingID == nil {
		t.Errorf("%+v", windows)
	}
	if !strings.Contains(windows.String(), "remote_incoming=1") {
		t.Error(windows)
	}
	incoming, ok, err := session.IncomingChannel(t.Context())
	if session.OutgoingChannel() != 0 || incoming != peerChannel || !ok || err != nil {
		t.Errorf("outgoing %d, incoming %d %v %v", session.OutgoingChannel(), incoming, ok, err)
	}
	if state := must(session.State(t.Context()))(t); state.Kind != SessionBegun || !state.Usable || state.Discarding {
		t.Errorf("%+v", state)
	}
	if !must(session.MaySend(t.Context()))(t) {
		t.Error("a window of one has room")
	}
	if session.Connection() != conn {
		t.Error("the session's connection")
	}
	done(t, p, conn)
}

func TestAPeersConditionIsItsOwnKind(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		// A close carrying a condition, before any session exists.
		c.sendClose(perror("amqp:resource-limit-exceeded", "too many connections"))
		c.closed()
	})
	conn := connectTo(t, p, nil)
	_, err := conn.Begin(t.Context(), nil)
	var failed *Error
	if !errors.As(err, &failed) || failed.Kind != KindResourceLimitExceeded || !errors.Is(err, KindResourceLimitExceeded) ||
		failed.Condition != "amqp:resource-limit-exceeded" || !strings.Contains(failed.Message, "too many connections") {
		t.Fatalf("%v", err)
	}
	if Conditions[KindResourceLimitExceeded] != "amqp:resource-limit-exceeded" {
		t.Error("the table")
	}
	state := must(conn.Closed(t.Context()))(t)
	if state.Kind != ConnectionClosed || state.Usable || state.Condition == nil || state.Condition.String() != "amqp:resource-limit-exceeded: too many connections" {
		t.Errorf("%+v", state)
	}
	if state.String() != "closed: amqp:resource-limit-exceeded: too many connections" {
		t.Error(state)
	}
	conn.Close()
	p.ok(t)
}

func TestADeliveryIsAValueItsSectionsTheSameOnEveryAccess(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.sendingPeer()
		c.sendTransfer(dataSection([]byte("once")), true)
		c.expectClose()
	})
	conn, _, receiver := attached(t, p, "invoices", Receiver, "/queues/invoices", nil)
	if err := receiver.GrantCredit(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	delivery := must(receiver.NextDelivery(t.Context()))(t)
	first := must(delivery.Sections())(t)
	if second := must(delivery.Sections())(t); first != second || string(first.Body.Bytes()) != "once" || string(delivery.Tag) != "t-0" {
		t.Errorf("%v %v", first, second)
	}
	done(t, p, conn)
}

func TestTheLinkEventsReportTheFlowTheOutcomeAndTheDetach(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.receivingPeer(2)
		c.readTransfer()
		c.settle(described(pACCEPTED))
		c.sendDetach(perror("amqp:link:stolen", "attached elsewhere"))
		c.expectClose()
	})
	conn, _, sender := attached(t, p, "orders", Sender, "/queues/orders", nil)
	flow := must(sender.NextEvent(t.Context()))(t)
	if flow.Kind != EventFlow || flow.Credit.LinkCredit != 2 || flow.Credit.Role != Sender {
		t.Errorf("%v", flow)
	}
	sent := must(sender.SendNowait(t.Context(), &Message{Body: Data([]byte("x"))}))(t)
	answer := must(sender.NextEvent(t.Context()))(t)
	if answer.Kind != EventOutcome || answer.DeliveryID != sent.DeliveryID || answer.Outcome.Kind != Accepted || !answer.Settled {
		t.Errorf("%v", answer)
	}
	detached := must(sender.NextEvent(t.Context()))(t)
	if detached.Kind != EventDetached || detached.Condition == nil || detached.Condition.String() != "amqp:link:stolen: attached elsewhere" {
		t.Errorf("%v", detached)
	}
	if _, err := sender.NextEvent(t.Context()); err != io.EOF {
		t.Errorf("after the last: %v", err)
	}
	if state := must(sender.State(t.Context()))(t); state.Kind != LinkDetached || state.Condition == nil {
		t.Errorf("%+v", state)
	}
	done(t, p, conn)
}

func TestASessionReportsHowItEnded(t *testing.T) {
	answered := make(chan []byte, 1)
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.answerBegin(400)
		c.sendEnd(perror("amqp:session:window-violation", "too much"))
		// Part 2 section 2.5.4: an end is answered with an end.
		var codes []byte
		for {
			code, _, _ := c.performative()
			codes = append(codes, code)
			if code == pCLOSE {
				c.sendClose(pnull())
				break
			}
		}
		answered <- codes
	})
	conn, session := begun(t, p)
	var events []*SessionEvent
	for event, err := range session.Events(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		events = append(events, event)
	}
	if len(events) != 1 || events[0].Kind != EventEnded || events[0].Condition == nil ||
		events[0].Condition.String() != "amqp:session:window-violation: too much" {
		t.Errorf("%v", events)
	}
	if _, err := session.NextEvent(t.Context()); err != io.EOF {
		t.Errorf("after the last: %v", err)
	}
	if state := must(session.State(t.Context()))(t); state.Kind != SessionEnded {
		t.Errorf("%+v", state)
	}
	done(t, p, conn)
	if codes := <-answered; string(codes) != string([]byte{pEND, pCLOSE}) {
		t.Errorf("% x", codes)
	}
}

func TestTheSettlingCallsReachThePeerAsTheirDispositions(t *testing.T) {
	seen := make(chan [][]any, 1)
	p := startPeer(t, func(c *pconn) {
		c.sendingPeer()
		for range 5 {
			c.sendTransfer(dataSection([]byte("m")), false)
		}
		var dispositions [][]any
		for range 4 {
			dispositions = append(dispositions, c.expect(pDISPOSITION))
		}
		seen <- dispositions
		c.expectClose()
	})
	conn, _, receiver := attached(t, p, "invoices", Receiver, "/queues/invoices", nil)
	if err := receiver.GrantCredit(t.Context(), 5); err != nil {
		t.Fatal(err)
	}
	var ids []uint32
	for range 5 {
		ids = append(ids, must(receiver.NextDelivery(t.Context()))(t).ID)
	}
	ctx := t.Context()
	if err := errors.Join(
		receiver.Modify(ctx, ids[0], ptr(true), nil),
		receiver.Reject(ctx, ids[1], "amqp:decode-error", "not json"),
		receiver.Release(ctx, ids[2]),
		receiver.SettleRange(ctx, ids[3], ids[4], Disposition{Outcome: Accepted}),
	); err != nil {
		t.Fatal(err)
	}
	if pending := must(receiver.Unsettled(t.Context()))(t); len(pending) != 0 {
		t.Errorf("every delivery settled here: %+v", pending)
	}
	dispositions := <-seen
	done(t, p, conn)
	// role, first, last, settled, state
	for i, want := range []struct {
		first     uint64
		last      any
		state     uint64
		condition string
	}{
		{0, nil, pMODIFIED, ""}, {1, nil, pREJECTED, "amqp:decode-error"}, {2, nil, pRELEASED, ""}, {3, uint64(4), pACCEPTED, ""},
	} {
		d := dispositions[i]
		state := field(d, 4).(pdescribed)
		if field(d, 0) != true || field(d, 1) != want.first || (want.last != nil && field(d, 2) != want.last) ||
			field(d, 3) != true || state.code != want.state {
			t.Errorf("disposition %d: %#v", i, d)
		}
		if want.state == pMODIFIED && field(state.value.([]any), 0) != true {
			t.Errorf("delivery-failed: %#v", state)
		}
		if want.condition != "" {
			e := field(state.value.([]any), 0).(pdescribed)
			if field(e.value.([]any), 0) != psymbol(want.condition) || field(e.value.([]any), 1) != "not json" {
				t.Errorf("the rejection's error: %#v", e)
			}
		}
	}
}

func TestADrainAndAStopGoOutAsFlows(t *testing.T) {
	flows := make(chan [][]any, 1)
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.answerBegin(400)
		c.answerAttach(true)
		var seen [][]any
		for range 3 {
			seen = append(seen, c.expect(pFLOW))
		}
		flows <- seen
		c.expectClose()
	})
	conn, _, receiver := attached(t, p, "invoices", Receiver, "/queues/invoices", nil)
	if err := receiver.GrantCredit(t.Context(), 3); err != nil {
		t.Fatal(err)
	}
	if err := receiver.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if credit := must(receiver.Credit(t.Context()))(t); !credit.Drain {
		t.Errorf("%+v", credit)
	}
	if err := receiver.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	seen := <-flows
	done(t, p, conn)
	// link-credit, drain, echo
	for i, want := range [][3]any{{uint64(3), false, false}, {uint64(3), true, false}, {uint64(0), false, true}} {
		f := seen[i]
		got := [3]any{field(f, 6), field(f, 8) == true, field(f, 9) == true}
		if got != want {
			t.Errorf("flow %d: %v, want %v", i, got, want)
		}
	}
}

func TestReplenishingAndAFlowGoOutAsFlows(t *testing.T) {
	flows := make(chan [][]any, 1)
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.answerBegin(400)
		c.answerAttach(true)
		var seen [][]any
		for range 3 {
			seen = append(seen, c.expect(pFLOW))
		}
		flows <- seen
		c.expectClose()
	})
	conn, session, receiver := attached(t, p, "invoices", Receiver, "/queues/invoices", nil)
	ctx := t.Context()
	if err := errors.Join(receiver.GrantCredit(ctx, 2), receiver.ReplenishSessionWindow(ctx), session.Flow(ctx, true)); err != nil {
		t.Fatal(err)
	}
	seen := <-flows
	done(t, p, conn)
	// The session's own flow names no link (no handle) and asks for the
	// peer's back.
	if last := seen[2]; field(last, 4) != nil || field(last, 9) != true {
		t.Errorf("the session's flow: %#v", last)
	}
}

func TestDetachingEndingAndClosingSayWhy(t *testing.T) {
	type said struct{ detach, end, close []any }
	seen := make(chan said, 1)
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.answerBegin(400)
		c.answerAttach(false)
		var s said
		s.detach = c.expect(pDETACH)
		s.end = c.expect(pEND)
		s.close = c.expect(pCLOSE)
		c.sendClose(pnull())
		seen <- s
	})
	conn, session, link := attached(t, p, "orders", Sender, "/queues/orders", nil)
	ctx := t.Context()
	if err := errors.Join(
		link.DetachWith(ctx, true, "amqp:link:detach-forced", "moving"),
		session.EndWith(ctx, "amqp:internal-error", ""),
		conn.ShutdownWith(ctx, "amqp:connection:forced", "maintenance"),
	); err != nil {
		t.Fatal(err)
	}
	// The state keeps the peer's condition, and the peer closed without
	// one; the condition this end closed with is on the wire (below).
	state := must(conn.Closed(ctx))(t)
	if state.Kind != ConnectionClosed || state.Usable || state.Condition != nil || state.String() != "closed" {
		t.Errorf("%+v", state)
	}
	if now := must(conn.State())(t); now.Kind != ConnectionClosed || must(conn.IsUsable())(t) {
		t.Errorf("%+v", now)
	}
	s := <-seen
	p.ok(t)
	errorOf := func(fields []any, i int) []any {
		d, ok := field(fields, i).(pdescribed)
		if !ok || d.code != uint64(pERROR) {
			t.Fatalf("no error in %#v", fields)
		}
		return d.value.([]any)
	}
	if field(s.detach, 1) != true || !reflect.DeepEqual(errorOf(s.detach, 2)[:2], []any{psymbol("amqp:link:detach-forced"), "moving"}) {
		t.Errorf("detach %#v", s.detach)
	}
	if e := errorOf(s.end, 0); e[0] != psymbol("amqp:internal-error") || field(e, 1) != nil {
		t.Errorf("end %#v", s.end)
	}
	if !reflect.DeepEqual(errorOf(s.close, 0)[:2], []any{psymbol("amqp:connection:forced"), "maintenance"}) {
		t.Errorf("close %#v", s.close)
	}
}

func TestClosingALinkEndsItsPendingReceiveWithClosed(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.answerBegin(400)
		c.answerAttach(true)
		c.expectClose()
	})
	conn, _, receiver := attached(t, p, "invoices", Receiver, "/queues/invoices", nil)
	receive := testkit.Async(func() (*Delivery, error) { return receiver.NextDelivery(context.Background()) })
	testkit.UntilParked(t, "(*Link).NextDelivery", 1)
	receiver.Close()
	if _, err := testkit.Await(receive); !errors.Is(err, ErrClosed) || !errors.Is(err, KindHandleClosed) {
		t.Errorf("the receive: %v", err)
	}
	if _, err := receiver.Credit(t.Context()); !errors.Is(err, ErrClosed) {
		t.Errorf("a read: %v", err)
	}
	done(t, p, conn)
}

func TestClosingAConnectionEndsItsPendingWaitsWithClosed(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.closed()
	})
	conn := connectTo(t, p, nil)
	begin := testkit.Async(func() (*Session, error) { return conn.Begin(context.Background(), nil) })
	closed := testkit.Async(func() (*State, error) { return conn.Closed(context.Background()) })
	testkit.UntilParked(t, "(*Connection).Begin", 1)
	testkit.UntilParked(t, "(*Connection).Closed", 1)
	conn.Close()
	if _, err := testkit.Await(begin); !errors.Is(err, ErrClosed) {
		t.Errorf("the begin: %v", err)
	}
	if _, err := testkit.Await(closed); !errors.Is(err, ErrClosed) {
		t.Errorf("the closed wait: %v", err)
	}
	if _, err := conn.State(); !errors.Is(err, ErrClosed) {
		t.Errorf("a read: %v", err)
	}
	p.ok(t)
}

func TestAConnectThatIsGivenUpLeavesNothingBehind(t *testing.T) {
	// The peer never answers: the connect is still waiting when it gives
	// up, and giving up closes its socket, which is what ends the script.
	accepted := make(chan struct{})
	p := startPeer(t, func(c *pconn) {
		close(accepted)
		c.closed()
	})
	ctx, cancel := context.WithCancel(t.Context())
	connect := testkit.Async(func() (*Connection, error) {
		return Connect(ctx, "127.0.0.1", p.port, &ConnectOptions{ContainerID: "test"})
	})
	<-accepted
	testkit.UntilParked(t, "(*Context).connect", 1)
	cancel()
	if _, err := testkit.Await(connect); !errors.Is(err, context.Canceled) {
		t.Errorf("%v", err)
	}
	p.ok(t)
}

func TestTheReadsOfALinkWaitForItsOperation(t *testing.T) {
	// A send waiting for credit holds the link; a read waits for it, and
	// answers once the credit came and the send ended.
	credit := make(chan struct{})
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.answerBegin(400)
		c.answerAttach(false)
		<-credit
		c.grantCredit(1)
		c.readTransfer()
		c.settle(described(pACCEPTED))
		c.expectClose()
	})
	conn, _, sender := attached(t, p, "orders", Sender, "/queues/orders", nil)
	send := testkit.Async(func() (Sent, error) {
		return sender.SendNowait(context.Background(), &Message{Body: Data([]byte("x"))})
	})
	testkit.UntilParked(t, "(*Link).SendNowait", 1)
	read := testkit.Async(func() (*Credit, error) { return sender.Credit(context.Background()) })
	close(credit)
	if _, err := testkit.Await(send); err != nil {
		t.Fatal(err)
	}
	if c, err := testkit.Await(read); err != nil || c.Role != Sender {
		t.Errorf("%+v %v", c, err)
	}
	if outcome := must(sender.Settled(t.Context(), 0))(t); outcome.Kind != Accepted {
		t.Error(outcome)
	}
	done(t, p, conn)
}

func TestAReadWhoseContextEndsWhileAnOperationHoldsTheLinkReturnsItsError(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.answerBegin(400)
		c.answerAttach(false)
		c.expectClose()
	})
	conn, _, sender := attached(t, p, "orders", Sender, "/queues/orders", nil)
	sendCtx, stop := context.WithCancel(t.Context())
	send := testkit.Async(func() (Sent, error) { return sender.SendNowait(sendCtx, &Message{Body: Data([]byte("x"))}) })
	testkit.UntilParked(t, "(*Link).SendNowait", 1)
	readCtx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := sender.MaySend(readCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("%v", err)
	}
	stop()
	if _, err := testkit.Await(send); !errors.Is(err, context.Canceled) {
		t.Errorf("the send: %v", err)
	}
	// The canceled send was withdrawn and the link is usable.
	if may := must(sender.MaySend(t.Context()))(t); may {
		t.Error("no credit, and yet")
	}
	done(t, p, conn)
}
