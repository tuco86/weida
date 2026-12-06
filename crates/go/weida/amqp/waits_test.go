//go:build integration

package amqp

// The integration tier: waiting. Every method that waits blocks its
// goroutine in Go's netpoller and takes a context; what a context that ends
// does to a receive, a settled wait and a send, and the calls of one link
// from several goroutines (the Python package's tests/integration/
// test_sync.py and the cancellations of test_asyncio.py, the BEAM package's
// weida_amqp_waits_io_tests).

import (
	"context"
	"errors"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

func TestTheSendToAcceptedRunsUnchangedFromAGoroutineOfItsOwn(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.receivingPeer(1)
		c.readTransfer()
		c.settle(described(pACCEPTED))
		c.expectClose()
	})
	outcome := testkit.Async(func() (*Outcome, error) {
		conn, err := Connect(context.Background(), "127.0.0.1", p.port, &ConnectOptions{ContainerID: "test"})
		if err != nil {
			return nil, err
		}
		defer conn.Close()
		session, err := conn.Begin(context.Background(), nil)
		if err != nil {
			return nil, err
		}
		defer session.Close()
		sender, err := session.Attach(context.Background(), "orders", Sender, "/queues/orders", nil)
		if err != nil {
			return nil, err
		}
		defer sender.Close()
		o, err := sender.Send(context.Background(), &Message{Body: Data([]byte("an order"))})
		if err != nil {
			return nil, err
		}
		return o, conn.Shutdown(context.Background())
	})
	if o, err := testkit.Await(outcome); err != nil || o.Kind != Accepted || o.MayBeRedelivered {
		t.Errorf("%v %v", o, err)
	}
	p.ok(t)
}

func TestAReceiveThatTimesOutLosesNothingAndLeavesTheLinkUsable(t *testing.T) {
	send := make(chan struct{})
	p := startPeer(t, func(c *pconn) {
		c.sendingPeer()
		<-send
		c.sendTransfer(dataSection([]byte("after the deadline")), true)
		c.expectClose()
	})
	conn, _, receiver := attached(t, p, "invoices", Receiver, "/queues/invoices", nil)
	if err := receiver.GrantCredit(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := receiver.NextDelivery(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%v", err)
	}
	// The link is still usable afterwards, which is what tells a timeout
	// from a failure.
	if credit := must(receiver.Credit(t.Context()))(t); credit.LinkCredit != 1 {
		t.Errorf("%+v", credit)
	}
	close(send)
	if d := must(receiver.NextDelivery(t.Context()))(t); string(must(d.Sections())(t).Body.Bytes()) != "after the deadline" {
		t.Error(d)
	}
	done(t, p, conn)
}

func TestAnEndedContextTriesOnceAndDoesNotWait(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.sendingPeer()
		c.sendTransfer(dataSection([]byte("ready")), true)
		c.expectClose()
	})
	conn, _, receiver := attached(t, p, "invoices", Receiver, "/queues/invoices", nil)
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := receiver.NextDelivery(ended); !errors.Is(err, context.Canceled) {
		t.Errorf("nothing there: %v", err)
	}
	if err := receiver.GrantCredit(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	// Once it arrived, an ended context's one try takes it.
	d := must(receiver.NextDelivery(t.Context()))(t)
	if string(must(d.Sections())(t).Body.Bytes()) != "ready" {
		t.Error(d)
	}
	if _, err := receiver.Credit(ended); err != nil {
		t.Errorf("a read with nothing in flight: %v", err)
	}
	done(t, p, conn)
}

func TestAReceiveCanceledWhileWaitingLosesNoDelivery(t *testing.T) {
	canceled := make(chan struct{})
	p := startPeer(t, func(c *pconn) {
		c.sendingPeer()
		// Sent only after the first receive was canceled: the next receive
		// must still get it.
		<-canceled
		c.sendTransfer(dataSection([]byte("kept")), true)
		c.expectClose()
	})
	conn, _, receiver := attached(t, p, "invoices", Receiver, "/queues/invoices", nil)
	if err := receiver.GrantCredit(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	receive := testkit.Async(func() (*Delivery, error) { return receiver.NextDelivery(ctx) })
	testkit.UntilParked(t, "(*Link).NextDelivery", 1)
	cancel()
	if _, err := testkit.Await(receive); !errors.Is(err, context.Canceled) {
		t.Fatalf("%v", err)
	}
	close(canceled)
	if d := must(receiver.NextDelivery(t.Context()))(t); string(must(d.Sections())(t).Body.Bytes()) != "kept" {
		t.Error(d)
	}
	done(t, p, conn)
}

func TestAReceiverWaitingForAMessageDoesNotLockItsGrantAway(t *testing.T) {
	// A receiver that reads before it grants is fine: the take that found
	// nothing yields to GrantCredit.
	p := startPeer(t, func(c *pconn) {
		c.sendingPeer()
		c.sendTransfer(dataSection([]byte("granted")), true)
		c.expectClose()
	})
	conn, _, receiver := attached(t, p, "invoices", Receiver, "/queues/invoices", nil)
	receive := testkit.Async(func() (*Delivery, error) { return receiver.NextDelivery(context.Background()) })
	testkit.UntilParked(t, "(*Link).NextDelivery", 1)
	if err := receiver.GrantCredit(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	if d, err := testkit.Await(receive); err != nil || string(must(d.Sections())(t).Body.Bytes()) != "granted" {
		t.Errorf("%v %v", d, err)
	}
	done(t, p, conn)
}

func TestOneGoroutineReadsALinkWhileAnotherWaitsOnIt(t *testing.T) {
	send := make(chan struct{})
	p := startPeer(t, func(c *pconn) {
		c.sendingPeer()
		<-send
		c.sendTransfer(dataSection([]byte("late")), true)
		c.expectClose()
	})
	conn, _, receiver := attached(t, p, "invoices", Receiver, "/queues/invoices", nil)
	if err := receiver.GrantCredit(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	receive := testkit.Async(func() (*Delivery, error) { return receiver.NextDelivery(context.Background()) })
	testkit.UntilParked(t, "(*Link).NextDelivery", 1)
	for range 3 {
		if c := must(receiver.Credit(t.Context()))(t); c.LinkCredit != 1 {
			t.Error(c)
		}
		if s := must(receiver.State(t.Context()))(t); s.Kind != LinkAttached {
			t.Error(s)
		}
		if n := must(receiver.Negotiated(t.Context()))(t); n == nil {
			t.Error("no answer")
		}
	}
	close(send)
	if d, err := testkit.Await(receive); err != nil || string(must(d.Sections())(t).Body.Bytes()) != "late" {
		t.Errorf("%v %v", d, err)
	}
	done(t, p, conn)
}

func TestASettledWaitThatGivesUpLosesNothing(t *testing.T) {
	answer := make(chan struct{})
	p := startPeer(t, func(c *pconn) {
		c.receivingPeer(1)
		c.readTransfer()
		<-answer
		c.settle(described(pACCEPTED))
		c.expectClose()
	})
	conn, _, sender := attached(t, p, "orders", Sender, "/queues/orders", nil)
	sent := must(sender.SendNowait(t.Context(), &Message{Body: Data([]byte("x"))}))(t)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := sender.Settled(ctx, sent.DeliveryID); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%v", err)
	}
	close(answer)
	// The outcome stayed with the link for the next Settled of the
	// delivery.
	if o := must(sender.Settled(t.Context(), sent.DeliveryID))(t); o.Kind != Accepted {
		t.Error(o)
	}
	done(t, p, conn)
}

func TestASendWhoseWaitEndsOnTheWireCarriesItsDeliveryID(t *testing.T) {
	answer := make(chan struct{})
	p := startPeer(t, func(c *pconn) {
		c.receivingPeer(1)
		c.readTransfer()
		<-answer
		c.settle(described(pREJECTED))
		c.expectClose()
	})
	conn, _, sender := attached(t, p, "orders", Sender, "/queues/orders", nil)
	ctx, cancel := context.WithCancel(t.Context())
	send := testkit.Async(func() (*Outcome, error) { return sender.Send(ctx, &Message{Body: Data([]byte("x"))}) })
	testkit.UntilParked(t, "(*Link).Settled", 1)
	cancel()
	_, err := testkit.Await(send)
	var pending *OutcomeError
	if !errors.As(err, &pending) || !errors.Is(err, context.Canceled) || pending.DeliveryID != 0 {
		t.Fatalf("%v", err)
	}
	close(answer)
	if o := must(sender.Settled(t.Context(), pending.DeliveryID))(t); o.Kind != Rejected {
		t.Error(o)
	}
	done(t, p, conn)
}

func TestClosingASessionEndsItsPendingAttachWithClosed(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.answerBegin(400)
		c.must(pATTACH)
		c.expectClose()
	})
	conn, session := begun(t, p)
	attach := testkit.Async(func() (*Link, error) {
		return session.Attach(context.Background(), "orders", Sender, "/queues/orders", nil)
	})
	testkit.UntilParked(t, "(*Session).Attach", 1)
	session.Close()
	if _, err := testkit.Await(attach); !errors.Is(err, ErrClosed) {
		t.Errorf("%v", err)
	}
	done(t, p, conn)
}
