//go:build integration

package amqp

// The integration tier: what the C ABI builds with constructors and
// questions of their own, reached from this package's options, against
// the scripted peer: a dynamic source (source_new_dynamic) and the address
// the peer assigned, the anonymous target (target_anonymous) and a relay
// send carrying its To, the capabilities the peer's open offered
// (remote_open_offers), and why a closed connection refuses
// (state_refusal) (the BEAM package's weida_amqp_termini_io_tests).

import (
	"errors"
	"reflect"
	"testing"
)

// terminus is the fields of the source (5) or the target (6) of a
// client's attach.
func terminus(fields []any, i int) []any {
	d, ok := field(fields, i).(pdescribed)
	if !ok {
		return nil
	}
	list, _ := d.value.([]any)
	return list
}

func TestADynamicSourceAsksThePeerForANodeAndReadsBackItsAddress(t *testing.T) {
	asked := make(chan []any, 1)
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.answerBegin(400)
		// The node this peer made: its address, and dynamic set.
		source := described(pSOURCE, pstr("/temp/7"), puint(0), psym("link-detach"), puint(0), pbool(true))
		asked <- terminus(c.answerAttachWith(true, source, described(pTARGET, pnull())), 5)
		c.expectClose()
	})
	conn, session := begun(t, p)
	inbox := must(session.Attach(t.Context(), "inbox", Receiver, "", &AttachOptions{Dynamic: true}))(t)
	t.Cleanup(func() { inbox.Close() })
	// Part 3 section 3.5.3: a dynamic source has no address and asks for a
	// node; the address is the peer's to choose.
	if a := <-asked; field(a, 0) != nil || field(a, 4) != true {
		t.Errorf("%#v", a)
	}
	if n := must(inbox.Negotiated(t.Context()))(t); n.SourceAddress() != "/temp/7" {
		t.Errorf("%+v", n.RemoteSource)
	}
	if s := must(inbox.RemoteSource(t.Context()))(t); s.Address != "/temp/7" || !s.Dynamic || s.ExpiryPolicy != ExpireLinkDetach {
		t.Errorf("%+v", s)
	}
	done(t, p, conn)
}

func TestAnAnonymousSenderSendsEachMessageToItsOwnTo(t *testing.T) {
	asked := make(chan []any, 1)
	received := make(chan []byte, 1)
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.answerBegin(400)
		asked <- terminus(c.answerAttachWith(false, described(pSOURCE, pnull()), described(pTARGET, pnull())), 6)
		c.grantCredit(1)
		received <- c.readTransfer()
		c.settle(described(pACCEPTED))
		c.expectClose()
	})
	conn, session := begun(t, p)
	// No address: the anonymous target of Part 2 section 2.7.3, where each
	// transfer carries its To instead.
	relay := must(session.Attach(t.Context(), "relay", Sender, "", nil))(t)
	t.Cleanup(func() { relay.Close() })
	if a := <-asked; len(a) != 0 && field(a, 0) != nil {
		t.Errorf("an address: %#v", a)
	}
	if o := must(relay.Send(t.Context(), &Message{Body: Data([]byte("routed")), To: "/queues/a"}))(t); o.Kind != Accepted {
		t.Error(o)
	}
	read := must(DecodeMessage(<-received))(t)
	if *read.Properties.To != "/queues/a" || string(read.Body.Bytes()) != "routed" {
		t.Errorf("%+v", read.Properties)
	}
	done(t, p, conn)
}

func TestTheCapabilitiesThePeerOfferedAreReadBack(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.handshake("ANONYMOUS-RELAY", "x-opt-a")
		c.expectClose()
	})
	conn := connectTo(t, p, nil)
	remote := must(conn.Remote())(t)
	if !reflect.DeepEqual(remote.OfferedCapabilities, []string{"ANONYMOUS-RELAY", "x-opt-a"}) {
		t.Errorf("%v", remote.OfferedCapabilities)
	}
	if !remote.Offers("ANONYMOUS-RELAY") || remote.Offers("x-opt-b") {
		t.Error("what remote_open_offers answers")
	}
	done(t, p, conn)
}

func TestAConnectionThePeerClosedSaysWhyACallIsRefused(t *testing.T) {
	goAhead := make(chan struct{})
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		<-goAhead
		c.sendClose(perror("amqp:not-found", "no such vhost"))
		c.expect(pCLOSE)
	})
	conn := connectTo(t, p, nil)
	if state := must(conn.State())(t); !state.Usable || state.Refusal != nil {
		t.Errorf("%+v", state)
	}
	close(goAhead)
	state := must(conn.Closed(t.Context()))(t)
	var refusal *Error
	if !errors.As(state.Refusal, &refusal) || refusal.Kind != KindNotFound || refusal.Code != CodeConnectionClosed || refusal.Condition != "amqp:not-found" {
		t.Fatalf("%+v", state)
	}
	// The refusal is the failure a call on the connection gets.
	_, err := conn.Begin(t.Context(), nil)
	var failed *Error
	if !errors.As(err, &failed) || failed.Kind != refusal.Kind || failed.Code != refusal.Code || failed.Condition != refusal.Condition {
		t.Errorf("%v, the refusal %v", err, refusal)
	}
	conn.Close()
	p.ok(t)
}
