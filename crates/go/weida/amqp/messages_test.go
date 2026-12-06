//go:build integration

package amqp

// The integration tier: what a send puts on the wire and what a delivery
// makes of what arrives, against the scripted peer: the sections of a
// message written from Go read by the library's decoder, and the sections
// the peer wrote by hand read from Go, so a decoder that never saw the
// package's encoder reads them (the Python package's
// tests/integration/test_messages.py and the BEAM package's additions).

import (
	"bytes"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"
)

// receivingPeer is a peer that answers a sender, grants 2, hands each
// transfer's payload to the test and accepts it, until the client closes.
func receiving(t *testing.T) (*peer, <-chan []byte) {
	received := make(chan []byte, 2)
	p := startPeer(t, func(c *pconn) {
		c.receivingPeer(2)
		received <- c.readTransfer()
		c.settle(described(pACCEPTED))
		c.expectClose()
	})
	return p, received
}

func TestEveryFieldOfASendReachesTheWire(t *testing.T) {
	p, received := receiving(t)
	conn, _, sender := attached(t, p, "orders", Sender, "/queues/orders", nil)
	outcome := must(sender.Send(t.Context(), &Message{
		Body: Data([]byte("payload")), Durable: true, Priority: ptr(uint8(6)), Subject: "order", MessageID: "m-1",
		CorrelationID: uint64(5), ReplyTo: "/queues/replies", To: "/queues/orders",
		ContentType: "application/octet-stream", GroupID: "g", GroupSequence: ptr(uint32(1)),
		ApplicationProperties: Map{{"tenant", "a"}, {"retries", int64(2)}},
		MessageAnnotations:    Map{{"x-opt-route", "eu"}},
	}))(t)
	if outcome.Kind != Accepted {
		t.Error(outcome)
	}
	read := must(DecodeMessage(<-received))(t)
	done(t, p, conn)
	if string(read.Body.Bytes()) != "payload" || read.Header == nil || !read.Header.Durable || read.Header.Priority != 6 {
		t.Errorf("%+v %+v", read.Body, read.Header)
	}
	props := read.Properties
	if *props.Subject != "order" || props.MessageID != "m-1" || props.CorrelationID != uint64(5) || *props.ReplyTo != "/queues/replies" ||
		*props.To != "/queues/orders" || *props.GroupID != "g" || *props.GroupSequence != 1 || *props.ContentType != "application/octet-stream" {
		t.Errorf("%+v", props)
	}
	if !reflect.DeepEqual(read.ApplicationProperties, Map{{"tenant", "a"}, {"retries", int64(2)}}) {
		t.Errorf("%#v", read.ApplicationProperties)
	}
	if v, ok := read.MessageAnnotations.Get("x-opt-route"); !ok || v != "eu" {
		t.Errorf("%#v", read.MessageAnnotations)
	}
}

func TestAMessageBuiltOnceIsSentAsItIs(t *testing.T) {
	received := make(chan []byte, 2)
	p := startPeer(t, func(c *pconn) {
		c.receivingPeer(2)
		for range 2 {
			received <- c.readTransfer()
		}
		c.write(pframe(peerChannel, described(pDISPOSITION, pbool(true), puint(0), puint(1), pbool(true), described(pACCEPTED))))
		c.expectClose()
	})
	conn, _, sender := attached(t, p, "orders", Sender, "/queues/orders", nil)
	message := &Message{Body: Text("text"), Subject: "s"}
	first := must(sender.SendNowait(t.Context(), message))(t)
	second := must(sender.SendNowait(t.Context(), message))(t)
	for _, id := range []uint32{first.DeliveryID, second.DeliveryID} {
		if o := must(sender.Settled(t.Context(), id))(t); o.Kind != Accepted {
			t.Error(o)
		}
	}
	a, b := <-received, <-received
	done(t, p, conn)
	read := must(DecodeMessage(a))(t)
	if !bytes.Equal(a, b) || read.Body.Value != "text" || *read.Properties.Subject != "s" {
		t.Errorf("% x\n% x", a, b)
	}
}

func TestASendRefusedBeforeAnythingStartsLeavesTheLinkAsItWas(t *testing.T) {
	p, received := receiving(t)
	conn, _, sender := attached(t, p, "orders", Sender, "/queues/orders", nil)
	for _, m := range []*Message{{}, {Subject: "no body"}, nil, {Body: Data([]byte("x")), MessageID: 1.5}} {
		if _, err := sender.Send(t.Context(), m); !errors.Is(err, ErrInval) {
			t.Errorf("%v: %v", m, err)
		}
	}
	// An application property is a simple value (Part 3 section 3.2.5).
	if _, err := sender.Send(t.Context(), &Message{Body: Data([]byte("x")), ApplicationProperties: Map{{"k", []any{int64(1)}}}}); !errors.Is(err, ErrConfiguration) {
		t.Error(err)
	}
	// The refused sends left the link as it was.
	if o := must(sender.Send(t.Context(), &Message{Body: Data([]byte("fine"))}))(t); o.Kind != Accepted {
		t.Error(o)
	}
	if read := must(DecodeMessage(<-received))(t); string(read.Body.Bytes()) != "fine" {
		t.Error(read.Body)
	}
	done(t, p, conn)
}

func TestSendNowaitReturnsTheDeliveryAndSettledWaitsForItsOutcome(t *testing.T) {
	p, received := receiving(t)
	conn, _, sender := attached(t, p, "orders", Sender, "/queues/orders", nil)
	sent := must(sender.SendNowait(t.Context(), &Message{Body: Data([]byte("x"))}))(t)
	if sent.DeliveryID != 0 || sent.DeliveryTag == nil || sent.Frames != 1 || sent.Settled {
		t.Errorf("%+v", sent)
	}
	if outcome := must(sender.Settled(t.Context(), 0))(t); outcome.Kind != Accepted {
		t.Error(outcome)
	}
	if pending := must(sender.Unsettled(t.Context()))(t); len(pending) != 0 {
		t.Errorf("%+v", pending)
	}
	// A delivery this end no longer holds has no outcome to wait for.
	if _, err := sender.Settled(t.Context(), 0); !errors.Is(err, ErrConfiguration) {
		t.Error(err)
	}
	<-received
	done(t, p, conn)
}

func TestAnUnsettledDeliveryIsPendingUntilItsOutcomeIsTaken(t *testing.T) {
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
	pending := must(sender.Unsettled(t.Context()))(t)
	if len(pending) != 1 || pending[0].DeliveryID != sent.DeliveryID || !bytes.Equal(pending[0].DeliveryTag, sent.DeliveryTag) ||
		pending[0].SettledHere || pending[0].SettledThere || pending[0].Theirs != nil {
		t.Errorf("%+v", pending)
	}
	close(answer)
	if outcome := must(sender.Settled(t.Context(), sent.DeliveryID))(t); outcome.Kind != Accepted {
		t.Error(outcome)
	}
	done(t, p, conn)
}

func TestAnEncodedMessageIsSentAsItsOctets(t *testing.T) {
	p, received := receiving(t)
	conn, _, sender := attached(t, p, "orders", Sender, "/queues/orders", nil)
	octets := must(EncodeMessage(&Message{Body: Data([]byte("forwarded")), Subject: "as it was"}))(t)
	if o := must(sender.SendPayload(t.Context(), octets))(t); o.Kind != Accepted {
		t.Error(o)
	}
	if got := <-received; !bytes.Equal(got, octets) {
		t.Errorf("% x", got)
	}
	done(t, p, conn)
}

func TestASenderInSettledModeHasNoOutcomeToWaitFor(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.receivingPeer(1)
		c.readTransfer()
		c.expectClose()
	})
	// The peer answers mixed, under which a sender may settle on send;
	// asking for settled is what makes this send settle as it goes.
	conn, _, sender := attached(t, p, "orders", Sender, "/queues/orders", &AttachOptions{SndSettleMode: Settled})
	if outcome, err := sender.Send(t.Context(), &Message{Body: Data([]byte("fire and forget"))}); outcome != nil || err != nil {
		t.Errorf("%v %v", outcome, err)
	}
	done(t, p, conn)
}

func annotationsSection(code byte, symbol, value string) []byte {
	entries := cat(psym(symbol), pstr(value))
	return cat([]byte{0x00, 0x53, code, 0xC1, byte(len(entries) + 1), 2}, entries)
}

func TestTheSectionsAPeerWroteAreRead(t *testing.T) {
	properties := described(pPROPERTIES, pstr("id-7"), pnull(), pnull(), pstr("greeting"))
	entries := cat(pstr("tenant"), pstr("a"), pstr("retries"), puint(3))
	application := cat([]byte{0x00, 0x53, pAPPLICATION, 0xC1, byte(len(entries) + 1), 4}, entries)
	first, second := dataSection([]byte("first ")), dataSection([]byte("second"))
	payload := cat(described(pHEADER, pbool(true)), annotationsSection(pDELIVERYANN, "x-opt-hop", "one"),
		annotationsSection(pMESSAGEANN, "x-opt-msg", "two"), properties, application, first, second)
	p := startPeer(t, func(c *pconn) {
		c.sendingPeer()
		c.sendTransfer(payload, true)
		c.expectClose()
	})
	conn, _, receiver := attached(t, p, "invoices", Receiver, "/queues/invoices", nil)
	if err := receiver.GrantCredit(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	d := must(receiver.NextDelivery(t.Context()))(t)
	if !bytes.Equal(d.Payload, payload) || string(d.Tag) != "t-0" || !d.Settled || d.MessageFormat != 0 || d.Handle != 0 {
		t.Errorf("%v", d)
	}
	s := must(d.Sections())(t)
	if string(s.Body.Bytes()) != "first second" || !reflect.DeepEqual(s.Body.Data, [][]byte{[]byte("first "), []byte("second")}) {
		t.Errorf("data sections are joined, and kept: %q", s.Body.Data)
	}
	if s.Header == nil || !s.Header.Durable || s.Header.Priority != 4 {
		t.Errorf("%+v", s.Header)
	}
	if !reflect.DeepEqual(s.Properties, &Properties{MessageID: "id-7", Subject: ptr("greeting")}) {
		t.Errorf("%+v", s.Properties)
	}
	if !reflect.DeepEqual(s.ApplicationProperties, Map{{"tenant", "a"}, {"retries", uint32(3)}}) {
		t.Errorf("%#v", s.ApplicationProperties)
	}
	if !reflect.DeepEqual(s.DeliveryAnnotations, Map{{Symbol("x-opt-hop"), "one"}}) || !reflect.DeepEqual(s.MessageAnnotations, Map{{Symbol("x-opt-msg"), "two"}}) || s.Footer != nil {
		t.Errorf("%#v %#v %#v", s.DeliveryAnnotations, s.MessageAnnotations, s.Footer)
	}
	// The bare message: the properties, the application properties and the
	// body, exactly as they arrived.
	if !bytes.Equal(s.BareMessage, cat(properties, application, first, second)) {
		t.Errorf("% x", s.BareMessage)
	}
	done(t, p, conn)
}

func TestSequenceSectionsAPeerWroteAreReadEach(t *testing.T) {
	// Two amqp-sequence sections: [1, "x"] and [].
	payload := []byte{0, 0x53, pAMQPSEQUENCE, 0xC0, 6, 2, 0x52, 1, 0xA1, 1, 'x', 0, 0x53, pAMQPSEQUENCE, 0x45}
	p := startPeer(t, func(c *pconn) {
		c.sendingPeer()
		c.sendTransfer(payload, true)
		c.expectClose()
	})
	conn, _, receiver := attached(t, p, "invoices", Receiver, "/queues/invoices", nil)
	if err := receiver.GrantCredit(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	s := must(must(receiver.NextDelivery(t.Context()))(t).Sections())(t)
	if s.Body.Kind != BodySequence || !reflect.DeepEqual(s.Body.Sequence, [][]any{{uint32(1), "x"}, {}}) {
		t.Errorf("%#v", s.Body)
	}
	done(t, p, conn)
}

func TestDataAndSequenceSectionsASendWritesReachTheWire(t *testing.T) {
	for _, body := range []Body{
		Data([]byte("a"), []byte("bc")),
		Sequence([]any{int64(1), "x"}, []any{true}),
		Value(Map{{"k", []any{UUID{1}, Char('c'), time.UnixMilli(5).UTC()}}}),
	} {
		p, received := receiving(t)
		conn, _, sender := attached(t, p, "orders", Sender, "/queues/orders", nil)
		if o := must(sender.Send(t.Context(), &Message{Body: body}))(t); o.Kind != Accepted {
			t.Error(o)
		}
		if read := must(DecodeMessage(<-received))(t); !reflect.DeepEqual(read.Body, body) {
			t.Errorf("%#v came back %#v", body, read.Body)
		}
		done(t, p, conn)
	}
}

func TestAMessageThatDoesNotDecodeIsADecodeFailureAndStaysSettleable(t *testing.T) {
	disposition := make(chan []any, 1)
	p := startPeer(t, func(c *pconn) {
		c.sendingPeer()
		// A data section cut short.
		c.sendTransfer([]byte{0, 0x53, pDATA, 0xA0, 0xFF}, false)
		disposition <- c.expect(pDISPOSITION)
		c.expectClose()
	})
	conn, _, receiver := attached(t, p, "invoices", Receiver, "/queues/invoices", nil)
	if err := receiver.GrantCredit(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	d := must(receiver.NextDelivery(t.Context()))(t)
	for range 2 {
		if _, err := d.Sections(); !errors.Is(err, ErrDecode) || !errors.Is(err, KindDecode) {
			t.Errorf("%v", err)
		}
	}
	if err := receiver.Reject(t.Context(), d.ID, "amqp:decode-error", ""); err != nil {
		t.Fatal(err)
	}
	if state := field(<-disposition, 4).(pdescribed); state.code != uint64(pREJECTED) {
		t.Errorf("%#v", state)
	}
	done(t, p, conn)
}

func TestTheConnectionReportsWhatThePeerOpenedWith(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.expectClose()
	})
	conn := connectTo(t, p, nil)
	remote := must(conn.Remote())(t)
	want := &RemoteOpen{ContainerID: "scripted-peer", MaxFrameSize: 65536, ChannelMax: 15, OfferedCapabilities: []string{},
		DesiredCapabilities: []string{}, OutgoingFrameSize: 65536}
	if !reflect.DeepEqual(remote, want) {
		t.Errorf("%+v", remote)
	}
	if state := must(conn.State())(t); state.Kind != ConnectionOpen || !state.Usable || state.Refusal != nil || conn.String() != "Connection(open)" {
		t.Errorf("%+v", state)
	}
	if err := conn.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := conn.Shutdown(t.Context()); err != nil {
		t.Errorf("a second Shutdown: %v", err)
	}
	if state := must(conn.Closed(t.Context()))(t); state.String() != "closed" {
		t.Error(state)
	}
	if state := must(conn.State())(t); state.Kind != ConnectionClosed || state.Usable {
		t.Errorf("%+v", state)
	}
	p.ok(t)
}

func TestTheConnectionReadsBackTheOptionsItWasMadeWith(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.expectClose()
	})
	conn := connectTo(t, p, &ConnectOptions{
		Hostname: "broker.example", MaxFrameSize: 4096, ChannelMax: ptr(uint16(7)), IdleTimeOut: 30 * time.Second,
		OfferedCapabilities: []string{"a"}, DesiredCapabilities: []string{"b"}, HandshakeTimeout: 5 * time.Second,
		CloseBudget: 2 * time.Second, WriteTimeout: 3 * time.Second, MaxResolvedAddresses: 2,
	})
	got := must(conn.Options())(t)
	want := &ConnectionSettings{
		ContainerID: "test", Hostname: ptr("broker.example"), MaxFrameSize: 4096, ChannelMax: 7, MaxSessions: 8,
		IdleTimeOut: ptr(30 * time.Second), AdvertisedIdleTimeOut: ptr(15 * time.Second), OfferedCapabilities: []string{"a"},
		DesiredCapabilities: []string{"b"}, HandshakeTimeout: 5 * time.Second, CloseBudget: 2 * time.Second,
		WriteTimeout: 3 * time.Second, MaxResolvedAddresses: 2,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%+v\nwant %+v", got, want)
	}
	done(t, p, conn)
}

func TestTheOptionsOfABeginReachTheWire(t *testing.T) {
	begin := make(chan []any, 1)
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		begin <- c.expect(pBEGIN)
		c.write(pframe(peerChannel, described(pBEGIN, pushort(0), puint(0), puint(400), puint(400), puint(255))))
		c.expectClose()
	})
	conn := connectTo(t, p, nil)
	if _, err := conn.Begin(t.Context(), &SessionOptions{IncomingWindow: ptr(uint32(7)), OutgoingWindow: ptr(uint32(9)),
		HandleMax: ptr(uint32(3)), OfferedCapabilities: []string{"o"}}); err != nil {
		t.Fatal(err)
	}
	fields := <-begin
	done(t, p, conn)
	// remote-channel, next-outgoing-id, incoming-window, outgoing-window,
	// handle-max, offered-capabilities
	if field(fields, 2) != uint64(7) || field(fields, 3) != uint64(9) || field(fields, 4) != uint64(3) {
		t.Errorf("%#v", fields)
	}
	if offered := field(fields, 5); !reflect.DeepEqual(offered, psymbol("o")) && !reflect.DeepEqual(offered, []any{psymbol("o")}) {
		t.Errorf("%#v", offered)
	}
}

func TestTheOptionsOfAnAttachReachTheWire(t *testing.T) {
	attach := make(chan []any, 1)
	p := startPeer(t, func(c *pconn) {
		c.handshake()
		c.answerBegin(400)
		attach <- c.answerAttach(false)
		c.expectClose()
	})
	_, session := begun(t, p)
	link := must(session.Attach(t.Context(), "orders", Sender, "/queues/orders", &AttachOptions{
		SndSettleMode: Unsettled, RcvSettleMode: Second, MaxMessageSize: 1024, InitialDeliveryCount: 5,
		Source: &Source{Address: "back", Durable: DurableConfiguration}, DesiredCapabilities: []string{"d"},
	}))(t)
	t.Cleanup(func() { link.Close() })
	fields := <-attach
	done(t, p, session.Connection())
	// name, handle, role, snd-settle-mode, rcv-settle-mode, source, target,
	// unsettled, incomplete-unsettled, initial-delivery-count,
	// max-message-size, offered-, desired-capabilities
	source := field(fields, 5).(pdescribed).value.([]any)
	target := field(fields, 6).(pdescribed).value.([]any)
	if field(fields, 0) != "orders" || field(fields, 2) != false || field(fields, 3) != uint64(0) || field(fields, 4) != uint64(1) ||
		field(source, 0) != "back" || field(source, 1) != uint64(1) || field(target, 0) != "/queues/orders" ||
		field(fields, 9) != uint64(5) || field(fields, 10) != uint64(1024) {
		t.Errorf("%#v", fields)
	}
	if desired := field(fields, 12); !reflect.DeepEqual(desired, psymbol("d")) && !slices.Equal(asAnys(desired), []any{psymbol("d")}) {
		t.Errorf("%#v", desired)
	}
}

func asAnys(v any) []any {
	a, _ := v.([]any)
	return a
}
