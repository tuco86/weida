package amqp

// The unit tier: the values that cross the boundary, built and read back
// through the library in this process: a message encoded and decoded, a
// terminus encoded and decoded, an outcome made and read (the Python
// package's tests/unit/test_values.py and BEAM's additions). No socket: the
// library's builders are the ones a send uses, and a message's octets are
// what a delivery's payload is.

import (
	"bytes"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func sectionsOf(t *testing.T, m *Message) *Sections {
	t.Helper()
	return must(DecodeMessage(must(EncodeMessage(m))(t)))(t)
}

func ptr[T any](v T) *T { return &v }

func TestBytesAreOneDataSection(t *testing.T) {
	read := sectionsOf(t, &Message{Body: Data([]byte("an order"))})
	if read.Body.Kind != BodyData || !bytes.Equal(read.Body.Bytes(), []byte("an order")) || len(read.Body.Data) != 1 {
		t.Errorf("%+v", read.Body)
	}
	if read.Header != nil || read.Properties != nil || read.ApplicationProperties != nil || read.Footer != nil {
		t.Errorf("sections that were not sent: %+v", read)
	}
}

func TestATextBodyIsAnAmqpValueString(t *testing.T) {
	if read := sectionsOf(t, &Message{Body: Text("an order")}); read.Body.Kind != BodyValue || read.Body.Value != "an order" {
		t.Errorf("%+v", read.Body)
	}
}

func TestAValueBodyIsAnyValue(t *testing.T) {
	value := Map{{"a", []any{int64(1), 2.5, nil}}, {"b", []byte("x")}}
	if read := sectionsOf(t, &Message{Body: Value(value)}); !reflect.DeepEqual(read.Body.Value, value) {
		t.Errorf("%#v", read.Body.Value)
	}
}

func TestDataSectionsKeepTheirBoundaries(t *testing.T) {
	read := sectionsOf(t, &Message{Body: Data([]byte("a"), []byte("bc"), nil)})
	if !reflect.DeepEqual(read.Body.Data, [][]byte{[]byte("a"), []byte("bc"), {}}) || string(read.Body.Bytes()) != "abc" {
		t.Errorf("%q", read.Body.Data)
	}
}

func TestSequenceSectionsAreListsEachKept(t *testing.T) {
	read := sectionsOf(t, &Message{Body: Sequence([]any{int64(1), "x"}, []any{true}, nil)})
	want := [][]any{{int64(1), "x"}, {true}, {}}
	if read.Body.Kind != BodySequence || !reflect.DeepEqual(read.Body.Sequence, want) {
		t.Errorf("%#v", read.Body)
	}
}

func TestAMessageNeedsOneBody(t *testing.T) {
	for _, m := range []*Message{{}, {Body: Data()}, {Body: Sequence()}, nil} {
		if _, err := EncodeMessage(m); !errors.Is(err, ErrInval) {
			t.Errorf("%v: %v", m, err)
		}
	}
	if _, err := EncodeMessage(&Message{}); !strings.Contains(err.Error(), "needs a body") {
		t.Errorf("%v", err)
	}
}

func TestDurableIsAHeaderAndTheDefaultsSendNone(t *testing.T) {
	header := sectionsOf(t, &Message{Body: Data([]byte("x")), Durable: true}).Header
	if header == nil || !header.Durable || header.Priority != 4 || header.TTL != nil {
		t.Errorf("%+v: priority 4 is the specification's default", header)
	}
	if h := sectionsOf(t, &Message{Body: Data([]byte("x"))}).Header; h != nil {
		t.Errorf("a header for the defaults: %+v", h)
	}
}

func TestEveryHeaderField(t *testing.T) {
	m := &Message{Body: Data([]byte("x")), Priority: ptr(uint8(7)), TTL: ptr(1500 * time.Millisecond),
		FirstAcquirer: ptr(true), DeliveryCount: ptr(uint32(2))}
	want := &Header{Durable: false, Priority: 7, TTL: ptr(1500 * time.Millisecond), FirstAcquirer: true, DeliveryCount: 2}
	if got := sectionsOf(t, m).Header; !reflect.DeepEqual(got, want) {
		t.Errorf("%+v", got)
	}
}

func TestEveryProperty(t *testing.T) {
	m := &Message{
		Body: Data([]byte("x")), MessageID: "m-1", CorrelationID: uint64(7), UserID: []byte("guest"),
		To: "/queues/in", Subject: "order", ReplyTo: "/queues/out", ContentType: "text/plain",
		ContentEncoding: "gzip", GroupID: "g", ReplyToGroupID: "rg", GroupSequence: ptr(uint32(3)),
		AbsoluteExpiryTime: time.UnixMilli(2000), CreationTime: time.UnixMilli(1000),
	}
	want := &Properties{
		MessageID: "m-1", CorrelationID: uint64(7), UserID: []byte("guest"), To: ptr("/queues/in"),
		Subject: ptr("order"), ReplyTo: ptr("/queues/out"), ContentType: ptr("text/plain"),
		ContentEncoding: ptr("gzip"), GroupID: ptr("g"), ReplyToGroupID: ptr("rg"), GroupSequence: ptr(uint32(3)),
		AbsoluteExpiryTime: ptr(time.UnixMilli(2000).UTC()), CreationTime: ptr(time.UnixMilli(1000).UTC()),
	}
	if got := sectionsOf(t, m).Properties; !reflect.DeepEqual(got, want) {
		t.Errorf("%+v", got)
	}
}

func TestAnIdentifierIsOneOfFourTypes(t *testing.T) {
	id := UUID{15: 0x34, 14: 0x12}
	for _, c := range []struct{ given, read any }{
		{"s", "s"}, {uint64(5), uint64(5)}, {5, uint64(5)}, {uint8(5), uint64(5)}, {[]byte("b"), []byte("b")}, {id, id},
	} {
		got := sectionsOf(t, &Message{Body: Data([]byte{}), MessageID: c.given}).Properties
		if got == nil || !reflect.DeepEqual(got.MessageID, c.read) {
			t.Errorf("%#v read back as %+v", c.given, got)
		}
	}
	for _, bad := range []any{1.5, true, -1} {
		if _, err := EncodeMessage(&Message{Body: Data([]byte{}), CorrelationID: bad}); !errors.Is(err, ErrInval) {
			t.Errorf("%#v: %v", bad, err)
		}
	}
}

func TestATimeIsMillisecondsSinceTheEpoch(t *testing.T) {
	moment := time.Date(2026, 1, 2, 3, 4, 5, 678_900_000, time.FixedZone("x", 3600))
	got := sectionsOf(t, &Message{Body: Data([]byte{}), CreationTime: moment}).Properties.CreationTime
	if got == nil || got.UnixMilli() != moment.UnixMilli() || got.Location() != time.UTC {
		t.Errorf("%v", got)
	}
}

func TestApplicationPropertiesKeepTheirOrderAndTypes(t *testing.T) {
	properties := Map{
		{"none", nil}, {"flag", true}, {"count", int64(-3)}, {"big", uint64(1<<64 - 1)}, {"ratio", 0.5},
		{"text", "t"}, {"sym", Symbol("s")}, {"bytes", []byte("b")}, {"id", UUID{9}}, {"small", int32(-1)},
		{"time", time.UnixMilli(5).UTC()},
	}
	read := sectionsOf(t, &Message{Body: Data([]byte{}), ApplicationProperties: properties}).ApplicationProperties
	if !reflect.DeepEqual(read, properties) {
		t.Errorf("%#v", read)
	}
}

func TestAPropertyTheSectionCannotHoldIsRefused(t *testing.T) {
	// Part 3 section 3.2.5: simple values only.
	if _, err := EncodeMessage(&Message{Body: Data([]byte{}), ApplicationProperties: Map{{"k", []any{int64(1)}}}}); !errors.Is(err, ErrConfiguration) {
		t.Errorf("a list: %v", err)
	}
	if _, err := EncodeMessage(&Message{Body: Data([]byte{}), ApplicationProperties: Map{{int64(1), int64(1)}}}); !errors.Is(err, ErrInval) {
		t.Errorf("a key that is no string: %v", err)
	}
}

func TestAnnotationsAndTheFooterAreMapsWithSymbolKeys(t *testing.T) {
	read := sectionsOf(t, &Message{
		Body:                Data([]byte{}),
		MessageAnnotations:  Map{{"x-opt-a", int64(1)}},
		DeliveryAnnotations: Map{{"x-opt-b", "two"}},
		Footer:              MapOf(map[string][]byte{"x-opt-c": []byte("sig")}),
	})
	for _, c := range []struct {
		m     Map
		key   string
		value any
	}{
		{read.MessageAnnotations, "x-opt-a", int64(1)},
		{read.DeliveryAnnotations, "x-opt-b", "two"},
		{read.Footer, "x-opt-c", []byte("sig")},
	} {
		if v, ok := c.m.Get(c.key); !ok || !reflect.DeepEqual(v, c.value) {
			t.Errorf("%s: %#v", c.key, c.m)
		}
		if _, ok := c.m[0].Key.(Symbol); !ok {
			t.Errorf("%s is a %T key", c.key, c.m[0].Key)
		}
	}
}

func TestASectionThatIsNotAMapIsRefusedByTheLibrary(t *testing.T) {
	// A Map is a map; a value that is no map cannot be one of these
	// sections, so the type keeps Python's refusal; a key the library
	// cannot hold is still its refusal.
	if _, err := EncodeMessage(&Message{Body: Data([]byte{}), Footer: Map{{"k", make(chan int)}}}); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "Footer") {
		t.Errorf("%v", err)
	}
}

func TestTheBareMessageIsTheOctetsAfterTheDeliveryAnnotations(t *testing.T) {
	m := &Message{Body: Data([]byte("x")), Durable: true, DeliveryAnnotations: Map{{"x-opt-hop", int64(1)}},
		Subject: "s", ApplicationProperties: Map{{"k", "v"}}, Footer: Map{{"x-opt-sig", "f"}}}
	octets := must(EncodeMessage(m))(t)
	read := must(DecodeMessage(octets))(t)
	bare := must(EncodeMessage(&Message{Body: Data([]byte("x")), Subject: "s", ApplicationProperties: Map{{"k", "v"}}}))(t)
	if !bytes.Equal(read.BareMessage, bare) || read.Length != len(octets) {
		t.Errorf("bare % x, want % x; length %d of %d", read.BareMessage, bare, read.Length, len(octets))
	}
}

func TestOctetsThatAreNotAMessageAreADecodeFailure(t *testing.T) {
	for _, bad := range [][]byte{[]byte("\x00\x53\x75\xa0\xff"), []byte("not amqp")} {
		if _, err := DecodeMessage(bad); !errors.Is(err, ErrDecode) {
			t.Errorf("% x: %v", bad, err)
		}
	}
}

func TestADeliveryDecodesItsSectionsOnceAndKeepsThem(t *testing.T) {
	d := &Delivery{Payload: must(EncodeMessage(&Message{Body: Data([]byte("once")), Subject: "s"}))(t)}
	first := must(d.Sections())(t)
	if second := must(d.Sections())(t); first != second || string(first.Body.Bytes()) != "once" {
		t.Errorf("%p %p", first, second)
	}
	broken := &Delivery{Payload: []byte("\x00\x53\x75\xa0\xff")}
	for range 2 {
		if _, err := broken.Sections(); !errors.Is(err, ErrDecode) {
			t.Errorf("%v", err)
		}
	}
}

func roundTripSource(t *testing.T, s *Source) *Source {
	t.Helper()
	return must(DecodeSource(must(EncodeSource(s))(t)))(t)
}

func roundTripTarget(t *testing.T, target *Target) *Target {
	t.Helper()
	return must(DecodeTarget(must(EncodeTarget(target))(t)))(t)
}

func TestASourceWithEverythingSet(t *testing.T) {
	selector := Described{Symbol("apache.org:selector-filter:string"), "color = 'red'"}
	source := &Source{
		Address: "/queues/in", Durable: DurableUnsettledState, ExpiryPolicy: ExpireNever, Timeout: time.Minute,
		DistributionMode: Copy, Filter: Map{{"selector", selector}},
		DefaultOutcome: Described{Symbol("amqp:released:list"), []any{}},
		Outcomes:       []string{"amqp:accepted:list", "amqp:released:list"}, Capabilities: []string{"queue"},
		DynamicNodeProperties: Map{{"lifetime-policy", int64(1)}},
	}
	back := roundTripSource(t, source)
	want := *source
	want.Filter = Map{{Symbol("selector"), selector}}
	want.DynamicNodeProperties = Map{{Symbol("lifetime-policy"), int64(1)}}
	if !reflect.DeepEqual(back, &want) {
		t.Errorf("%+v", back)
	}
}

func TestADynamicTarget(t *testing.T) {
	back := roundTripTarget(t, &Target{Dynamic: true, DynamicNodeProperties: Map{{"lifetime-policy", int64(1)}}, Capabilities: []string{"temporary-queue"}})
	if !back.Dynamic || back.Address != "" || !slices.Equal(back.Capabilities, []string{"temporary-queue"}) {
		t.Errorf("%+v", back)
	}
	if v, ok := back.DynamicNodeProperties.Get("lifetime-policy"); !ok || v != int64(1) {
		t.Errorf("%#v", back.DynamicNodeProperties)
	}
}

func TestWhatIsNotSetReadsAsTheLibrarysDefault(t *testing.T) {
	back := roundTripSource(t, &Source{Address: "q"})
	if back.Durable != DurableNone || back.ExpiryPolicy != ExpireSessionEnd || back.DistributionMode != 0 || back.Filter != nil || back.Timeout != 0 {
		t.Errorf("%+v", back)
	}
	if target := roundTripTarget(t, &Target{}); target.Address != "" || target.Durable != DurableNone {
		t.Errorf("the anonymous target: %+v", target)
	}
}

func TestANameOutsideTheSetIsRefusedWithTheNames(t *testing.T) {
	for what, err := range map[string]error{
		"durable":      func() error { _, err := EncodeSource(&Source{Address: "q", Durable: 9}); return err }(),
		"expiry":       func() error { _, err := EncodeTarget(&Target{Address: "q", ExpiryPolicy: 9}); return err }(),
		"distribution": func() error { _, err := EncodeSource(&Source{Address: "q", DistributionMode: 9}); return err }(),
		"parse":        func() error { _, err := ParseDurability("forever"); return err }(),
		"parse expiry": func() error { _, err := ParseExpiryPolicy("whenever"); return err }(),
		"parse mode":   func() error { _, err := ParseDistributionMode("split"); return err }(),
	} {
		if !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "the names are") {
			t.Errorf("%s: %v", what, err)
		}
	}
	for name, want := range map[string]any{"configuration": DurableConfiguration, "connection-close": ExpireConnectionClose, "move": Move} {
		var got any
		switch name {
		case "configuration":
			got = must(ParseDurability(name))(t)
		case "connection-close":
			got = must(ParseExpiryPolicy(name))(t)
		default:
			got = must(ParseDistributionMode(name))(t)
		}
		if got != want || got.(interface{ String() string }).String() != name {
			t.Errorf("%s: %v", name, got)
		}
	}
}

func TestATerminusTimeoutIsWholeSeconds(t *testing.T) {
	if back := roundTripSource(t, &Source{Address: "q", Timeout: 1600 * time.Millisecond}); back.Timeout != 2*time.Second {
		t.Errorf("%v", back.Timeout)
	}
	if _, err := EncodeSource(&Source{Timeout: -time.Second}); !errors.Is(err, ErrInval) {
		t.Errorf("%v", err)
	}
}

func outcomeOf(t *testing.T, d Disposition) *Outcome {
	t.Helper()
	return must(d.Read())(t)
}

func TestTheFourOutcomesAnswerTheirTwoQuestions(t *testing.T) {
	for _, c := range []struct {
		kind               OutcomeKind
		redelivered, count bool
		name               string
	}{
		{Accepted, false, false, "accepted"}, {Rejected, false, true, "rejected"},
		{Released, true, false, "released"}, {Modified, true, false, "modified"},
	} {
		o := outcomeOf(t, Disposition{Outcome: c.kind})
		if o.Kind != c.kind || o.MayBeRedelivered != c.redelivered || o.IncrementsDeliveryCount != c.count || o.String() != c.name {
			t.Errorf("%s: %+v", c.name, o)
		}
		if parsed := must(ParseOutcomeKind(c.name))(t); parsed != c.kind {
			t.Errorf("ParseOutcomeKind(%s) = %v", c.name, parsed)
		}
	}
}

func TestARejectionCarriesItsReason(t *testing.T) {
	o := outcomeOf(t, Disposition{Outcome: Rejected, Condition: "amqp:not-allowed", Description: "no"})
	if o.Error == nil || o.Error.Name != "amqp:not-allowed" || o.Error.Description == nil || *o.Error.Description != "no" || o.Error.String() != "amqp:not-allowed: no" {
		t.Errorf("%+v", o.Error)
	}
	if o := outcomeOf(t, Disposition{Outcome: Rejected, Condition: "amqp:not-allowed"}); o.Error == nil || o.Error.Description != nil {
		t.Errorf("%+v", o.Error)
	}
	if o := outcomeOf(t, Disposition{Outcome: Rejected}); o.Error != nil {
		t.Errorf("%+v", o.Error)
	}
}

func TestAModificationsFlagsAreTriState(t *testing.T) {
	unset := outcomeOf(t, Disposition{Outcome: Modified})
	if unset.DeliveryFailed != nil || unset.UndeliverableHere != nil {
		t.Errorf("%+v", unset)
	}
	flagged := outcomeOf(t, Disposition{Outcome: Modified, DeliveryFailed: ptr(true), UndeliverableHere: ptr(false)})
	if flagged.DeliveryFailed == nil || !*flagged.DeliveryFailed || flagged.UndeliverableHere == nil || *flagged.UndeliverableHere {
		t.Errorf("%+v", flagged)
	}
	if !flagged.IncrementsDeliveryCount {
		t.Error("a failed delivery counts against a redelivery limit")
	}
}

func TestAModificationCarriesAnnotations(t *testing.T) {
	o := outcomeOf(t, Disposition{Outcome: Modified, MessageAnnotations: Map{{"x-opt", int64(1)}}})
	if v, ok := o.MessageAnnotations.Get("x-opt"); !ok || v != int64(1) {
		t.Errorf("%#v", o.MessageAnnotations)
	}
}

func TestReceivedIsNotAnOutcome(t *testing.T) {
	for _, err := range []error{
		func() error { _, err := (&Disposition{Outcome: Received}).Read(); return err }(),
		func() error { _, err := ParseOutcomeKind("received"); return err }(),
	} {
		if !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "non-terminal") {
			t.Errorf("%v", err)
		}
	}
}

func TestAMisspelledNameIsRefusedNotDefaulted(t *testing.T) {
	for _, err := range []error{
		func() error { _, err := ParseOutcomeKind("acccepted"); return err }(),
		func() error { _, err := (&Disposition{}).Read(); return err }(),
	} {
		if !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "accepted, rejected, released, modified") {
			t.Errorf("%v", err)
		}
	}
}

func TestTheTLSTermsAreTheLibrarys(t *testing.T) {
	s := must((&ConnectOptions{TLS: &TLS{InsecureSkipVerify: true, ServerName: "example.org"}}).Validate())(t)
	if !s.HasTLS || s.TLSMode != TLSModeDirect {
		t.Errorf("%+v: TLS terms alone are direct (amqps)", s)
	}
	if _, err := (&ConnectOptions{TLS: &TLS{InsecureSkipVerify: true, CertificatePEM: []byte("x")}}).Validate(); !errors.Is(err, ErrInval) {
		t.Errorf("half an identity: %v", err)
	}
}
