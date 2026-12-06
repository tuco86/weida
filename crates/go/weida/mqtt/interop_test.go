//go:build integration

package mqtt

// The integration tier against a real broker: rumqttd 0.20.0 on
// 127.0.0.1:21884, the listener of
// crates/mqtt/weida-mqtt/tests/interop/rumqttd.toml, this client on both
// sides of it (the Python package's tests/integration/test_interop.py and
// test_sync.py, and the JVM package's additions). Each test skips, naming
// the command that starts one, where nothing answers. Every message a test
// must receive is published at QoS 1: rumqttd 0.20.0 can drop a QoS 0 one
// when concurrent runs share it.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

const brokerAddress = "127.0.0.1:21884"

// brokerUp probes the broker's port once.
var brokerUp = sync.OnceValue(func() bool {
	conn, err := net.DialTimeout("tcp", brokerAddress, 300*time.Millisecond)
	if err != nil {
		return false
	}
	conn.Close()
	return true
})

// broker is the broker's address, or a skip naming the command that starts
// one.
func broker(t *testing.T) string {
	t.Helper()
	if !brokerUp() {
		t.Skip("no MQTT broker on " + brokerAddress + ". Start one with:\n" +
			"  cargo +1.99.1 install rumqttd --version 0.20.0\n" +
			"  rumqttd -c crates/mqtt/weida-mqtt/tests/interop/rumqttd.toml -q")
	}
	return brokerAddress
}

var ids atomic.Int64

// clientID is a Client Identifier no other run has used: sessions outlive
// a run by design, and a second run of a session test would otherwise start
// against the state the first one left.
func clientID() string {
	return fmt.Sprintf("w3go-%x-%d", time.Now().UnixNano(), ids.Add(1))
}

// newContext is a context the test closes at its end.
func newContext(t *testing.T, threads int) *Context {
	t.Helper()
	c := must(NewContext(threads))(t)
	t.Cleanup(func() { c.Close() })
	return c
}

// connected connects to the broker as id; the test's end closes both
// handles.
func connected(t *testing.T, c *Context, id string) (*Client, *Events) {
	t.Helper()
	client, events, err := c.Connect(t.Context(), broker(t), &ConnectOptions{ClientID: id, KeepAlive: 30 * time.Second}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		client.Close()
		events.Close()
	})
	return client, events
}

func disconnect(t *testing.T, clients ...*Client) {
	t.Helper()
	for _, c := range clients {
		if err := c.Disconnect(t.Context()); err != nil {
			t.Error(err)
		}
	}
}

func TestAQoS2PublishIsAwaitedToItsPubcomp(t *testing.T) {
	// The acceptance: Complete means the PUBCOMP arrived, the fourth packet
	// of the handshake. A client that returned on the write would say Sent
	// and one that returned on the PUBREC Acknowledged, so the three levels
	// side by side are distinguishable.
	id := clientID()
	client, _ := connected(t, newContext(t, 1), id)
	ctx := t.Context()
	done := must(client.Publish(ctx, &Message{Topic: "w3go/" + id + "/two", Payload: []byte("exactly once"), QoS: ExactlyOnce}))(t)
	if done.Kind != Complete || !done.Accepted() || (done.ReasonCode != 0x00 && done.ReasonCode != 0x92) {
		t.Errorf("QoS 2: %v", done)
	}
	zero := must(client.Publish(ctx, &Message{Topic: "w3go/" + id + "/zero", Payload: []byte("at most once")}))(t)
	if zero.Kind != Sent || zero.ReasonCode != -1 {
		t.Errorf("QoS 0 has no acknowledgement at all: %v", zero)
	}
	one := must(client.Publish(ctx, &Message{Topic: "w3go/" + id + "/one", Payload: []byte("at least once"), QoS: AtLeastOnce}))(t)
	if one.Kind != Acknowledged || one.ReasonCode < 0 {
		t.Errorf("QoS 1: %v", one)
	}
	disconnect(t, client)
}

func TestTheWholeRoundTripFromGo(t *testing.T) {
	// Subscribe, publish, receive: this client on both sides of the broker.
	id := clientID()
	c := newContext(t, 1)
	topic := "w3go/" + id + "/room/12"
	subscriber, events := connected(t, c, id+"-sub")
	granted := must(subscriber.Subscribe(t.Context(), Subscription{Filter: "w3go/" + id + "/room/+", QoS: ExactlyOnce}))(t)
	if !slices.Equal(granted, []byte{2}) {
		t.Errorf("one code per filter, and 2 granted: %v", granted)
	}
	publisher, _ := connected(t, c, id+"-pub")
	must(publisher.Publish(t.Context(), &Message{
		Topic:           topic,
		Payload:         []byte("21.5"),
		QoS:             AtLeastOnce,
		ContentType:     "text/plain",
		ResponseTopic:   "w3go/" + id + "/ack",
		CorrelationData: []byte("req-7"),
		UserProperties:  []UserProperty{{"unit", "celsius"}},
	}))(t)
	d := must(events.Recv(t.Context()))(t)
	if d.Topic != topic || string(d.Payload) != "21.5" || (d.QoS != AtLeastOnce && d.QoS != ExactlyOnce) || d.Retain {
		t.Errorf("%v", d)
	}
	if d.Origin(false) != Live || d.PacketID == 0 {
		t.Errorf("a live delivery at QoS 1 with an identifier: origin %s, packet %d", d.Origin(false), d.PacketID)
	}
	if d.ContentType == nil || *d.ContentType != "text/plain" || d.ResponseTopic == nil || *d.ResponseTopic != "w3go/"+id+"/ack" ||
		string(d.CorrelationData) != "req-7" || !slices.Contains(d.UserProperties, UserProperty{"unit", "celsius"}) {
		t.Errorf("the properties: %+v", d)
	}
	disconnect(t, publisher, subscriber)
}

func TestEmptyBytesArriveAsEmptyBytesAndNotAsNone(t *testing.T) {
	// R7: an empty value is a non-NULL pointer with length 0, none is NULL;
	// an empty slice is an empty value all the way to the subscriber.
	id := clientID()
	client, events := connected(t, newContext(t, 1), id)
	topic := "w3go/" + id + "/empty"
	must(client.Subscribe(t.Context(), Subscription{Filter: topic, QoS: AtLeastOnce}))(t)
	must(client.Publish(t.Context(), &Message{Topic: topic, Payload: []byte{}, QoS: AtLeastOnce, CorrelationData: []byte{}}))(t)
	d := must(events.Recv(t.Context()))(t)
	if d.Payload == nil || len(d.Payload) != 0 || d.CorrelationData == nil || len(d.CorrelationData) != 0 {
		t.Errorf("payload %#v, correlation data %#v", d.Payload, d.CorrelationData)
	}
	if d.ContentType != nil {
		t.Errorf("a content type that was never sent: %q", *d.ContentType)
	}
	disconnect(t, client)
}

func TestTheIteratorYieldsDeliveries(t *testing.T) {
	// `for d, err := range events.Deliveries(ctx)`, the shape a consumer
	// writes; leaving the loop leaves the stream usable, and the orderly
	// end ends the loop.
	id := clientID()
	c := newContext(t, 1)
	prefix := "w3go/" + id + "/stream"
	subscriber, events := connected(t, c, id+"-stream-sub")
	must(subscriber.Subscribe(t.Context(), Subscription{Filter: prefix + "/+", QoS: AtLeastOnce}))(t)
	publisher, _ := connected(t, c, id+"-stream-pub")
	for i := range 4 {
		must(publisher.Publish(t.Context(), &Message{Topic: fmt.Sprintf("%s/%d", prefix, i), Payload: []byte(fmt.Sprint(i)), QoS: AtLeastOnce}))(t)
	}
	var seen []string
	for d, err := range events.Deliveries(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		seen = append(seen, d.Topic)
		if len(seen) == 3 {
			break
		}
	}
	seen = append(seen, must(events.Recv(t.Context()))(t).Topic)
	slices.Sort(seen)
	if !slices.Equal(seen, []string{prefix + "/0", prefix + "/1", prefix + "/2", prefix + "/3"}) {
		t.Errorf("%v", seen)
	}
	disconnect(t, publisher, subscriber)
	for d, err := range events.Deliveries(t.Context()) {
		t.Errorf("after the orderly end: %v, %v", d, err)
	}
}

func TestASubscriptionIdentifierNamesTheFilterThatMatched(t *testing.T) {
	// The identifier comes back on every delivery it caused ([MQTT-3.3.4-4]);
	// against a server that sends none, the fallback is MQTT's matcher over
	// the client's own filters.
	id := clientID()
	c := newContext(t, 1)
	prefix := "w3go/" + id + "/ident"
	subscriber, events := connected(t, c, id+"-ident-sub")
	must(subscriber.SubscribeWith(t.Context(), 42, Subscription{Filter: prefix + "/+", QoS: AtLeastOnce}))(t)
	publisher, _ := connected(t, c, id+"-ident-pub")
	must(publisher.Publish(t.Context(), &Message{Topic: prefix + "/one", Payload: []byte("x"), QoS: AtLeastOnce}))(t)
	d := must(events.Recv(t.Context()))(t)
	if !slices.Equal(d.SubscriptionIDs, []uint32{42}) {
		t.Errorf("subscription identifiers %v", d.SubscriptionIDs)
	}
	if ok, err := Matches(prefix+"/+", d.Topic); !ok || err != nil {
		t.Errorf("the fallback: %v %v", ok, err)
	}
	mirror := must(subscriber.Subscriptions())(t)
	if len(mirror) != 1 || mirror[0].Filter != prefix+"/+" || mirror[0].SubscriptionID != 42 || mirror[0].Granted != 1 {
		t.Errorf("the mirror: %+v", mirror)
	}
	disconnect(t, publisher, subscriber)
}

func TestARetainedValueIsStoredAndThenDeleted(t *testing.T) {
	// The three states of a retained topic, and the delete that is itself
	// not stored ([MQTT-3.3.1-6]).
	id := clientID()
	c := newContext(t, 1)
	topic := "w3go/" + id + "/state"
	publisher, _ := connected(t, c, id+"-ret-pub")
	must(publisher.Publish(t.Context(), &Message{Topic: topic, Payload: []byte("on"), QoS: AtLeastOnce, Retain: true}))(t)

	// A subscriber arriving afterwards gets it from the cache, with RETAIN
	// 1 ([MQTT-3.3.1-8]).
	late, lateEvents := connected(t, c, id+"-ret-late")
	must(late.Subscribe(t.Context(), Subscription{Filter: topic, QoS: AtLeastOnce}))(t)
	cached := must(lateEvents.Recv(t.Context()))(t)
	if string(cached.Payload) != "on" || !cached.Retain || cached.Origin(false) != Retained || cached.Origin(true) != Unknowable {
		t.Errorf("the cached copy: %v, origins %s %s", cached, cached.Origin(false), cached.Origin(true))
	}

	// The delete is a message: the live subscriber sees an empty payload.
	must(publisher.Publish(t.Context(), DeleteRetained(topic, AtLeastOnce)))(t)
	if deleted := must(lateEvents.Recv(t.Context()))(t); len(deleted.Payload) != 0 {
		t.Errorf("the delete: %v", deleted)
	}

	// And a subscriber arriving after it receives nothing.
	after, afterEvents := connected(t, c, id+"-ret-after")
	must(after.Subscribe(t.Context(), Subscription{Filter: topic, QoS: AtLeastOnce}))(t)
	nothingWithin(t, afterEvents, 700*time.Millisecond)
	disconnect(t, publisher, late, after)
}

// nothingWithin asserts that no delivery arrives on events within window.
func nothingWithin(t *testing.T, events *Events, window time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), window)
	defer cancel()
	if d, err := events.Recv(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("within %v: %v, %v, want nothing", window, d, err)
	}
}

func resumable(id string) *ConnectOptions {
	return &ConnectOptions{ClientID: id, NoCleanStart: true, KeepAlive: 30 * time.Second, SessionExpiry: 5 * time.Minute}
}

func TestTheSessionOfAPlainConnectResumes(t *testing.T) {
	// A connection made with Connect runs on a session of its own, which
	// Client.Session hands out: given to ConnectSession, the reconnect is a
	// resumption.
	id := clientID()
	c := newContext(t, 1)
	options := resumable(id)
	first, firstEvents := must2(c.Connect(t.Context(), broker(t), options, nil))(t)
	must(first.Subscribe(t.Context(), Subscription{Filter: "w3go/" + id + "/own/+", QoS: AtLeastOnce}))(t)
	session := must(first.Session())(t)
	if again := must(first.Session())(t); again != session {
		t.Error("the connection's session is not the same *Session on every call")
	}
	if subs := must(session.Subscriptions())(t); len(subs) != 1 {
		t.Errorf("the mirror is the connection's: %+v", subs)
	}
	disconnect(t, first)
	first.Close()
	firstEvents.Close()

	second, secondEvents := must2(c.ConnectSession(t.Context(), broker(t), session, options, nil))(t)
	defer secondEvents.Close()
	defer second.Close()
	if !second.SessionPresent() || second.Resumption() != Resumed {
		t.Errorf("session present %v, resumption %s", second.SessionPresent(), second.Resumption())
	}
	if err := second.DisconnectWith(t.Context(), DisconnectOptions{SessionExpiry: duration(0)}); err != nil {
		t.Error(err)
	}
	session.Close()
}

func TestASessionSurvivesAReconnect(t *testing.T) {
	// The session is the caller's and outlives every connection made on
	// it.
	id := clientID()
	c := newContext(t, 1)
	options := resumable(id)
	session := must(NewSession(id, options))(t)
	defer session.Close()
	if session.ClientID() != id || session.InFlight() != 0 {
		t.Errorf("%v", session)
	}
	first, firstEvents := must2(c.ConnectSession(t.Context(), broker(t), session, options, nil))(t)
	if first.SessionPresent() || first.Resumption() != Fresh {
		t.Errorf("a Client Identifier no run has used: present %v, resumption %s", first.SessionPresent(), first.Resumption())
	}
	must(first.Subscribe(t.Context(), Subscription{Filter: "w3go/" + id + "/resume/+", QoS: AtLeastOnce}))(t)
	// The mirror of what the server holds, keyed by filter.
	if subs := must(session.Subscriptions())(t); len(subs) != 1 {
		t.Errorf("the mirror: %+v", subs)
	}
	if got := must(session.Matching("w3go/" + id + "/resume/a"))(t); !slices.Equal(got, []string{"w3go/" + id + "/resume/+"}) {
		t.Errorf("matching: %v", got)
	}
	disconnect(t, first)
	first.Close()
	firstEvents.Close()

	second, secondEvents := must2(c.ConnectSession(t.Context(), broker(t), session, options, nil))(t)
	defer secondEvents.Close()
	defer second.Close()
	if !second.SessionPresent() || second.Resumption() != Resumed {
		t.Errorf("the broker kept it across the reconnect: present %v, resumption %s", second.SessionPresent(), second.Resumption())
	}
	// The session the connection runs on is reachable from the client.
	if got := must(second.Session())(t); got != session {
		t.Error("Client.Session is not the session given")
	}
	if err := second.DisconnectWith(t.Context(), DisconnectOptions{ReasonCode: NormalDisconnection, SessionExpiry: duration(0)}); err != nil {
		t.Error(err)
	}
}

func TestTheSendQuotaIsTheServersReceiveMaximum(t *testing.T) {
	// Two numbers one shared field would collapse: the server's Receive
	// Maximum bounds this client's publishes, this client's own what the
	// server may send it.
	id := clientID()
	c := newContext(t, 1)
	options := &ConnectOptions{ClientID: id, NoCleanStart: true, KeepAlive: 30 * time.Second, ReceiveMaximum: 7}
	session := must(NewSession(id, options))(t)
	defer session.Close()
	client, events := must2(c.ConnectSession(t.Context(), broker(t), session, options, nil))(t)
	defer events.Close()
	defer client.Close()
	// MaxInflight's default: the library holds the quota to its own
	// ceiling whatever the server declares.
	const ceiling = 1024
	if session.ReceiveMaximum() != 7 || int(session.SendQuota()) != min(int(client.Server().ReceiveMaximum), ceiling) {
		t.Errorf("receive maximum %d, send quota %d, the server's %d", session.ReceiveMaximum(), session.SendQuota(), client.Server().ReceiveMaximum)
	}
	if err := client.DisconnectWith(t.Context(), DisconnectOptions{SessionExpiry: duration(0)}); err != nil {
		t.Error(err)
	}
}

func TestTheConnackReachesGo(t *testing.T) {
	// What the server declared, with section 11's defaults applied to what
	// it left out.
	id := clientID()
	client, _ := connected(t, newContext(t, 1), id)
	server := client.Server()
	if server.MaximumQoS > ExactlyOnce || server.ReceiveMaximum < 1 || server.SendPacketCeiling == 0 {
		t.Errorf("%+v", server)
	}
	if client.ClientID() != id || !strings.Contains(client.String(), id) {
		t.Errorf("client id %q, %s", client.ClientID(), client)
	}
	// The keep alive in force: ours, or the server's where it sent one.
	if k := client.KeepAlive(); k != 30*time.Second && (server.ServerKeepAlive == nil || k != *server.ServerKeepAlive) {
		t.Errorf("keep alive %v against %+v", k, server.ServerKeepAlive)
	}
	if client.IsEncrypted() {
		t.Error("a plain connection says it is encrypted")
	}
	session := must(client.Session())(t)
	defer session.Close()
	if session.ClientID() != id {
		t.Errorf("the connection's own session: %v", session)
	}
	// No Response Information was asked for: no namespace to answer on,
	// and false is the answer rather than an invented topic.
	if _, ok := client.ResponseInformation(); ok {
		t.Error("response information nobody asked for")
	}
	if topic, ok, err := client.ResponseTopic("x"); ok || err != nil {
		t.Errorf("a response topic: %q %v %v", topic, ok, err)
	}
	if err := client.Ping(t.Context()); err != nil {
		t.Error(err)
	}
	disconnect(t, client)
}

func TestARefusalCarriesTheCodeTheServerWouldHaveSent(t *testing.T) {
	id := clientID()
	client, _ := connected(t, newContext(t, 1), id)
	ctx := t.Context()
	// A filter the grammar forbids, refused before the wire, naming the
	// rule.
	_, err := client.Subscribe(ctx, Subscription{Filter: "a/#/b", QoS: 1})
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindInvalidTopic || failure.ReasonCode != -1 || !strings.Contains(failure.Message, "#") {
		t.Fatalf("a/#/b: %v", err)
	}
	invalid := *failure
	// A Subscription Identifier of 0 is a Protocol Error ([MQTT-3.8.3-4]).
	if _, err := client.SubscribeWith(ctx, 0, Subscription{Filter: "a/b", QoS: 1}); !errors.As(err, &failure) || failure.Message == "" {
		t.Errorf("identifier 0: %v", err)
	}
	// An empty SUBSCRIBE ([MQTT-3.8.3-2]).
	if _, err := client.Subscribe(ctx); !errors.As(err, &failure) {
		t.Errorf("an empty SUBSCRIBE: %v", err)
	}
	// The same refusal from a goroutine of its own: no behaviour is
	// decided twice.
	_, other := testkit.Await(testkit.Async(func() ([]byte, error) {
		return client.Subscribe(ctx, Subscription{Filter: "a/#/b", QoS: 1})
	}))
	var otherFailure *Error
	if !errors.As(other, &otherFailure) || otherFailure.Code != invalid.Code || otherFailure.Kind != invalid.Kind || otherFailure.Message != invalid.Message {
		t.Errorf("from a goroutine of its own: %v", other)
	}
	disconnect(t, client)
}

func TestAnUnsubscribeLengthMismatchIsReportedAndNotGuessed(t *testing.T) {
	// A measured disagreement: [MQTT-3.11.3-1] requires one UNSUBACK code
	// per filter, in order, and rumqttd 0.20.0 answers a two-filter
	// UNSUBSCRIBE with one. The client fails with
	// AcknowledgementLengthMismatch rather than zipping short; one filter at
	// a time is what interoperates.
	id := clientID()
	client, _ := connected(t, newContext(t, 1), id)
	ctx := t.Context()
	first, second, third := "w3go/"+id+"/a", "w3go/"+id+"/b", "w3go/"+id+"/c"
	must(client.Subscribe(ctx, Subscription{Filter: first, QoS: 1}, Subscription{Filter: second, QoS: 1}))(t)
	_, err := client.Unsubscribe(ctx, first, second)
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindAcknowledgementLengthMismatch || !strings.Contains(failure.Message, "1 reason codes for 2 filters") {
		t.Errorf("measured against rumqttd 0.20.0, one code for two filters; a broker that answers two has fixed it: %v", err)
	}
	must(client.Subscribe(ctx, Subscription{Filter: third, QoS: 1}))(t)
	codes := must(client.Unsubscribe(ctx, third))(t)
	if len(codes) != 1 || codes[0] >= 0x80 {
		t.Errorf("one filter: %v", codes)
	}
	disconnect(t, client)
}

func TestAUseAfterDisconnectIsNotConnected(t *testing.T) {
	// The error a caller branches on when the connection is gone, and the
	// orderly end of the stream.
	id := clientID()
	client, events := connected(t, newContext(t, 1), id)
	disconnect(t, client)
	_, err := client.Publish(t.Context(), &Message{Topic: "a/b", Payload: []byte("x"), QoS: 1})
	var failure *Error
	if !errors.As(err, &failure) || !errors.Is(err, ErrNotConnected) || failure.Kind != KindNotConnected || failure.ReasonCode != -1 {
		t.Errorf("a publish after DISCONNECT: %v", err)
	}
	for range 2 {
		if d, err := events.Recv(t.Context()); err != io.EOF {
			t.Errorf("the stream ends in order: %v, %v", d, err)
		}
	}
}

func TestNextEventReportsTheEndAsAnError(t *testing.T) {
	id := clientID()
	client, events := connected(t, newContext(t, 1), id)
	topic := "w3go/" + id + "/e"
	must(client.Subscribe(t.Context(), Subscription{Filter: topic, QoS: 1}))(t)
	must(client.Publish(t.Context(), &Message{Topic: topic, Payload: []byte("x"), QoS: 1}))(t)
	event := must(events.NextEvent(t.Context()))(t)
	if event.Kind != Delivered || string(event.Delivery.Payload) != "x" {
		t.Errorf("%v", event)
	}
	disconnect(t, client)
	if _, err := events.NextEvent(t.Context()); !errors.Is(err, KindNotConnected) {
		t.Errorf("the end: %v, want NotConnected", err)
	}
	if _, err := events.NextEvent(t.Context()); err != io.EOF {
		t.Errorf("after the end: %v, want io.EOF", err)
	}
}

func TestACanceledPublishLeavesTheClientUsable(t *testing.T) {
	// Canceling a publish drops its operation: the caller stops waiting,
	// and the exchange, session state, survives or is withdrawn when it was
	// not on the wire yet. What the package owes is the client usable
	// afterwards.
	id := clientID()
	client, _ := connected(t, newContext(t, 1), id)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := client.Publish(ctx, &Message{Topic: "w3go/" + id + "/cancel", Payload: []byte("x"), QoS: ExactlyOnce}); err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("a canceled publish: %v", err)
	}
	done := must(client.Publish(t.Context(), &Message{Topic: "w3go/" + id + "/after", Payload: []byte("y"), QoS: AtLeastOnce}))(t)
	if done.Kind != Acknowledged {
		t.Errorf("%v", done)
	}
	disconnect(t, client)
}

func TestACanceledReceiveGivesTheDeliveryBack(t *testing.T) {
	// A receive canceled while the delivery is on its way loses nothing:
	// the take stays in flight in the library, and an event taken in the
	// instant of the cancel is the receive's, so the next one or the
	// canceled one has it.
	id := clientID()
	c := newContext(t, 0)
	topic := "w3go/restore/" + id
	subscriber, events := connected(t, c, id+"-sub")
	must(subscriber.Subscribe(t.Context(), Subscription{Filter: topic, QoS: 1}))(t)
	ctx, cancel := context.WithCancel(t.Context())
	waiting := testkit.Async(func() (*Delivery, error) { return events.Recv(ctx) })
	testkit.UntilParked(t, "(*Events).NextEvent", 1)
	publisher, _ := connected(t, c, id+"-pub")
	must(publisher.Publish(t.Context(), &Message{Topic: topic, Payload: []byte("kept-for-the-next-receive"), QoS: 1}))(t)
	disconnect(t, publisher)
	cancel()
	d, err := testkit.Await(waiting)
	if errors.Is(err, context.Canceled) {
		d, err = events.Recv(t.Context())
	}
	if err != nil || string(d.Payload) != "kept-for-the-next-receive" {
		t.Errorf("%v, %v", d, err)
	}
	disconnect(t, subscriber)
}

func TestAReceiveThatTimesOutLosesNothing(t *testing.T) {
	// A deadline is where a receive's cancellation goes: its expiry leaves
	// the connection alone, and the message published afterwards arrives.
	id := clientID()
	client, events := connected(t, newContext(t, 1), id)
	topic := "w3go/" + id + "/late"
	must(client.Subscribe(t.Context(), Subscription{Filter: topic, QoS: 1}))(t)
	for range 3 {
		nothingWithin(t, events, 150*time.Millisecond)
	}
	must(client.Publish(t.Context(), &Message{Topic: topic, Payload: []byte("after the timeouts"), QoS: 1}))(t)
	if d := must(events.Recv(t.Context()))(t); string(d.Payload) != "after the timeouts" {
		t.Errorf("%v", d)
	}
	disconnect(t, client)
}

func TestAnEndedContextTriesOnceAndDoesNotWait(t *testing.T) {
	// A receive with a context that already ended takes what is there and
	// does not wait.
	id := clientID()
	client, events := connected(t, newContext(t, 1), id)
	topic := "w3go/" + id + "/now"
	must(client.Subscribe(t.Context(), Subscription{Filter: topic, QoS: 1}))(t)
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	if d, err := events.Recv(ended); !errors.Is(err, context.Canceled) {
		t.Errorf("nothing there: %v, %v", d, err)
	}
	must(client.Publish(t.Context(), &Message{Topic: topic, Payload: []byte("there"), QoS: 1}))(t)
	if d := must(events.Recv(t.Context()))(t); string(d.Payload) != "there" {
		t.Errorf("%v", d)
	}
	disconnect(t, client)
}

func TestOneGoroutinePublishesWhileAnotherConsumes(t *testing.T) {
	// The program shape an MQTT client has: a consumer blocked on
	// deliveries while publishes run elsewhere.
	id := clientID()
	c := newContext(t, 2)
	topic := "w3go/" + id + "/pair"
	subscriber, events := connected(t, c, id+"-pair-sub")
	publisher, _ := connected(t, c, id+"-pair-pub")
	must(subscriber.Subscribe(t.Context(), Subscription{Filter: topic, QoS: 1}))(t)
	consumed := testkit.Async(func() ([]string, error) {
		var got []string
		for d, err := range events.Deliveries(t.Context()) {
			if err != nil {
				return got, err
			}
			got = append(got, string(d.Payload))
			if len(got) == 3 {
				break
			}
		}
		return got, nil
	})
	var publishes []<-chan testkit.Result[Completion]
	for _, payload := range []string{"0", "1", "2"} {
		publishes = append(publishes, testkit.Async(func() (Completion, error) {
			return publisher.Publish(t.Context(), &Message{Topic: topic, Payload: []byte(payload), QoS: 1})
		}))
	}
	for _, p := range publishes {
		must(testkit.Await(p))(t)
	}
	got := must(testkit.Await(consumed))(t)
	slices.Sort(got)
	if !slices.Equal(got, []string{"0", "1", "2"}) {
		t.Errorf("%v", got)
	}
	disconnect(t, publisher, subscriber)
}

func TestClosingAClientEndsItsPendingWaitsWithClosed(t *testing.T) {
	id := clientID()
	client, events := connected(t, newContext(t, 1), id)
	pending := testkit.Async(func() (*Delivery, error) { return events.Recv(t.Context()) })
	testkit.UntilParked(t, "(*Events).NextEvent", 1)
	events.Close()
	if _, err := testkit.Await(pending); !errors.Is(err, ErrClosed) || !errors.Is(err, KindClosed) {
		t.Errorf("the ended receive: %v, want ErrClosed", err)
	}
	client.Close()
	if err := client.Ping(t.Context()); !errors.Is(err, ErrClosed) {
		t.Errorf("a ping of a closed client: %v, want ErrClosed", err)
	}
	if _, err := client.Session(); !errors.Is(err, ErrClosed) {
		t.Errorf("the session of a closed client: %v, want ErrClosed", err)
	}
	// What the CONNACK declared is the closed connection's still.
	if client.ClientID() != id {
		t.Errorf("client id %q", client.ClientID())
	}
}

// must2 is must for a connect's two values.
func must2[A, B any](a A, b B, err error) func(*testing.T) (A, B) {
	return func(t *testing.T) (A, B) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return a, b
	}
}
