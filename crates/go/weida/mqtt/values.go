package mqtt

// #include "weida_mqtt_go.h"
import "C"

import (
	"fmt"
	"math"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// The constants of the Python package (docs/libraries/mqtt-py.md §7) and
// the library's maxima, all from weida_mqtt.h.
const (
	// NormalDisconnection is the DISCONNECT code that discards the Will
	// ([MQTT-3.14.4-3]).
	NormalDisconnection byte = C.WEIDA_MQTT_DISCONNECT_NORMAL_DISCONNECTION
	// DisconnectWithWillMessage is the DISCONNECT code that asks the
	// server to publish the Will anyway.
	DisconnectWithWillMessage byte = C.WEIDA_MQTT_DISCONNECT_DISCONNECT_WITH_WILL_MESSAGE

	DefaultReceiveMaximum    = C.WEIDA_MQTT_DEFAULT_RECEIVE_MAXIMUM
	DefaultTopicAliasMaximum = C.WEIDA_MQTT_DEFAULT_TOPIC_ALIAS_MAXIMUM
	MaxTopicBytes            = C.WEIDA_MQTT_MAX_TOPIC_BYTES
	MaxPacketSize            = C.WEIDA_MQTT_MAX_PACKET_SIZE
	MaxKeepAlive             = C.WEIDA_MQTT_MAX_KEEP_ALIVE_MS * time.Millisecond
	MaxInterval              = C.WEIDA_MQTT_MAX_INTERVAL_MS * time.Millisecond
	MaxTimeout               = C.WEIDA_MQTT_MAX_TIMEOUT_MS * time.Millisecond

	// SharePrefix starts a Shared Subscription's filter,
	// `$share/{ShareName}/{filter}`; the library exports no constant for it.
	SharePrefix = "$share/"
)

// QoS is an MQTT quality of service.
type QoS int

// The three levels.
const (
	AtMostOnce  QoS = C.WEIDA_MQTT_QOS_AT_MOST_ONCE
	AtLeastOnce QoS = C.WEIDA_MQTT_QOS_AT_LEAST_ONCE
	ExactlyOnce QoS = C.WEIDA_MQTT_QOS_EXACTLY_ONCE
)

// RetainHandling is a subscription's Retain Handling option (3.8.3.1).
// 3 is no value: "it is a Protocol Error to send a Retain Handling of 3".
type RetainHandling int

// The three values.
const (
	SendAtSubscribe RetainHandling = C.WEIDA_MQTT_RETAIN_HANDLING_SEND_AT_SUBSCRIBE
	SendIfNew       RetainHandling = C.WEIDA_MQTT_RETAIN_HANDLING_SEND_IF_NEW
	DoNotSend       RetainHandling = C.WEIDA_MQTT_RETAIN_HANDLING_DO_NOT_SEND
)

// UserProperty is one User Property pair. They are a list and not a map:
// the same name may appear more than once and the order is kept
// ([MQTT-3.3.2-17]).
type UserProperty struct {
	Key, Value string
}

// Message is one Application Message to publish. The zero value of every
// field but Topic is the protocol's default.
type Message struct {
	// Topic is a Topic Name, never a filter: a wildcard is refused when the
	// message is published ([MQTT-3.3.2-2]).
	Topic string
	// Payload is opaque bytes, empty for nil; the Payload Format Indicator
	// is a hint, not an encoding the protocol applies.
	Payload []byte
	QoS     QoS
	// Retain asks the server to store the message as the topic's retained
	// one.
	Retain bool
	// ContentType and ResponseTopic are set when not "".
	ContentType   string
	ResponseTopic string
	// CorrelationData is set when not nil; an empty, non-nil slice is an
	// empty value.
	CorrelationData []byte
	// MessageExpiry is the Message Expiry Interval, rounded to whole
	// milliseconds; nil for none (the message does not expire).
	MessageExpiry *time.Duration
	// PayloadFormatUTF8 declares the payload UTF-8 text.
	PayloadFormatUTF8 bool
	UserProperties    []UserProperty
}

// DeleteRetained is the delete of a topic's retained message: RETAIN 1 and
// an empty payload, delivered to current subscribers as a normal message
// and itself not stored ([MQTT-3.3.1-6]). A delete that must happen is one
// at QoS 1 or above.
func DeleteRetained(topic string, qos QoS) *Message {
	return &Message{Topic: topic, Payload: []byte{}, QoS: qos, Retain: true}
}

func (m *Message) String() string {
	return fmt.Sprintf("Message(topic=%q, %d bytes, qos=%d, retain=%t)", m.Topic, len(m.Payload), m.QoS, m.Retain)
}

// build is m as a C message for one publish; the caller drops it.
func (m *Message) build() (*C.weida_mqtt_message, error) {
	if m == nil {
		return nil, lib.Fail(internal.EINVAL, "the message is nil")
	}
	topic, err := cString("Topic", m.Topic)
	if err != nil {
		return nil, err
	}
	defer internal.Free(topic)
	var out *C.weida_mqtt_message
	var e internal.Record
	if err := check(C.go_mqtt_message_new(topic, bytesIn(m.Payload), C.size_t(len(m.Payload)), &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	if err := m.configure(out); err != nil {
		dropMessage(out)
		return nil, err
	}
	return out, nil
}

func dropMessage(p *C.weida_mqtt_message) { C.weida_mqtt_message_drop(p) }

func dropSubscription(p *C.weida_mqtt_subscription) { C.weida_mqtt_subscription_drop(p) }

func (m *Message) configure(out *C.weida_mqtt_message) error {
	var e internal.Record
	if err := check(C.go_mqtt_message_set_qos(out, C.int(m.QoS), rec(&e)), &e); err != nil {
		return err
	}
	if err := check(C.go_mqtt_message_set_retain(out, flag(m.Retain), rec(&e)), &e); err != nil {
		return err
	}
	if m.PayloadFormatUTF8 {
		if err := check(C.go_mqtt_message_set_payload_format(out, C.WEIDA_MQTT_PAYLOAD_FORMAT_UTF8, rec(&e)), &e); err != nil {
			return err
		}
	}
	expiry, err := optionalMillis("MessageExpiry", m.MessageExpiry)
	if err != nil {
		return err
	}
	if err := check(C.go_mqtt_message_set_message_expiry_ms(out, C.int64_t(expiry), rec(&e)), &e); err != nil {
		return err
	}
	if err := withOptString("ContentType", m.ContentType, func(s *C.char) C.int {
		return C.go_mqtt_message_set_content_type(out, s, rec(&e))
	}, &e); err != nil {
		return err
	}
	if err := withOptString("ResponseTopic", m.ResponseTopic, func(s *C.char) C.int {
		return C.go_mqtt_message_set_response_topic(out, s, rec(&e))
	}, &e); err != nil {
		return err
	}
	if m.CorrelationData != nil {
		if err := check(C.go_mqtt_message_set_correlation_data(out, bytesIn(m.CorrelationData), C.size_t(len(m.CorrelationData)), rec(&e)), &e); err != nil {
			return err
		}
	}
	for _, p := range m.UserProperties {
		if err := withPair(p, func(k, v *C.char) C.int {
			return C.go_mqtt_message_add_user_property(out, k, v, rec(&e))
		}, &e); err != nil {
			return err
		}
	}
	return nil
}

// Will is the message the server publishes when a connection ends
// abnormally (3.1.2.5), declared in CONNECT and kept by the server.
type Will struct {
	// Topic is a Topic Name: no wildcard, never empty ([MQTT-3.1.3-10]).
	Topic   string
	Payload []byte
	QoS     QoS
	Retain  bool
	// Delay is the Will Delay Interval, rounded to whole milliseconds: the
	// server publishes the Will after it or at the session's end,
	// whichever is first, and not at all when a new connection to the
	// session arrives first ([MQTT-3.1.3-9]); 0 publishes it at once.
	Delay time.Duration
	// MessageExpiry is the Will's Message Expiry Interval; nil for none.
	MessageExpiry   *time.Duration
	ContentType     string
	ResponseTopic   string
	CorrelationData []byte
}

func (w *Will) build() (*C.weida_mqtt_will, error) {
	var out *C.weida_mqtt_will
	var e internal.Record
	if err := check(C.go_mqtt_will_new(&out, rec(&e)), &e); err != nil {
		return nil, err
	}
	if err := w.configure(out); err != nil {
		C.weida_mqtt_will_drop(out)
		return nil, err
	}
	return out, nil
}

func (w *Will) configure(out *C.weida_mqtt_will) error {
	var e internal.Record
	topic, err := cString("Will.Topic", w.Topic)
	if err != nil {
		return err
	}
	rc := C.go_mqtt_will_set_topic(out, topic, rec(&e))
	internal.Free(topic)
	if err := check(rc, &e); err != nil {
		return err
	}
	if err := check(C.go_mqtt_will_set_payload(out, bytesIn(w.Payload), C.size_t(len(w.Payload)), rec(&e)), &e); err != nil {
		return err
	}
	if err := check(C.go_mqtt_will_set_qos(out, C.int(w.QoS), rec(&e)), &e); err != nil {
		return err
	}
	if err := check(C.go_mqtt_will_set_retain(out, flag(w.Retain), rec(&e)), &e); err != nil {
		return err
	}
	delay := int64(-1)
	if w.Delay != 0 {
		if delay, err = millis("Will.Delay", w.Delay); err != nil {
			return err
		}
	}
	if err := check(C.go_mqtt_will_set_delay_ms(out, C.int64_t(delay), rec(&e)), &e); err != nil {
		return err
	}
	expiry, err := optionalMillis("Will.MessageExpiry", w.MessageExpiry)
	if err != nil {
		return err
	}
	if err := check(C.go_mqtt_will_set_message_expiry_ms(out, C.int64_t(expiry), rec(&e)), &e); err != nil {
		return err
	}
	if err := withOptString("Will.ContentType", w.ContentType, func(s *C.char) C.int {
		return C.go_mqtt_will_set_content_type(out, s, rec(&e))
	}, &e); err != nil {
		return err
	}
	if err := withOptString("Will.ResponseTopic", w.ResponseTopic, func(s *C.char) C.int {
		return C.go_mqtt_will_set_response_topic(out, s, rec(&e))
	}, &e); err != nil {
		return err
	}
	if w.CorrelationData != nil {
		if err := check(C.go_mqtt_will_set_correlation_data(out, bytesIn(w.CorrelationData), C.size_t(len(w.CorrelationData)), rec(&e)), &e); err != nil {
			return err
		}
	}
	return nil
}

// Subscription is one Topic Filter and its options (3.8.3.1).
type Subscription struct {
	// Filter may be a Shared Subscription's `$share/{ShareName}/{filter}`.
	Filter string
	// QoS is the maximum QoS the server may deliver at.
	QoS               QoS
	NoLocal           bool
	RetainAsPublished bool
	RetainHandling    RetainHandling
}

// Shared reports whether this is a Shared Subscription, as the library
// reads its filter.
func (s Subscription) Shared() (bool, error) {
	out, err := s.build()
	if err != nil {
		return false, err
	}
	defer dropSubscription(out)
	return C.weida_mqtt_subscription_is_shared(out) == 1, nil
}

func (s Subscription) build() (*C.weida_mqtt_subscription, error) {
	if s.RetainHandling == 3 {
		return nil, lib.Fail(internal.EINVAL, "Retain Handling 3 is a Protocol Error to send (3.8.3.1); the values are 0, 1 and 2")
	}
	filter, err := cString("Filter", s.Filter)
	if err != nil {
		return nil, err
	}
	defer internal.Free(filter)
	var out *C.weida_mqtt_subscription
	var e internal.Record
	if err := check(C.go_mqtt_subscription_new(filter, C.int(s.QoS), &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	steps := []func() C.int{
		func() C.int { return C.go_mqtt_subscription_set_no_local(out, flag(s.NoLocal), rec(&e)) },
		func() C.int {
			return C.go_mqtt_subscription_set_retain_as_published(out, flag(s.RetainAsPublished), rec(&e))
		},
		func() C.int { return C.go_mqtt_subscription_set_retain_handling(out, C.int(s.RetainHandling), rec(&e)) },
	}
	for _, step := range steps {
		if err := check(step(), &e); err != nil {
			dropSubscription(out)
			return nil, err
		}
	}
	return out, nil
}

// CompletionKind is what a publish's hop certified.
type CompletionKind int

// The four kinds: Sent at QoS 0 (the bytes left this process),
// Acknowledged on a PUBACK, Complete on a PUBCOMP, Refused on a PUBREC of
// 0x80 or above.
const (
	Sent         CompletionKind = C.WEIDA_MQTT_COMPLETION_SENT
	Acknowledged CompletionKind = C.WEIDA_MQTT_COMPLETION_ACKNOWLEDGED
	Refused      CompletionKind = C.WEIDA_MQTT_COMPLETION_REFUSED
	Complete     CompletionKind = C.WEIDA_MQTT_COMPLETION_COMPLETE
)

func (k CompletionKind) String() string {
	switch k {
	case Sent:
		return "sent"
	case Acknowledged:
		return "acknowledged"
	case Refused:
		return "refused"
	case Complete:
		return "complete"
	}
	return fmt.Sprintf("CompletionKind(%d)", int(k))
}

// Completion is what a publish's hop certified, and nothing more: none of
// the kinds means durability or delivery to a subscriber.
type Completion struct {
	Kind CompletionKind
	// ReasonCode is the acknowledgement's reason code, -1 at QoS 0, where
	// there is none.
	ReasonCode int
}

// Accepted reports whether the hop accepted the message. A Refused
// completion is not a failure of the publish: the exchange ended the way
// the protocol says and the message "MUST NOT be retransmitted"
// ([MQTT-4.4.0-2]).
func (c Completion) Accepted() bool { return c.Kind != Refused }

// IsError reports whether the reason code is a failure (0x80 and above,
// weida_mqtt_completion_is_error); no code is none.
func (c Completion) IsError() bool {
	return C.weida_mqtt_completion_is_error(C.int(c.ReasonCode)) == 1
}

func (c Completion) String() string {
	if c.ReasonCode < 0 {
		return fmt.Sprintf("Completion(%s)", c.Kind)
	}
	return fmt.Sprintf("Completion(%s, 0x%02X)", c.Kind, c.ReasonCode)
}

// Origin is where a delivery came from, as far as the protocol can say.
type Origin int

// The three answers.
const (
	Retained   Origin = C.WEIDA_MQTT_ORIGIN_RETAINED
	Live       Origin = C.WEIDA_MQTT_ORIGIN_LIVE
	Unknowable Origin = C.WEIDA_MQTT_ORIGIN_UNKNOWABLE
)

func (o Origin) String() string {
	switch o {
	case Retained:
		return "retained"
	case Live:
		return "live"
	case Unknowable:
		return "unknowable"
	}
	return fmt.Sprintf("Origin(%d)", int(o))
}

// Delivery is one Application Message the server delivered, copied out of
// the library when it arrived: holding one pins nothing of the connection.
type Delivery struct {
	// Topic is the Topic Name: a Topic Alias is resolved before a delivery
	// reaches here, so it is never empty and never a number.
	Topic   string
	Payload []byte
	// QoS is the QoS it was delivered at, which may be lower than it was
	// published at.
	QoS    QoS
	Retain bool
	// Dup is the DUP flag, reported because it is on the wire.
	Dup bool
	// PacketID is the Packet Identifier at QoS 1 and 2, 0 at QoS 0.
	PacketID uint16
	// SubscriptionIDs are the Subscription Identifiers this delivery was
	// caused by ([MQTT-3.3.4-4]); empty where the server sent none.
	SubscriptionIDs []uint32
	// PayloadFormatUTF8 is the publisher's Payload Format Indicator 1.
	PayloadFormatUTF8 bool
	// MessageExpiry is what is left of the Message Expiry Interval after
	// the server's waiting time; nil when the message carried none.
	MessageExpiry *time.Duration
	// ContentType and ResponseTopic are nil when absent.
	ContentType   *string
	ResponseTopic *string
	// CorrelationData is nil when absent; an empty value is empty and
	// not nil.
	CorrelationData []byte
	UserProperties  []UserProperty
	// Truncated says the PUBLISH carried more User Property pairs or
	// Subscription Identifiers than the client's limits keep: the lists
	// hold the first of them.
	Truncated bool

	origins [2]Origin
}

// Origin is where the delivery came from: Retained, Live, or Unknowable.
// retainAsPublished is the option of the subscription that matched: under
// false the server sets RETAIN only on a message sent because a
// subscription was made ([MQTT-3.3.1-8]), so the flag is the answer; under
// true the flag is the publisher's and a cached copy is indistinguishable
// from a live one.
func (d *Delivery) Origin(retainAsPublished bool) Origin {
	if retainAsPublished {
		return d.origins[1]
	}
	return d.origins[0]
}

func (d *Delivery) String() string {
	return fmt.Sprintf("Delivery(topic=%q, %d bytes, qos=%d, retain=%t, subscription_ids=%v)",
		d.Topic, len(d.Payload), d.QoS, d.Retain, d.SubscriptionIDs)
}

// takeDelivery copies a delivery handle out and drops it.
func takeDelivery(p *C.weida_mqtt_delivery) *Delivery {
	defer C.weida_mqtt_delivery_drop(p)
	var n C.size_t
	d := &Delivery{}
	topic := C.weida_mqtt_delivery_topic(p, &n)
	d.Topic = internal.String(topic, n)
	payload := C.weida_mqtt_delivery_payload(p, &n)
	d.Payload = internal.Bytes(payload, n)
	d.QoS = QoS(C.weida_mqtt_delivery_qos(p))
	d.Retain = C.weida_mqtt_delivery_retain(p) == 1
	d.Dup = C.weida_mqtt_delivery_dup(p) == 1
	var id C.uint16_t
	if C.weida_mqtt_delivery_packet_id(p, &id) == 1 {
		d.PacketID = uint16(id)
	}
	d.origins = [2]Origin{
		Origin(C.weida_mqtt_delivery_origin(p, 0)),
		Origin(C.weida_mqtt_delivery_origin(p, 1)),
	}
	var format C.int
	if C.weida_mqtt_delivery_payload_format(p, &format) == 1 {
		d.PayloadFormatUTF8 = format == C.WEIDA_MQTT_PAYLOAD_FORMAT_UTF8
	}
	var us C.uint64_t
	if C.weida_mqtt_delivery_message_expiry_us(p, &us) == 1 {
		expiry := micros(us)
		d.MessageExpiry = &expiry
	}
	contentType := C.weida_mqtt_delivery_content_type(p, &n)
	d.ContentType = internal.OptString(contentType, n)
	responseTopic := C.weida_mqtt_delivery_response_topic(p, &n)
	d.ResponseTopic = internal.OptString(responseTopic, n)
	correlation := C.weida_mqtt_delivery_correlation_data(p, &n)
	d.CorrelationData = internal.Bytes(correlation, n)
	d.UserProperties = internal.List(C.weida_mqtt_delivery_user_property_count(p), func(i C.size_t) UserProperty {
		var kn, vn C.size_t
		key := C.weida_mqtt_delivery_user_property_key(p, i, &kn)
		value := C.weida_mqtt_delivery_user_property_value(p, i, &vn)
		return UserProperty{Key: internal.String(key, kn), Value: internal.String(value, vn)}
	})
	d.SubscriptionIDs = internal.List(C.weida_mqtt_delivery_subscription_identifier_count(p), func(i C.size_t) uint32 {
		return uint32(C.weida_mqtt_delivery_subscription_identifier(p, i))
	})
	d.Truncated = C.weida_mqtt_delivery_truncated(p) == 1
	return d
}

// ServerLimits is everything the server declared in CONNACK, with the
// protocol's defaults applied to what it left out (§11 of the
// specification).
type ServerLimits struct {
	MaximumQoS QoS
	// RetainAvailable is false when the server refuses RETAIN.
	RetainAvailable bool
	// ReceiveMaximum bounds this client's unacknowledged QoS 1 and 2
	// publishes: the server's number, not this client's own.
	ReceiveMaximum uint16
	// MaximumPacketSize is the largest packet the server accepts, 0 when it
	// declared none (0 is no value on the wire).
	MaximumPacketSize                uint32
	TopicAliasMaximum                uint16
	WildcardSubscriptionAvailable    bool
	SubscriptionIdentifiersAvailable bool
	SharedSubscriptionAvailable      bool
	// ServerKeepAlive is the Keep Alive the server imposed, nil when it
	// left the client's.
	ServerKeepAlive *time.Duration
	// SessionExpiryInterval is the interval the server revised the
	// session's to, nil when it did not.
	SessionExpiryInterval *time.Duration
	// The texts are nil when the server sent none.
	AssignedClientIdentifier *string
	ResponseInformation      *string
	ServerReference          *string
	ReasonString             *string
	// SendPacketCeiling is the cap a publish's packet must fit: the
	// server's Maximum Packet Size or the encoding's own ceiling.
	SendPacketCeiling uint32
}

func copyServerLimits(s *C.weida_mqtt_server_limits) ServerLimits {
	var l ServerLimits
	var n C.size_t
	var u32 C.uint32_t
	var u64 C.uint64_t
	l.MaximumQoS = QoS(C.weida_mqtt_server_limits_maximum_qos(s))
	l.RetainAvailable = C.weida_mqtt_server_limits_retain_available(s) == 1
	l.ReceiveMaximum = uint16(C.weida_mqtt_server_limits_receive_maximum(s))
	if C.weida_mqtt_server_limits_maximum_packet_size(s, &u32) == 1 {
		l.MaximumPacketSize = uint32(u32)
	}
	l.TopicAliasMaximum = uint16(C.weida_mqtt_server_limits_topic_alias_maximum(s))
	l.WildcardSubscriptionAvailable = C.weida_mqtt_server_limits_wildcard_subscription_available(s) == 1
	l.SubscriptionIdentifiersAvailable = C.weida_mqtt_server_limits_subscription_identifiers_available(s) == 1
	l.SharedSubscriptionAvailable = C.weida_mqtt_server_limits_shared_subscription_available(s) == 1
	if C.weida_mqtt_server_limits_server_keep_alive_us(s, &u64) == 1 {
		d := micros(u64)
		l.ServerKeepAlive = &d
	}
	if C.weida_mqtt_server_limits_session_expiry_interval_us(s, &u64) == 1 {
		d := micros(u64)
		l.SessionExpiryInterval = &d
	}
	assigned := C.weida_mqtt_server_limits_assigned_client_identifier(s, &n)
	l.AssignedClientIdentifier = internal.OptString(assigned, n)
	information := C.weida_mqtt_server_limits_response_information(s, &n)
	l.ResponseInformation = internal.OptString(information, n)
	reference := C.weida_mqtt_server_limits_server_reference(s, &n)
	l.ServerReference = internal.OptString(reference, n)
	reason := C.weida_mqtt_server_limits_reason_string(s, &n)
	l.ReasonString = internal.OptString(reason, n)
	l.SendPacketCeiling = uint32(C.weida_mqtt_server_limits_send_packet_ceiling(s))
	return l
}

// SubscriptionRecord is one filter of a session's mirror of its
// subscriptions, as the SUBACK left it.
type SubscriptionRecord struct {
	Filter            string
	MaximumQoS        QoS
	NoLocal           bool
	RetainAsPublished bool
	RetainHandling    RetainHandling
	// SubscriptionID is the Subscription Identifier the filter was sent
	// with, 0 for none (0 is never an identifier).
	SubscriptionID uint32
	// Granted is the SUBACK's byte: the granted QoS, which may be lower
	// than asked for, or a failure of 0x80 and above.
	Granted byte
}

// copySubscriptions copies a snapshot out and drops it.
func copySubscriptions(s *C.weida_mqtt_subscriptions) []SubscriptionRecord {
	defer C.weida_mqtt_subscriptions_drop(s)
	return internal.List(C.weida_mqtt_subscriptions_len(s), func(i C.size_t) SubscriptionRecord {
		var n C.size_t
		filter := C.weida_mqtt_subscriptions_filter(s, i, &n)
		r := SubscriptionRecord{
			Filter:            internal.String(filter, n),
			MaximumQoS:        QoS(C.weida_mqtt_subscriptions_maximum_qos(s, i)),
			NoLocal:           C.weida_mqtt_subscriptions_no_local(s, i) == 1,
			RetainAsPublished: C.weida_mqtt_subscriptions_retain_as_published(s, i) == 1,
			RetainHandling:    RetainHandling(C.weida_mqtt_subscriptions_retain_handling(s, i)),
			Granted:           byte(C.weida_mqtt_subscriptions_granted(s, i)),
		}
		var id C.uint32_t
		if C.weida_mqtt_subscriptions_identifier(s, i, &id) == 1 {
			r.SubscriptionID = uint32(id)
		}
		return r
	})
}

// copyCodes copies the per-filter reason codes of a SUBACK or UNSUBACK out,
// one per filter in the order the filters were sent, and drops them.
func copyCodes(c *C.weida_mqtt_reason_codes) []byte {
	defer C.weida_mqtt_reason_codes_drop(c)
	return internal.List(C.weida_mqtt_reason_codes_len(c), func(i C.size_t) byte {
		return byte(C.weida_mqtt_reason_codes_at(c, i))
	})
}

// Matches reports whether filter selects topic by MQTT's own rules: `+`
// matches exactly one level and `#` the parent level and every level below
// it, so `sport/#` matches `sport`; a filter beginning with a wildcard
// never matches a `$` topic ([MQTT-4.7.2-1]); a `$share/` prefix is
// ignored. Matching is the server's job; a client needs it to tell which
// of its filters caused a delivery where the server sends no Subscription
// Identifiers. A string with a NUL in it is ErrInval.
func Matches(filter, topic string) (bool, error) {
	f, err := cString("filter", filter)
	if err != nil {
		return false, err
	}
	defer internal.Free(f)
	t, err := cString("topic", topic)
	if err != nil {
		return false, err
	}
	defer internal.Free(t)
	var e internal.Record
	rc := C.go_mqtt_matches(f, t, rec(&e))
	if err := check(rc, &e); err != nil {
		return false, err
	}
	return rc == 1, nil
}

// CheckTopicFilter refuses a filter that is not a legal Topic Filter with
// ErrInvalidTopic, whose Condition names the rule of 4.7.1 it broke: at
// least one character, at most 65,535 bytes, `+` a whole level, `#` last
// and alone in its level, a `$share/` prefix split off first.
func CheckTopicFilter(filter string) error {
	f, err := cString("filter", filter)
	if err != nil {
		return err
	}
	defer internal.Free(f)
	var e internal.Record
	return check(C.go_mqtt_check_topic_filter(f, rec(&e)), &e)
}

// CheckTopicName refuses a topic that is not a legal Topic Name with
// ErrInvalidTopic: a name is not a pattern ([MQTT-3.3.2-2]), and a
// zero-length one is legal only with an established Topic Alias, which
// allowEmpty admits.
func CheckTopicName(topic string, allowEmpty bool) error {
	t, err := cString("topic", topic)
	if err != nil {
		return err
	}
	defer internal.Free(t)
	var e internal.Record
	return check(C.go_mqtt_check_topic_name(t, flag(allowEmpty), rec(&e)), &e)
}

// Shared is a Shared Subscription's filter split into its parts.
type Shared struct {
	// Name is the ShareName.
	Name string
	// Filter is the filter that is shared, which is what matching uses.
	Filter string
}

// SplitShared splits a `$share/{ShareName}/{filter}` filter; false for a
// filter that is not shared, ErrInvalidTopic for a `$share/` filter that is
// malformed.
func SplitShared(filter string) (Shared, bool, error) {
	f, err := cString("filter", filter)
	if err != nil {
		return Shared{}, false, err
	}
	defer internal.Free(f)
	var out *C.weida_mqtt_shared
	var e internal.Record
	rc := C.go_mqtt_split_shared(f, &out, rec(&e))
	if err := check(rc, &e); err != nil || rc == 0 {
		return Shared{}, false, err
	}
	defer C.weida_mqtt_shared_drop(out)
	var n C.size_t
	name := C.weida_mqtt_shared_name(out, &n)
	s := Shared{Name: internal.String(name, n)}
	shared := C.weida_mqtt_shared_filter(out, &n)
	s.Filter = internal.String(shared, n)
	return s, true, nil
}

// cString is s as a C string for one call, or the ErrInval naming the
// argument when s holds a NUL, which C would see cut short.
func cString(name, s string) (*C.char, error) {
	p, err := internal.CString[C.char](lib, s)
	if err != nil {
		return nil, lib.Fail(internal.EINVAL, name+" holds a NUL byte")
	}
	return p, nil
}

// withOptString calls set with s as a C string, NULL for "" (none).
func withOptString(name, s string, set func(*C.char) C.int, e *internal.Record) error {
	var p *C.char
	if s != "" {
		var err error
		if p, err = cString(name, s); err != nil {
			return err
		}
		defer internal.Free(p)
	}
	return check(set(p), e)
}

// withPair calls add with a User Property pair as C strings.
func withPair(p UserProperty, add func(k, v *C.char) C.int, e *internal.Record) error {
	k, err := cString("UserProperty.Key", p.Key)
	if err != nil {
		return err
	}
	defer internal.Free(k)
	v, err := cString("UserProperty.Value", p.Value)
	if err != nil {
		return err
	}
	defer internal.Free(v)
	return check(add(k, v), e)
}

// bytesIn is b for one C call that copies it: NULL for nil, a non-NULL
// pointer for an empty, non-nil slice (R7: none and empty differ).
func bytesIn(b []byte) *C.uint8_t {
	return internal.BytesIn[C.uint8_t](b)
}

func flag(b bool) C.int {
	if b {
		return 1
	}
	return 0
}

// millis is d in whole milliseconds, rounded, for the option name; a
// negative duration is ErrInval.
func millis(name string, d time.Duration) (int64, error) {
	if d < 0 {
		return 0, lib.Fail(internal.EINVAL, name+" is negative")
	}
	if d > math.MaxInt64-time.Millisecond/2 {
		return int64(d / time.Millisecond), nil
	}
	return int64((d + time.Millisecond/2) / time.Millisecond), nil
}

// optionalMillis is millis, -1 (the ABI's none, R7) for nil.
func optionalMillis(name string, d *time.Duration) (int64, error) {
	if d == nil {
		return -1, nil
	}
	return millis(name, *d)
}

// micros is a duration of the ABI's microseconds.
func micros(us C.uint64_t) time.Duration {
	if uint64(us) > math.MaxInt64/uint64(time.Microsecond) {
		return math.MaxInt64
	}
	return time.Duration(us) * time.Microsecond
}
