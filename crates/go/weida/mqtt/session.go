package mqtt

// #include "weida_mqtt_go.h"
import "C"

import (
	"fmt"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Session is the client half of an MQTT session, held by the caller: 4.1's
// client-side session state, the unacknowledged QoS 1 and 2 exchanges and a
// mirror of the subscriptions. It outlives every connection made on it
// (Context.ConnectSession), which is what makes a reconnect a resumption.
//
// It is in memory: a process that restarts and reconnects with Clean Start
// 0 to a broker that kept its half is told Session Present 1 with nothing
// here to match, which fails the connect with
// ErrSessionPresentWithoutState.
//
// It shares its state with a connection that runs on it, so reading it
// while connected reads the live state. The getters answer the zero value
// once the session is closed, as the library's getters do for no handle;
// the other methods ErrClosed.
type Session struct{ h internal.Handle }

func dropSession(p unsafe.Pointer) { C.weida_mqtt_session_drop((*C.weida_mqtt_session)(p)) }

// NewSession creates a session keyed by clientID, with the limits
// (ReceiveMaximum and the queues) of options, which should be the options
// its connections use; nil options are the library's defaults. The limits
// are validated here.
func NewSession(clientID string, options *ConnectOptions) (*Session, error) {
	id, err := cString("clientID", clientID)
	if err != nil {
		return nil, err
	}
	defer internal.Free(id)
	limits, err := options.limits()
	if err != nil {
		return nil, err
	}
	defer C.weida_mqtt_limits_drop(limits)
	var e internal.Record
	if err := check(C.go_mqtt_limits_validate(limits, rec(&e)), &e); err != nil {
		return nil, err
	}
	var out *C.weida_mqtt_session
	if err := check(C.go_mqtt_session_new(id, limits, &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	return trackSession(out), nil
}

func trackSession(p *C.weida_mqtt_session) *Session {
	s := &Session{}
	return internal.Track(s, &s.h, unsafe.Pointer(p), dropSession)
}

// call runs a getter of the session's pointer under its read lock; the
// getter's zero value once closed.
func sessionGet[T any](s *Session, get func(p *C.weida_mqtt_session) T) T {
	var v T
	s.h.Call(func(p unsafe.Pointer) int {
		v = get((*C.weida_mqtt_session)(p))
		return 0
	})
	return v
}

// ClientID is the Client Identifier the session is keyed by.
func (s *Session) ClientID() string {
	return sessionGet(s, func(p *C.weida_mqtt_session) string {
		var n C.size_t
		id := C.weida_mqtt_session_client_id(p, &n)
		return internal.String(id, n)
	})
}

// InFlight is the number of unacknowledged QoS 1 and 2 exchanges: the
// whole of 4.1's client-side session state.
func (s *Session) InFlight() int {
	return sessionGet(s, func(p *C.weida_mqtt_session) int { return int(C.weida_mqtt_session_in_flight(p)) })
}

// AwaitingPubrel is the number of received QoS 2 identifiers awaiting
// their PUBREL.
func (s *Session) AwaitingPubrel() int {
	return sessionGet(s, func(p *C.weida_mqtt_session) int { return int(C.weida_mqtt_session_awaiting_pubrel(p)) })
}

// IsEmpty reports whether there is nothing to resume: no unacknowledged
// outbound message and no unreleased inbound QoS 2 identifier.
func (s *Session) IsEmpty() bool {
	return sessionGet(s, func(p *C.weida_mqtt_session) bool {
		return C.weida_mqtt_session_is_empty(p) == 1
	})
}

// ReceiveMaximum is this client's own declared Receive Maximum, a
// different number from SendQuota, which the server's does not overwrite
// (3.1.2.11.3 against 3.2.2.3.3).
func (s *Session) ReceiveMaximum() uint16 {
	return sessionGet(s, func(p *C.weida_mqtt_session) uint16 {
		return uint16(C.weida_mqtt_session_receive_maximum(p))
	})
}

// SendQuota is how many more QoS 1 or 2 publishes may be in flight before
// the next one stalls: the smaller of the server's Receive Maximum (this
// client's own until a CONNACK declared one) and the library's in-flight
// ceiling (ConnectOptions.MaxInflight, 1024 by default), minus what is
// outstanding.
func (s *Session) SendQuota() uint16 {
	return sessionGet(s, func(p *C.weida_mqtt_session) uint16 {
		return uint16(C.weida_mqtt_session_send_quota(p))
	})
}

// Subscriptions is the filters this session believes it is subscribed to,
// as the SUBACKs left them: a mirror, not an authority (4.1 lists
// subscriptions under the server's half), kept so that a client can tell
// which of its filters a delivery matched where the server sends no
// Subscription Identifier.
func (s *Session) Subscriptions() ([]SubscriptionRecord, error) {
	var out *C.weida_mqtt_subscriptions
	var e internal.Record
	rc := s.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_mqtt_session_subscriptions((*C.weida_mqtt_session)(p), &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	return copySubscriptions(out), nil
}

// Matching is which of the session's filters select topic: MQTT's matcher
// run locally, the answer to a server that sends no Subscription
// Identifiers. More than one may match.
func (s *Session) Matching(topic string) ([]string, error) {
	subs, err := s.Subscriptions()
	if err != nil {
		return nil, err
	}
	var filters []string
	for _, sub := range subs {
		ok, err := Matches(sub.Filter, topic)
		if err != nil {
			return nil, err
		}
		if ok {
			filters = append(filters, sub.Filter)
		}
	}
	return filters, nil
}

// Clear throws the whole session away, as Clean Start 1 does before
// connecting.
func (s *Session) Clear() error {
	var e internal.Record
	rc := s.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_mqtt_session_clear((*C.weida_mqtt_session)(p), rec(&e)))
	})
	return check(rc, &e)
}

// Close releases the caller's reference; a connection running on the
// session keeps its state.
func (s *Session) Close() error { return s.h.Close() }

func (s *Session) String() string {
	if s.h.Closed() {
		return "Session(closed)"
	}
	return fmt.Sprintf("Session(client_id=%q, in_flight=%d)", s.ClientID(), s.InFlight())
}
