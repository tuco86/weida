package mqtt

// #include "weida_mqtt_go.h"
import "C"

import (
	"context"
	"fmt"
	"sync"
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Client is the application's end of one connection: its operations,
// each waiting for its acknowledgement, and what the server declared in
// CONNACK, copied out when the connection was made (it does not change
// while the connection lives, and reading it never waits on an operation
// in progress).
//
// Closing the client closes its authenticator, and every operation waiting
// on it returns ErrClosed. A canceled operation is dropped: a publish not
// yet on the wire is withdrawn, one on the wire is session state and runs
// to its end, retransmitted on the next connection; the caller only stops
// waiting.
type Client struct {
	h    internal.Handle
	auth *Authenticator

	clientID            string
	sessionPresent      bool
	isEncrypted         bool
	keepAlive           time.Duration
	resumption          Resumption
	responseInformation *string
	server              ServerLimits

	mu      sync.Mutex
	session *Session
}

func dropClient(p unsafe.Pointer) { C.weida_mqtt_client_drop((*C.weida_mqtt_client)(p)) }

// Resumption is what became of the session at the CONNACK.
type Resumption int

// Resumed: the server had the session and this client resumed it. Fresh:
// a new session. Discarded: the client held a session the server no
// longer had, so it was discarded.
const (
	Resumed   Resumption = C.WEIDA_MQTT_RESUMPTION_RESUMED
	Fresh     Resumption = C.WEIDA_MQTT_RESUMPTION_FRESH
	Discarded Resumption = C.WEIDA_MQTT_RESUMPTION_DISCARDED
)

func (r Resumption) String() string {
	switch r {
	case Resumed:
		return "resumed"
	case Fresh:
		return "fresh"
	case Discarded:
		return "discarded"
	}
	return fmt.Sprintf("Resumption(%d)", int(r))
}

// newClient tracks a connected client, copies out its declarations and
// takes the authenticator for the connection's lifetime.
func newClient(p *C.weida_mqtt_client, session *Session, auth *Authenticator) (*Client, error) {
	c := &Client{auth: auth, session: session}
	internal.Track(c, &c.h, unsafe.Pointer(p), dropClient)
	if auth != nil {
		c.h.Attach(&auth.h)
	}
	var n C.size_t
	id := C.weida_mqtt_client_client_id(p, &n)
	c.clientID = internal.String(id, n)
	c.sessionPresent = C.weida_mqtt_client_session_present(p) == 1
	c.isEncrypted = C.weida_mqtt_client_is_encrypted(p) == 1
	var us C.uint64_t
	if C.weida_mqtt_client_keep_alive_us(p, &us) == 1 {
		c.keepAlive = micros(us)
	}
	c.resumption = Resumption(C.weida_mqtt_client_resumption(p))
	information := C.weida_mqtt_client_response_information(p, &n)
	c.responseInformation = internal.OptString(information, n)
	var limits *C.weida_mqtt_server_limits
	var e internal.Record
	if err := check(C.go_mqtt_client_server_limits(p, &limits, rec(&e)), &e); err != nil {
		c.Close()
		return nil, err
	}
	c.server = copyServerLimits(limits)
	C.weida_mqtt_server_limits_drop(limits)
	return c, nil
}

// ClientID is the Client Identifier in force: the one sent, or the one the
// server assigned to an empty one ([MQTT-3.1.3-6]).
func (c *Client) ClientID() string { return c.clientID }

// SessionPresent is the CONNACK's Session Present.
func (c *Client) SessionPresent() bool { return c.sessionPresent }

// IsEncrypted reports whether the transport is TLS: the User Name, the
// Password and the Authentication Data travel in the CONNECT, so this is
// what protected them.
func (c *Client) IsEncrypted() bool { return c.isEncrypted }

// KeepAlive is the keep-alive interval in force, the client's or the
// server's Server Keep Alive where it sent one ([MQTT-3.2.2-21]); 0 when
// the mechanism is off.
func (c *Client) KeepAlive() time.Duration { return c.keepAlive }

// Resumption is what became of the session at the CONNACK.
func (c *Client) Resumption() Resumption { return c.resumption }

// ResponseInformation is the CONNACK's Response Information, false when
// the server offered none.
func (c *Client) ResponseInformation() (string, bool) {
	if c.responseInformation == nil {
		return "", false
	}
	return *c.responseInformation, true
}

// Server is everything the server declared in CONNACK, the protocol's
// defaults applied to what it left out.
func (c *Client) Server() ServerLimits { return c.server }

// ResponseTopic is a Response Topic under the namespace the server offered
// (Response Information, which ConnectOptions.RequestResponseInformation
// asks for) with suffix, and false where it offered none: without it there
// is no way to learn which topics this client may reply on, and inventing
// one would invent a namespace the server never granted. ErrInvalidTopic
// for a suffix that makes no Topic Name.
func (c *Client) ResponseTopic(suffix string) (string, bool, error) {
	s, err := cString("suffix", suffix)
	if err != nil {
		return "", false, err
	}
	defer internal.Free(s)
	var out *C.weida_mqtt_text
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_mqtt_client_response_topic((*C.weida_mqtt_client)(p), s, &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil || rc == 0 {
		return "", false, err
	}
	defer C.weida_mqtt_text_drop(out)
	var n C.size_t
	text := C.weida_mqtt_text_data(out, &n)
	return internal.String(text, n), true, nil
}

// Session is the session this connection runs on: the one given to
// ConnectSession, or the connection's own, a handle sharing its state,
// which a later ConnectSession resumes. The same *Session on every call.
func (c *Client) Session() (*Session, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.session != nil {
		return c.session, nil
	}
	var out *C.weida_mqtt_session
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_mqtt_client_session((*C.weida_mqtt_client)(p), &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	c.session = trackSession(out)
	return c.session, nil
}

// Subscriptions is the session's mirror of its subscriptions
// (Session.Subscriptions).
func (c *Client) Subscriptions() ([]SubscriptionRecord, error) {
	var out *C.weida_mqtt_subscriptions
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_mqtt_client_subscriptions((*C.weida_mqtt_client)(p), &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	return copySubscriptions(out), nil
}

// Publish publishes m, which is copied, and returns when the hop certified
// what it is going to: QoS 0 at once (Sent), QoS 1 on the PUBACK
// (Acknowledged), QoS 2 on the PUBCOMP (Complete) or early on a PUBREC of
// 0x80 or above (Refused, which is no error). A spent send quota stalls
// the publish rather than exceeding it ([MQTT-4.9.0-2]). A QoS or RETAIN
// the server declared unavailable is refused before the wire with the Kind
// of the code it would have sent (KindRetainNotSupported, ...).
func (c *Client) Publish(ctx context.Context, m *Message) (Completion, error) {
	msg, err := m.build()
	if err != nil {
		return Completion{}, err
	}
	var op *C.weida_mqtt_client_publish_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_mqtt_client_publish((*C.weida_mqtt_client)(p), msg, &op, rec(&e)))
	})
	dropMessage(msg)
	if err := check(rc, &e); err != nil {
		return Completion{}, err
	}
	defer C.weida_mqtt_client_publish_op_drop(op)
	var kind, reason C.int
	err = lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_mqtt_client_publish_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int {
			return int(C.go_mqtt_client_publish_op_wait(op, &kind, &reason, rec(e)))
		})
	if err != nil {
		return Completion{}, err
	}
	return Completion{Kind: CompletionKind(kind), ReasonCode: int(reason)}, nil
}

// Subscribe subscribes and returns on the SUBACK with one code per filter,
// in the order the filters were sent ([MQTT-3.9.3-1]): 0, 1 or 2 the
// granted maximum QoS, which may be less than asked for, 0x80 and above a
// refusal of that filter, which leaves the others granted. A filter the
// grammar forbids is refused before the wire (ErrInvalidTopic), and so is
// a SUBSCRIBE of no filter (ErrConfiguration).
func (c *Client) Subscribe(ctx context.Context, subscriptions ...Subscription) ([]byte, error) {
	return c.subscribe(ctx, -1, subscriptions)
}

// SubscribeWith is Subscribe with the Subscription Identifier id, which
// comes back on every delivery the filters cause ([MQTT-3.3.4-4]); 1 to
// 268,435,455, anything else is refused before the wire.
func (c *Client) SubscribeWith(ctx context.Context, id uint32, subscriptions ...Subscription) ([]byte, error) {
	return c.subscribe(ctx, int64(id), subscriptions)
}

func (c *Client) subscribe(ctx context.Context, id int64, subscriptions []Subscription) ([]byte, error) {
	subs := make([]*C.weida_mqtt_subscription, 0, len(subscriptions))
	defer func() {
		for _, s := range subs {
			dropSubscription(s)
		}
	}()
	for _, s := range subscriptions {
		built, err := s.build()
		if err != nil {
			return nil, err
		}
		subs = append(subs, built)
	}
	var array **C.weida_mqtt_subscription
	if len(subs) > 0 {
		array = &subs[0]
	}
	var op *C.weida_mqtt_client_subscribe_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		if id < 0 {
			return int(C.go_mqtt_client_subscribe((*C.weida_mqtt_client)(p), array, C.size_t(len(subs)), &op, rec(&e)))
		}
		return int(C.go_mqtt_client_subscribe_with((*C.weida_mqtt_client)(p), array, C.size_t(len(subs)), C.int64_t(id), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	defer C.weida_mqtt_client_subscribe_op_drop(op)
	var codes *C.weida_mqtt_reason_codes
	err := lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_mqtt_client_subscribe_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_mqtt_client_subscribe_op_wait(op, &codes, rec(e))) })
	if err != nil {
		return nil, err
	}
	return copyCodes(codes), nil
}

// Unsubscribe unsubscribes and returns on the UNSUBACK with one code per
// filter; 0x11 No subscription existed is a success. A server that answers
// with another number of codes than filters is ErrAcknowledgementLength
// Mismatch rather than a guess at which code is whose.
func (c *Client) Unsubscribe(ctx context.Context, filters ...string) ([]byte, error) {
	cs, err := internal.CStrings[C.char](lib, filters)
	if err != nil {
		return nil, lib.Fail(internal.EINVAL, "a filter holds a NUL byte")
	}
	defer internal.FreeAll(cs)
	var array **C.char
	if len(cs) > 0 {
		array = &cs[0]
	}
	var op *C.weida_mqtt_client_unsubscribe_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_mqtt_client_unsubscribe((*C.weida_mqtt_client)(p), array, C.size_t(len(cs)), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	defer C.weida_mqtt_client_unsubscribe_op_drop(op)
	var codes *C.weida_mqtt_reason_codes
	err = lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_mqtt_client_unsubscribe_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_mqtt_client_unsubscribe_op_wait(op, &codes, rec(e))) })
	if err != nil {
		return nil, err
	}
	return copyCodes(codes), nil
}

// Disconnect sends a DISCONNECT of NormalDisconnection, which tells the
// server to discard the Will ([MQTT-3.14.4-3]), and closes the
// connection; the events end in order after it.
func (c *Client) Disconnect(ctx context.Context) error {
	var op *C.weida_mqtt_client_disconnect_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_mqtt_client_disconnect((*C.weida_mqtt_client)(p), C.int(NormalDisconnection), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return err
	}
	return c.waitDisconnect(ctx, op)
}

// DisconnectOptions are what a DISCONNECT may say beyond its default.
type DisconnectOptions struct {
	// ReasonCode is the DISCONNECT's code: NormalDisconnection, or
	// DisconnectWithWillMessage, which asks the server to publish the Will
	// anyway; a byte that is no DISCONNECT code is refused before anything
	// starts.
	ReasonCode byte
	// SessionExpiry revises the Session Expiry Interval at close
	// (3.14.2.2.2), nil leaves it; 0 is what a client that is finished
	// says, so a session it will not return to is not orphaned.
	SessionExpiry *time.Duration
}

// DisconnectWith is Disconnect saying what o says.
func (c *Client) DisconnectWith(ctx context.Context, o DisconnectOptions) error {
	if _, ok := disconnectKinds[int(o.ReasonCode)]; !ok {
		return lib.Fail(internal.EINVAL, fmt.Sprintf("0x%02X is not a DISCONNECT reason code (3.14.2.1)", o.ReasonCode))
	}
	expiry, err := optionalMillis("SessionExpiry", o.SessionExpiry)
	if err != nil {
		return err
	}
	var op *C.weida_mqtt_client_disconnect_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_mqtt_client_disconnect_with((*C.weida_mqtt_client)(p), C.int(o.ReasonCode), C.int64_t(expiry), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return err
	}
	return c.waitDisconnect(ctx, op)
}

func (c *Client) waitDisconnect(ctx context.Context, op *C.weida_mqtt_client_disconnect_op) error {
	defer C.weida_mqtt_client_disconnect_op_drop(op)
	return lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_mqtt_client_disconnect_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_mqtt_client_disconnect_op_wait(op, rec(e))) })
}

// Ping sends a PINGREQ now, whatever the keep-alive timer thinks, and
// returns on the PINGRESP.
func (c *Client) Ping(ctx context.Context) error {
	var op *C.weida_mqtt_client_ping_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_mqtt_client_ping((*C.weida_mqtt_client)(p), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return err
	}
	defer C.weida_mqtt_client_ping_op_drop(op)
	return lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_mqtt_client_ping_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_mqtt_client_ping_op_wait(op, rec(e))) })
}

// Reauthenticate re-authenticates on the live connection
// ([MQTT-4.12.1-1]), asking the connection's authenticator again; its first
// request is a Challenge with no data. ErrConfiguration where the
// connection named no AuthenticationMethod; ErrAuthenticationFailed, with
// the authenticator's Cause, when a round is refused, which closes the
// connection ([MQTT-4.12.1-2]).
func (c *Client) Reauthenticate(ctx context.Context) error {
	var op *C.weida_mqtt_client_reauthenticate_op
	var e internal.Record
	rc := c.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_mqtt_client_reauthenticate((*C.weida_mqtt_client)(p), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return err
	}
	defer C.weida_mqtt_client_reauthenticate_op_drop(op)
	err := lib.Wait(ctx, &c.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_mqtt_client_reauthenticate_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_mqtt_client_reauthenticate_op_wait(op, rec(e))) })
	return c.auth.caused(err)
}

// Close releases the client and its authenticator; every operation
// waiting on it returns ErrClosed. Disconnect first for an orderly end.
func (c *Client) Close() error { return c.h.Close() }

func (c *Client) String() string {
	return fmt.Sprintf("Client(client_id=%q, session_present=%t)", c.clientID, c.sessionPresent)
}
