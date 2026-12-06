package zmq

// #include "weida_zmq_go.h"
import "C"

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Multipart is one ZeroMQ message: one or more frames, sent and received
// whole (37/ZMTP's "all frames or none"). A message of no frames does not
// exist (the smallest one is a single empty frame, the envelope delimiter),
// so sending one is ErrInvalidValue before anything reaches C. A send copies
// the frames, so the slices are the caller's again when it returns; a
// received message is the caller's own copy, an empty frame an empty,
// non-nil slice.
type Multipart [][]byte

// Equal reports whether m and other have the same frames.
func (m Multipart) Equal(other Multipart) bool {
	return slices.EqualFunc(m, other, bytes.Equal)
}

func (m Multipart) String() string {
	sizes := make([]string, len(m))
	for i, f := range m {
		sizes[i] = fmt.Sprint(len(f))
	}
	return fmt.Sprintf("zmq.Multipart(%d frame(s), bytes: [%s])", len(m), strings.Join(sizes, ", "))
}

// buildMessage is a C message holding a copy of m's frames, for one call;
// the caller drops it.
func buildMessage(m Multipart) (*C.weida_zmq_message, error) {
	if len(m) == 0 {
		return nil, refused("a message has at least one frame; the smallest one is a single empty frame")
	}
	var out *C.weida_zmq_message
	var e internal.Record
	if err := check(C.go_zmq_message_new(&out, rec(&e)), &e); err != nil {
		return nil, err
	}
	for _, frame := range m {
		rc := C.go_zmq_message_add_frame(out, internal.BytesIn[C.uint8_t](frame), C.size_t(len(frame)), rec(&e))
		if err := check(rc, &e); err != nil {
			C.weida_zmq_message_drop(out)
			return nil, err
		}
	}
	return out, nil
}

// takeMessage copies a C message out and drops it.
func takeMessage(p *C.weida_zmq_message) Multipart {
	defer C.weida_zmq_message_drop(p)
	return readMessage(p)
}

// readMessage copies a C message out.
func readMessage(p *C.weida_zmq_message) Multipart {
	return internal.List(C.weida_zmq_message_len(p), func(i C.size_t) []byte {
		var n C.size_t
		data := C.weida_zmq_message_frame_data(p, i, &n)
		return internal.Bytes(data, n)
	})
}

// withMessage runs f with m as a C message, which it drops after.
func withMessage(m Multipart, f func(*C.weida_zmq_message) error) error {
	msg, err := buildMessage(m)
	if err != nil {
		return err
	}
	defer C.weida_zmq_message_drop(msg)
	return f(msg)
}

// Sent is what a send on a socket type whose mute action is drop (REP,
// ROUTER) did with the message: libzmq returns success for both.
type Sent int

// Queued: the message is in the peer's queue. Dropped: it was thrown away
// because the queue was full, the peer was gone or the routing id unknown;
// nothing will retry it.
const (
	Queued  Sent = C.WEIDA_ZMQ_SENT_QUEUED
	Dropped Sent = C.WEIDA_ZMQ_SENT_DROPPED
)

func (s Sent) String() string {
	switch s {
	case Queued:
		return "queued"
	case Dropped:
		return "dropped"
	}
	return fmt.Sprintf("Sent(%d)", int(s))
}

// Published is what a publish reached: a publisher never blocks, so this is
// the only place the numbers exist.
type Published struct {
	// Delivered counts the subscribers whose queue took a copy.
	Delivered uint64
	// Dropped counts the subscribers that matched but whose queue was full,
	// so their copy was dropped.
	Dropped uint64
	// Unmatched counts the peers whose subscriptions did not match.
	Unmatched uint64
}

// Discarded is what a disconnect threw away, in messages.
type Discarded struct {
	// Outgoing counts the messages queued for the peer and never sent.
	Outgoing uint64
	// Incoming counts the messages received from the peer and never read.
	Incoming uint64
}

// ProxyStatistics are the counters of a device: libzmq's eight of
// zmq_proxy_steerable's STATISTICS reply, and Refused.
type ProxyStatistics struct {
	FrontendMessagesIn  uint64
	FrontendBytesIn     uint64
	FrontendMessagesOut uint64
	FrontendBytesOut    uint64
	BackendMessagesIn   uint64
	BackendBytesIn      uint64
	BackendMessagesOut  uint64
	BackendBytesOut     uint64
	// Refused counts the messages a socket refused with EINVAL, EHOSTUNREACH
	// or EAGAIN, which do not end the device. Not one of libzmq's eight, so
	// a STATISTICS reply does not carry it.
	Refused uint64
}

func statistics(s *C.weida_zmq_proxy_statistics) ProxyStatistics {
	return ProxyStatistics{
		FrontendMessagesIn:  uint64(s.frontend_in_messages),
		FrontendBytesIn:     uint64(s.frontend_in_bytes),
		FrontendMessagesOut: uint64(s.frontend_out_messages),
		FrontendBytesOut:    uint64(s.frontend_out_bytes),
		BackendMessagesIn:   uint64(s.backend_in_messages),
		BackendBytesIn:      uint64(s.backend_in_bytes),
		BackendMessagesOut:  uint64(s.backend_out_messages),
		BackendBytesOut:     uint64(s.backend_out_bytes),
		Refused:             uint64(s.refused),
	}
}

// DecodeProxyStatistics reads the eight frames of a STATISTICS reply off a
// steerable device's control socket; Refused is 0, which the wire form does
// not carry. A message that is not one is the library's refusal.
func DecodeProxyStatistics(reply Multipart) (ProxyStatistics, error) {
	var out C.weida_zmq_proxy_statistics
	err := withMessage(reply, func(m *C.weida_zmq_message) error {
		var e internal.Record
		return check(C.go_zmq_proxy_statistics_decode(m, &out, rec(&e)), &e)
	})
	if err != nil {
		return ProxyStatistics{}, err
	}
	return statistics(&out), nil
}

// The control messages of a steerable device (ProxySteerable), each one
// frame of libzmq's words (weida_zmq_steer_command): PAUSE stops reading both
// data sockets, RESUME reads again, STATISTICS is answered on the control
// socket with the eight counters (DecodeProxyStatistics), TERMINATE ends the
// device.
var (
	ControlPause      = control(C.WEIDA_ZMQ_STEER_PAUSE)
	ControlResume     = control(C.WEIDA_ZMQ_STEER_RESUME)
	ControlTerminate  = control(C.WEIDA_ZMQ_STEER_TERMINATE)
	ControlStatistics = control(C.WEIDA_ZMQ_STEER_STATISTICS)
)

func control(steer C.int) Multipart {
	return Multipart{[]byte(C.GoString(C.weida_zmq_steer_command(steer)))}
}

// SocketType is the socket type a socket announces in its ZMTP READY,
// libzmq's ZMQ_* number.
type SocketType int

// The eleven stable socket types.
const (
	SocketPair   SocketType = C.WEIDA_ZMQ_SOCKET_TYPE_PAIR
	SocketPub    SocketType = C.WEIDA_ZMQ_SOCKET_TYPE_PUB
	SocketSub    SocketType = C.WEIDA_ZMQ_SOCKET_TYPE_SUB
	SocketReq    SocketType = C.WEIDA_ZMQ_SOCKET_TYPE_REQ
	SocketRep    SocketType = C.WEIDA_ZMQ_SOCKET_TYPE_REP
	SocketDealer SocketType = C.WEIDA_ZMQ_SOCKET_TYPE_DEALER
	SocketRouter SocketType = C.WEIDA_ZMQ_SOCKET_TYPE_ROUTER
	SocketPull   SocketType = C.WEIDA_ZMQ_SOCKET_TYPE_PULL
	SocketPush   SocketType = C.WEIDA_ZMQ_SOCKET_TYPE_PUSH
	SocketXPub   SocketType = C.WEIDA_ZMQ_SOCKET_TYPE_XPUB
	SocketXSub   SocketType = C.WEIDA_ZMQ_SOCKET_TYPE_XSUB
)

var socketTypeNames = map[SocketType]string{
	SocketPair: "PAIR", SocketPub: "PUB", SocketSub: "SUB", SocketReq: "REQ", SocketRep: "REP",
	SocketDealer: "DEALER", SocketRouter: "ROUTER", SocketPull: "PULL", SocketPush: "PUSH",
	SocketXPub: "XPUB", SocketXSub: "XSUB",
}

// String is the type's name as ZMTP announces it: "REQ", "DEALER", ...
func (t SocketType) String() string {
	if name, ok := socketTypeNames[t]; ok {
		return name
	}
	return fmt.Sprintf("SocketType(%d)", int(t))
}

// Event is one of libzmq's ZMQ_EVENT_* bits, which a Monitor reports and
// whose mask Monitor takes.
type Event uint16

// The monitor events, libzmq's bits.
const (
	EventConnected               Event = C.WEIDA_ZMQ_EVENT_CONNECTED
	EventConnectDelayed          Event = C.WEIDA_ZMQ_EVENT_CONNECT_DELAYED
	EventConnectRetried          Event = C.WEIDA_ZMQ_EVENT_CONNECT_RETRIED
	EventListening               Event = C.WEIDA_ZMQ_EVENT_LISTENING
	EventBindFailed              Event = C.WEIDA_ZMQ_EVENT_BIND_FAILED
	EventAccepted                Event = C.WEIDA_ZMQ_EVENT_ACCEPTED
	EventAcceptFailed            Event = C.WEIDA_ZMQ_EVENT_ACCEPT_FAILED
	EventClosed                  Event = C.WEIDA_ZMQ_EVENT_CLOSED
	EventCloseFailed             Event = C.WEIDA_ZMQ_EVENT_CLOSE_FAILED
	EventDisconnected            Event = C.WEIDA_ZMQ_EVENT_DISCONNECTED
	EventMonitorStopped          Event = C.WEIDA_ZMQ_EVENT_MONITOR_STOPPED
	EventHandshakeFailedNoDetail Event = C.WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_NO_DETAIL
	EventHandshakeSucceeded      Event = C.WEIDA_ZMQ_EVENT_HANDSHAKE_SUCCEEDED
	EventHandshakeFailedProtocol Event = C.WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL
	EventHandshakeFailedAuth     Event = C.WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_AUTH

	// EventsAll is ZMQ_EVENT_ALL, every event.
	EventsAll Event = C.WEIDA_ZMQ_EVENTS_ALL
)

var eventNames = map[Event]string{
	EventConnected: "CONNECTED", EventConnectDelayed: "CONNECT_DELAYED", EventConnectRetried: "CONNECT_RETRIED",
	EventListening: "LISTENING", EventBindFailed: "BIND_FAILED", EventAccepted: "ACCEPTED",
	EventAcceptFailed: "ACCEPT_FAILED", EventClosed: "CLOSED", EventCloseFailed: "CLOSE_FAILED",
	EventDisconnected: "DISCONNECTED", EventMonitorStopped: "MONITOR_STOPPED",
	EventHandshakeFailedNoDetail: "HANDSHAKE_FAILED_NO_DETAIL", EventHandshakeSucceeded: "HANDSHAKE_SUCCEEDED",
	EventHandshakeFailedProtocol: "HANDSHAKE_FAILED_PROTOCOL", EventHandshakeFailedAuth: "HANDSHAKE_FAILED_AUTH",
}

// String is libzmq's name of the event without its ZMQ_EVENT_ prefix:
// "CONNECTED", "ACCEPTED", ...; "EVENT_0x..." for a bit libzmq has no name
// for.
func (ev Event) String() string {
	if name, ok := eventNames[ev]; ok {
		return name
	}
	return fmt.Sprintf("EVENT_%#x", uint16(ev))
}

// MonitorEvent is one connection-lifecycle event, typed.
type MonitorEvent struct {
	// ID is the ZMQ_EVENT_* bit.
	ID Event
	// Endpoint is the endpoint the event is about, as the application named
	// it; "" for EventMonitorStopped.
	Endpoint string
	// Reason is why it failed, for the events that are failures, in words
	// where libzmq's wire form carries a number; "" otherwise.
	Reason string
	// Value is libzmq's value field: the reconnect interval in milliseconds
	// for EventConnectRetried, 0 elsewhere.
	Value uint32
}

// Name is libzmq's name of the event without its prefix (Event.String).
func (ev MonitorEvent) Name() string { return ev.ID.String() }

func (ev MonitorEvent) String() string {
	if ev.Reason == "" {
		return fmt.Sprintf("zmq.MonitorEvent(%s %s)", ev.Name(), ev.Endpoint)
	}
	return fmt.Sprintf("zmq.MonitorEvent(%s %s: %s)", ev.Name(), ev.Endpoint, ev.Reason)
}

// takeEvent copies an event out and drops it.
func takeEvent(p *C.weida_zmq_monitor_event) MonitorEvent {
	defer C.weida_zmq_monitor_event_drop(p)
	var n C.size_t
	endpoint := C.weida_zmq_monitor_event_endpoint(p, &n)
	ev := MonitorEvent{ID: Event(C.weida_zmq_monitor_event_id(p)), Endpoint: internal.String(endpoint, n)}
	reason := C.weida_zmq_monitor_event_reason(p, &n)
	ev.Reason = internal.String(reason, n)
	ev.Value = uint32(C.weida_zmq_monitor_event_value(p))
	return ev
}

// DecodeMonitorEvent reads libzmq's two-frame form of an event (the event
// id and the value, then the endpoint), what a PAIR socket ServePair writes
// to delivers. A message that is not one is the library's refusal.
func DecodeMonitorEvent(m Multipart) (MonitorEvent, error) {
	var out *C.weida_zmq_monitor_event
	err := withMessage(m, func(msg *C.weida_zmq_message) error {
		var e internal.Record
		return check(C.go_zmq_monitor_event_decode(msg, &out, rec(&e)), &e)
	})
	if err != nil {
		return MonitorEvent{}, err
	}
	return takeEvent(out), nil
}

// The library's defaults and limits (docs/c/zmq.md, "Constants"). Two
// defaults deliberately differ from libzmq's: the close budget (ZMQ_LINGER)
// is finite, and ZMQ_MAXMSGSIZE is bounded.
const (
	DefaultCloseBudget          time.Duration = C.WEIDA_ZMQ_DEFAULT_CLOSE_BUDGET_MS * time.Millisecond
	DefaultMaxMessageSize                     = C.WEIDA_ZMQ_DEFAULT_MAX_MESSAGE_SIZE
	DefaultMaxSockets                         = C.WEIDA_ZMQ_DEFAULT_MAX_SOCKETS
	DefaultReconnectIvl         time.Duration = C.WEIDA_ZMQ_DEFAULT_RECONNECT_IVL_MS * time.Millisecond
	DefaultHandshakeIvl         time.Duration = C.WEIDA_ZMQ_DEFAULT_HANDSHAKE_IVL_MS * time.Millisecond
	DefaultBacklog                            = C.WEIDA_ZMQ_DEFAULT_BACKLOG
	DefaultMaxResolvedAddresses               = C.WEIDA_ZMQ_DEFAULT_MAX_RESOLVED_ADDRESSES
	DefaultMaxPeers                           = C.WEIDA_ZMQ_DEFAULT_MAX_PEERS
	DefaultMaxMessageFrames                   = C.WEIDA_ZMQ_DEFAULT_MAX_MESSAGE_FRAMES
	DefaultSndHWM                             = C.WEIDA_ZMQ_DEFAULT_SNDHWM
	DefaultRcvHWM                             = C.WEIDA_ZMQ_DEFAULT_RCVHWM
	DefaultQueueBytes                         = C.WEIDA_ZMQ_DEFAULT_QUEUE_BYTES
	DefaultMaxSubscriptions                   = C.WEIDA_ZMQ_DEFAULT_MAX_SUBSCRIPTIONS
	DefaultMaxSubscriptionBytes               = C.WEIDA_ZMQ_DEFAULT_MAX_SUBSCRIPTION_BYTES
	MaxHeartbeatTTL             time.Duration = C.WEIDA_ZMQ_MAX_HEARTBEAT_TTL_MS * time.Millisecond
	MaxTCPKeepaliveSecs                       = C.WEIDA_ZMQ_MAX_TCP_KEEPALIVE_SECS
	MaxTCPKeepaliveCnt                        = C.WEIDA_ZMQ_MAX_TCP_KEEPALIVE_CNT
	MaxZapDomainBytes                         = C.WEIDA_ZMQ_MAX_ZAP_DOMAIN_BYTES
	MaxRoutingIDBytes                         = C.WEIDA_ZMQ_MAX_ROUTING_ID_BYTES
	MaxInprocNameBytes                        = C.WEIDA_ZMQ_MAX_INPROC_NAME_BYTES
	MaxIPCEndpointBytes                       = C.WEIDA_ZMQ_MAX_IPC_ENDPOINT_BYTES
	UpstreamShareDivisor                      = C.WEIDA_ZMQ_UPSTREAM_SHARE_DIVISOR
	UpstreamShareFloor                        = C.WEIDA_ZMQ_UPSTREAM_SHARE_FLOOR
	CookieLifetime              time.Duration = C.WEIDA_ZMQ_COOKIE_LIFETIME_MS * time.Millisecond
	CurveKeyLen                               = C.WEIDA_ZMQ_CURVE_KEY_LEN
	CurveKeyTextLen                           = C.WEIDA_ZMQ_CURVE_KEY_TEXT_LEN
	SubscribePrefix                           = C.WEIDA_ZMQ_SUBSCRIBE_PREFIX
	CancelPrefix                              = C.WEIDA_ZMQ_CANCEL_PREFIX
	MonitorCapacity                           = C.WEIDA_ZMQ_MONITOR_CAPACITY
)

// cString is s as a C string for one call; a NUL in it is ErrInval naming
// the argument.
func cString(name, s string) (*C.char, error) {
	return internal.CStringArg[C.char](lib, name, s)
}

// endpointText copies an endpoint handle's text out and drops it.
func endpointText(p *C.weida_zmq_endpoint) string {
	defer C.weida_zmq_endpoint_drop(p)
	var n C.size_t
	text := C.weida_zmq_endpoint_text(p, &n)
	return internal.String(text, n)
}

// byteList copies a byte list out and drops it.
func byteList(p *C.weida_zmq_byte_list) [][]byte {
	defer C.weida_zmq_byte_list_drop(p)
	return internal.List(C.weida_zmq_byte_list_len(p), func(i C.size_t) []byte {
		var n C.size_t
		data := C.weida_zmq_byte_list_at(p, i, &n)
		return internal.Bytes(data, n)
	})
}

// bytesArg is b for a C call that reads it for that call, and its length.
func bytesArg(b []byte) (*C.uint8_t, C.size_t) {
	return internal.BytesIn[C.uint8_t](b), C.size_t(len(b))
}
