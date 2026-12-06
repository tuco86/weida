package nats

// #include "weida_nats_go.h"
import "C"

import (
	"fmt"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// The constants of the Python package (NO_RESPONDERS, DEFAULT_PORT,
// INBOX_PREFIX) and the library's defaults and bounds, all from
// weida_nats.h but the inbox prefix.
const (
	// NoResponders is the NATS/1.0 status of the fast no-responder answer,
	// which Message.Status carries.
	NoResponders = C.WEIDA_NATS_NO_RESPONDERS_STATUS
	// DefaultPort is the IANA port of the NATS client protocol; TLS
	// upgrades the connection in place on the same port.
	DefaultPort = C.WEIDA_NATS_PORT
	// InboxPrefix is what an inbox subject starts with unless
	// ConnectOptions.InboxPrefix says otherwise; the library exports no
	// constant for it (cbindgen emits no string constant).
	InboxPrefix = "_INBOX."

	DefaultPingInterval          = C.WEIDA_NATS_DEFAULT_PING_INTERVAL_MS * time.Millisecond
	DefaultMaxPingsOut           = C.WEIDA_NATS_DEFAULT_MAX_PINGS_OUT
	DefaultMaxSubscriptions      = C.WEIDA_NATS_DEFAULT_MAX_SUBSCRIPTIONS
	DefaultMaxPendingRequests    = C.WEIDA_NATS_DEFAULT_MAX_PENDING_REQUESTS
	DefaultSubscriptionQueue     = C.WEIDA_NATS_DEFAULT_SUBSCRIPTION_QUEUE
	DefaultMaxQueuedBytes        = C.WEIDA_NATS_DEFAULT_MAX_QUEUED_BYTES
	DefaultOutgoingQueue         = C.WEIDA_NATS_DEFAULT_OUTGOING_QUEUE
	DefaultRefusalQueue          = C.WEIDA_NATS_DEFAULT_REFUSAL_QUEUE
	MaxRefusalQueue              = C.WEIDA_NATS_MAX_REFUSAL_QUEUE
	DefaultHandshakeTimeout      = C.WEIDA_NATS_DEFAULT_HANDSHAKE_TIMEOUT_MS * time.Millisecond
	DefaultWriteTimeout          = C.WEIDA_NATS_DEFAULT_WRITE_TIMEOUT_MS * time.Millisecond
	DefaultMaxResolvedAddresses  = C.WEIDA_NATS_DEFAULT_MAX_RESOLVED_ADDRESSES
	DefaultMaxConnectURLs        = C.WEIDA_NATS_DEFAULT_MAX_CONNECT_URLS
	DefaultMaxHeaderEntries      = C.WEIDA_NATS_DEFAULT_MAX_HEADER_ENTRIES
	DefaultMaxInboundPayload     = C.WEIDA_NATS_DEFAULT_MAX_INBOUND_PAYLOAD
	DefaultMaxInfoLine           = C.WEIDA_NATS_DEFAULT_MAX_INFO_LINE
	DefaultMaxInboundControlLine = C.WEIDA_NATS_DEFAULT_MAX_INBOUND_CONTROL_LINE
	DefaultMaxControlLine        = C.WEIDA_NATS_DEFAULT_MAX_CONTROL_LINE

	// The subject grammar's three bytes: the token separator, the
	// single-token wildcard and the trailing-tokens wildcard.
	SubjectSeparator = C.WEIDA_NATS_SUBJECT_SEPARATOR
	SubjectMatchOne  = C.WEIDA_NATS_SUBJECT_MATCH_ONE
	SubjectMatchMany = C.WEIDA_NATS_SUBJECT_MATCH_MANY
)

// Header is one `name: value` entry of a header block. A block is a list
// and not a map: a name may repeat with different values, and case is kept
// between publisher and receiver.
type Header struct {
	Name, Value string
}

// Message is one delivered message, copied out of the library when it
// arrived: holding one pins nothing of the connection.
type Message struct {
	// Subject is the literal subject it was published on, not the pattern
	// that matched it: the exact octets, which need not be UTF-8 (a Go
	// string holds them unchanged; utf8.ValidString tells).
	Subject string
	// SID is the subscription this copy was delivered to: two
	// subscriptions of one connection that match one publication each get
	// a copy.
	SID uint64
	// ReplyTo is where the publisher listens for a response, nil for none:
	// a responder publishes its answer there.
	ReplyTo *string
	// Payload is exactly as long as the control line declared; empty, not
	// nil, for an empty one.
	Payload []byte
	// Headers is the header block in order, duplicates kept; nil when the
	// message arrived as MSG rather than HMSG, empty (not nil) for a block
	// of no entries, the ordinary shape of a no-responder answer.
	Headers []Header
	// Status is the NATS/1.0 status the block carried, -1 for none;
	// Description the text after it, nil for none.
	Status      int
	Description *string
	// IsNoResponders reports the no-responder answer to a request (a
	// status of NoResponders).
	IsNoResponders bool
}

// Header is the value of the first entry named name, and false when there
// is none; with ignoreCase the case of ASCII letters does not matter
// (weida_nats_header_block_find, a search of Headers).
func (m *Message) Header(name string, ignoreCase bool) (string, bool) {
	for _, h := range m.Headers {
		if h.Name == name || ignoreCase && equalFoldASCII(h.Name, name) {
			return h.Value, true
		}
	}
	return "", false
}

func equalFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range len(a) {
		x, y := a[i], b[i]
		if 'A' <= x && x <= 'Z' {
			x += 'a' - 'A'
		}
		if 'A' <= y && y <= 'Z' {
			y += 'a' - 'A'
		}
		if x != y {
			return false
		}
	}
	return true
}

func (m *Message) String() string {
	status := ""
	if m.Status >= 0 {
		status = fmt.Sprintf(", status=%d", m.Status)
	}
	return fmt.Sprintf("Message(subject=%q, sid=%d, %d octets%s)", m.Subject, m.SID, len(m.Payload), status)
}

// takeMessage copies a message out and drops it.
func takeMessage(p *C.weida_nats_message) (*Message, error) {
	defer C.weida_nats_message_drop(p)
	var sid C.uint64_t
	var e internal.Record
	if err := check(C.go_nats_message_sid(p, &sid, rec(&e)), &e); err != nil {
		return nil, err
	}
	m := &Message{
		SID:            uint64(sid),
		Status:         int(C.weida_nats_message_status(p)),
		IsNoResponders: C.weida_nats_message_is_no_responders(p) == 1,
	}
	var n C.size_t
	subject := C.weida_nats_message_subject(p, &n)
	m.Subject = internal.String(subject, n)
	reply := C.weida_nats_message_reply_to(p, &n)
	m.ReplyTo = internal.OptString(reply, n)
	payload := C.weida_nats_message_payload(p, &n)
	m.Payload = internal.Bytes(payload, n)
	var block *C.weida_nats_header_block
	rc := C.go_nats_message_headers(p, &block, rec(&e))
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	if rc == 1 {
		m.Headers, m.Description = copyBlock(block)
		C.weida_nats_header_block_drop(block)
	}
	return m, nil
}

// copyBlock is a received header block's entries, in order, and its
// description.
func copyBlock(b *C.weida_nats_header_block) ([]Header, *string) {
	headers := internal.List(C.weida_nats_header_block_len(b), func(i C.size_t) Header {
		var n C.size_t
		name := C.weida_nats_header_block_name_at(b, i, &n)
		h := Header{Name: internal.String(name, n)}
		value := C.weida_nats_header_block_value_at(b, i, &n)
		h.Value = internal.String(value, n)
		return h
	})
	if headers == nil {
		headers = []Header{}
	}
	var n C.size_t
	description := C.weida_nats_header_block_description(b, &n)
	return headers, internal.OptString(description, n)
}

// takeReplies copies the messages of a scatter-gather out, in the order
// they arrived, and drops the list.
func takeReplies(r *C.weida_nats_replies) ([]*Message, error) {
	defer C.weida_nats_replies_drop(r)
	count := C.weida_nats_replies_len(r)
	messages := make([]*Message, 0, int(count))
	for i := range count {
		var out *C.weida_nats_message
		var e internal.Record
		if err := check(C.go_nats_replies_at(r, i, &out, rec(&e)), &e); err != nil {
			return nil, err
		}
		m, err := takeMessage(out)
		if err != nil {
			return nil, err
		}
		messages = append(messages, m)
	}
	return messages, nil
}

// RemoteInfo is the server's INFO as the connection understands it: a
// snapshot of the latest one, handshake or asynchronous. A later INFO
// merges into what the connection holds rather than replacing it, so a
// topology notice that names no max_payload does not change one; a
// snapshot taken before does not move.
type RemoteInfo struct {
	// The strings the server sent, nil for one it did not.
	ServerID, ServerName, Version, Host, Nonce *string
	// Proto is the protocol level; 1 and above permits echo and
	// asynchronous INFO.
	Proto uint64
	// Port is the port the server listens on, nil when it sent none.
	Port *uint64
	// MaxPayload is the largest payload the server accepts from this
	// client, the bound every publish is checked against.
	MaxPayload                                       uint64
	Headers, AuthRequired, TLSRequired, TLSAvailable bool
	TLSVerify, LameDuck                              bool
	// ConnectURLs are the servers a client can connect to, at most
	// ConnectOptions.MaxConnectURLs of them: what a reconnect policy needs,
	// which is the caller's.
	ConnectURLs []string
}

func (i *RemoteInfo) String() string {
	name := "?"
	if i.ServerName != nil {
		name = *i.ServerName
	}
	lameDuck := ""
	if i.LameDuck {
		lameDuck = ", lame_duck"
	}
	return fmt.Sprintf("RemoteInfo(server=%q, max_payload=%d, headers=%t%s)", name, i.MaxPayload, i.Headers, lameDuck)
}

// takeInfo copies an info out and drops it.
func takeInfo(p *C.weida_nats_info) *RemoteInfo {
	defer C.weida_nats_info_drop(p)
	optional := func(get func(*C.weida_nats_info, *C.size_t) *C.char) *string {
		var n C.size_t
		s := get(p, &n)
		return internal.OptString(s, n)
	}
	i := &RemoteInfo{
		ServerID:     optional(func(p *C.weida_nats_info, n *C.size_t) *C.char { return C.weida_nats_info_server_id(p, n) }),
		ServerName:   optional(func(p *C.weida_nats_info, n *C.size_t) *C.char { return C.weida_nats_info_server_name(p, n) }),
		Version:      optional(func(p *C.weida_nats_info, n *C.size_t) *C.char { return C.weida_nats_info_version(p, n) }),
		Host:         optional(func(p *C.weida_nats_info, n *C.size_t) *C.char { return C.weida_nats_info_host(p, n) }),
		Nonce:        optional(func(p *C.weida_nats_info, n *C.size_t) *C.char { return C.weida_nats_info_nonce(p, n) }),
		Proto:        uint64(C.weida_nats_info_proto(p)),
		MaxPayload:   uint64(C.weida_nats_info_max_payload(p)),
		Headers:      C.weida_nats_info_headers(p) == 1,
		AuthRequired: C.weida_nats_info_auth_required(p) == 1,
		TLSRequired:  C.weida_nats_info_tls_required(p) == 1,
		TLSAvailable: C.weida_nats_info_tls_available(p) == 1,
		TLSVerify:    C.weida_nats_info_tls_verify(p) == 1,
		LameDuck:     C.weida_nats_info_lame_duck(p) == 1,
	}
	var port C.uint64_t
	if C.weida_nats_info_port(p, &port) == 1 {
		v := uint64(port)
		i.Port = &v
	}
	i.ConnectURLs = internal.List(C.weida_nats_info_connect_url_count(p), func(index C.size_t) string {
		var n C.size_t
		url := C.weida_nats_info_connect_url_at(p, index, &n)
		return internal.String(url, n)
	})
	return i
}

// StateKind is where a connection is: one of three, and no fourth. NATS has
// no CLOSE verb, so ending a connection is ending the transport.
type StateKind int

// Connected: the handshake finished and the connection is usable. Closed:
// the transport was closed on purpose. Failed: the connection failed, and
// State.Why says why.
const (
	StateConnected StateKind = C.WEIDA_NATS_STATE_CONNECTED
	StateClosed    StateKind = C.WEIDA_NATS_STATE_CLOSED
	StateFailed    StateKind = C.WEIDA_NATS_STATE_FAILED
)

// String is the Python package's State.name.
func (k StateKind) String() string {
	switch k {
	case StateConnected:
		return "connected"
	case StateClosed:
		return "closed"
	case StateFailed:
		return "failed"
	}
	return fmt.Sprintf("StateKind(%d)", int(k))
}

// State is where a connection is, a snapshot. A connection that failed
// keeps the reason as long as it lives.
type State struct {
	Kind StateKind
	// Why is the reason of a failed connection, "" for the other kinds.
	Why string
}

// IsUsable reports whether anything further can be sent.
func (s State) IsUsable() bool { return s.Kind == StateConnected }

func (s State) String() string {
	if s.Kind == StateFailed {
		return "failed: " + s.Why
	}
	return s.Kind.String()
}

// takeState copies a state out and drops it.
func takeState(p *C.weida_nats_state) State {
	defer C.weida_nats_state_drop(p)
	s := State{Kind: StateKind(C.weida_nats_state_kind(p))}
	var n C.size_t
	why := C.weida_nats_state_message(p, &n)
	s.Why = internal.String(why, n)
	return s
}

// RefusalKind is what a refused operation was refused for.
type RefusalKind int

// PermissionViolation: the user may not publish to or subscribe to a
// subject. InvalidSubject: the server found a subject malformed.
// SubscriptionLimit: the server's subscription limit. Unknown: a sentence
// this package has no name for (the library's kind is non-exhaustive).
const (
	RefusalPermissionViolation RefusalKind = C.WEIDA_NATS_REFUSAL_PERMISSION_VIOLATION
	RefusalInvalidSubject      RefusalKind = C.WEIDA_NATS_REFUSAL_INVALID_SUBJECT
	RefusalSubscriptionLimit   RefusalKind = C.WEIDA_NATS_REFUSAL_SUBSCRIPTION_LIMIT
	RefusalUnknown             RefusalKind = C.WEIDA_NATS_REFUSAL_UNKNOWN
)

// refusalKind is the kind of the library's value, RefusalUnknown for one
// this package does not know (Python's RefusalKind._missing_).
func refusalKind(v int) RefusalKind {
	switch k := RefusalKind(v); k {
	case RefusalPermissionViolation, RefusalInvalidSubject, RefusalSubscriptionLimit:
		return k
	}
	return RefusalUnknown
}

// String is the Python package's RefusalKind member name.
func (k RefusalKind) String() string {
	switch k {
	case RefusalPermissionViolation:
		return "PERMISSION_VIOLATION"
	case RefusalInvalidSubject:
		return "INVALID_SUBJECT"
	case RefusalSubscriptionLimit:
		return "SUBSCRIPTION_LIMIT"
	}
	return "UNKNOWN"
}

// Refusal is an -ERR the server sent and kept the connection open after: a
// publish or subscription outside the user's permissions, a malformed
// subject, the subscription limit. The call that caused it returned long
// ago, which is why this is where an application learns that a publish was
// not accepted.
type Refusal struct {
	Kind RefusalKind
	// Subject is the subject the server's sentence names, nil when it
	// names none.
	Subject *string
	// Reason is the server's own sentence, without the quotes that delimit
	// it on the wire.
	Reason string
}

func (r *Refusal) String() string {
	subject := "None"
	if r.Subject != nil {
		subject = fmt.Sprintf("%q", *r.Subject)
	}
	return fmt.Sprintf("Refusal(%s, subject=%s, reason=%q)", r.Kind, subject, r.Reason)
}

// takeRefusal copies a refusal out and drops it.
func takeRefusal(p *C.weida_nats_refusal) *Refusal {
	defer C.weida_nats_refusal_drop(p)
	r := &Refusal{Kind: refusalKind(int(C.weida_nats_refusal_kind(p)))}
	var n C.size_t
	subject := C.weida_nats_refusal_subject(p, &n)
	r.Subject = internal.OptString(subject, n)
	reason := C.weida_nats_refusal_reason(p, &n)
	r.Reason = internal.String(reason, n)
	return r
}

// Matches reports whether the subscription pattern selects subject, by
// the server's rule: `*` is exactly one token and `>` one or more, last.
// Neither is validated (CheckSubscribeSubject, CheckPublishSubject).
func Matches(pattern, subject string) (bool, error) {
	p, err := cString("pattern", pattern)
	if err != nil {
		return false, err
	}
	defer internal.Free(p)
	s, err := cString("subject", subject)
	if err != nil {
		return false, err
	}
	defer internal.Free(s)
	var e internal.Record
	rc := C.go_nats_subject_matches(p, s, rec(&e))
	if err := check(rc, &e); err != nil {
		return false, err
	}
	return rc == 1, nil
}

// CheckPublishSubject is nil for a subject this client publishes to, and
// ErrInvalidSubject naming the broken rule (Error.Condition) for one it
// will not: empty, an empty token, whitespace, or a wildcard token.
func CheckPublishSubject(subject string) error {
	return checkName("subject", subject, func(s *C.char, e *internal.Record) C.int {
		return C.go_nats_check_publish_subject(s, rec(e))
	})
}

// CheckSubscribeSubject is nil for a subscription pattern this client
// sends in a SUB (wildcards in their places), ErrInvalidSubject otherwise:
// as a publish subject, and a `>` that is not the last token.
func CheckSubscribeSubject(subject string) error {
	return checkName("subject", subject, func(s *C.char, e *internal.Record) C.int {
		return C.go_nats_check_subscribe_subject(s, rec(e))
	})
}

// CheckQueueGroup is nil for a queue group name this client sends in a
// SUB, ErrInvalidSubject for an empty one or one with whitespace or a
// control byte.
func CheckQueueGroup(group string) error {
	return checkName("group", group, func(s *C.char, e *internal.Record) C.int {
		return C.go_nats_check_queue_group(s, rec(e))
	})
}

func checkName(name, value string, f func(*C.char, *internal.Record) C.int) error {
	s, err := cString(name, value)
	if err != nil {
		return err
	}
	defer internal.Free(s)
	var e internal.Record
	return check(f(s, &e), &e)
}

// buildHeaders is a header block to publish: the entries in order, and
// the status (0 none) and description ("" none). The caller drops it
// (dropHeaders).
func buildHeaders(headers []Header, status int, description string) (*C.weida_nats_headers, error) {
	var out *C.weida_nats_headers
	var e internal.Record
	if err := check(C.go_nats_headers_new(&out, rec(&e)), &e); err != nil {
		return nil, err
	}
	fail := func(err error) (*C.weida_nats_headers, error) {
		dropHeaders(out)
		return nil, err
	}
	for _, h := range headers {
		name, err := cString("Header.Name", h.Name)
		if err != nil {
			return fail(err)
		}
		value, err := cString("Header.Value", h.Value)
		if err != nil {
			internal.Free(name)
			return fail(err)
		}
		rc := C.go_nats_headers_push(out, name, value, rec(&e))
		internal.Free(name)
		internal.Free(value)
		if err := check(rc, &e); err != nil {
			return fail(err)
		}
	}
	if status != 0 {
		if err := check(C.go_nats_headers_set_status(out, C.int64_t(status), rec(&e)), &e); err != nil {
			return fail(err)
		}
	}
	if description != "" {
		d, err := cString("Description", description)
		if err != nil {
			return fail(err)
		}
		rc := C.go_nats_headers_set_description(out, d, rec(&e))
		internal.Free(d)
		if err := check(rc, &e); err != nil {
			return fail(err)
		}
	}
	return out, nil
}

func dropHeaders(h *C.weida_nats_headers) { C.weida_nats_headers_drop(h) }

// cString is s as a C string for one call, or the ErrInval naming the
// argument when s holds a NUL, which C would see cut short.
func cString(name, s string) (*C.char, error) {
	return internal.CStringArg[C.char](lib, name, s)
}

// optCString is cString, NULL for "" (none).
func optCString(name, s string) (*C.char, error) {
	if s == "" {
		return nil, nil
	}
	return cString(name, s)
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

// millis is d in whole milliseconds, rounded to the nearest, for the
// argument name; a negative duration is ErrConfiguration, the class the
// Python package raises for it.
func millis(name string, d time.Duration) (uint64, error) {
	if d < 0 {
		return 0, configuration("%s must not be negative, not %v", name, d)
	}
	ms, err := internal.Millis(lib, name, d)
	return uint64(ms), err
}
