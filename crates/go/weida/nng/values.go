package nng

// #include "weida_nng_go.h"
import "C"

import (
	"bytes"
	"fmt"
	"slices"
	"sync"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// The numbers a caller compares a configuration against, the library's
// own (docs/c/nng.md, "Constants"); durations as time.Duration.
const (
	DefaultMaxSockets       = C.WEIDA_NNG_DEFAULT_MAX_SOCKETS
	DefaultMaxPipes         = C.WEIDA_NNG_DEFAULT_MAX_PIPES
	DefaultRecvMaxSize      = C.WEIDA_NNG_DEFAULT_RECV_MAX_SIZE
	MaxQueueDepth           = C.WEIDA_NNG_MAX_QUEUE_DEPTH
	NNGMaxTTL               = C.WEIDA_NNG_NNG_MAX_TTL
	SpecMaxTTL              = C.WEIDA_NNG_SPEC_MAX_TTL
	MaxAddrLen              = C.WEIDA_NNG_MAXADDRLEN
	PipeQueueCapacity       = C.WEIDA_NNG_PIPE_QUEUE_CAPACITY
	DefaultCloseBudget      = C.WEIDA_NNG_DEFAULT_CLOSE_BUDGET_MS * time.Millisecond
	DefaultSurveyTime       = C.WEIDA_NNG_DEFAULT_SURVEY_TIME_MS * time.Millisecond
	DefaultResendTime       = C.WEIDA_NNG_DEFAULT_RESEND_TIME_MS * time.Millisecond
	DefaultHandshakeTimeout = C.WEIDA_NNG_DEFAULT_HANDSHAKE_TIMEOUT_MS * time.Millisecond
)

// Protocol is an SP protocol, the library's wire constant (the 16-bit type
// field of the SP header).
type Protocol int

// The eleven protocols.
const (
	ProtocolPair0      Protocol = C.WEIDA_NNG_PROTOCOL_PAIR0
	ProtocolPair1      Protocol = C.WEIDA_NNG_PROTOCOL_PAIR1
	ProtocolPub        Protocol = C.WEIDA_NNG_PROTOCOL_PUB
	ProtocolSub        Protocol = C.WEIDA_NNG_PROTOCOL_SUB
	ProtocolReq        Protocol = C.WEIDA_NNG_PROTOCOL_REQ
	ProtocolRep        Protocol = C.WEIDA_NNG_PROTOCOL_REP
	ProtocolPush       Protocol = C.WEIDA_NNG_PROTOCOL_PUSH
	ProtocolPull       Protocol = C.WEIDA_NNG_PROTOCOL_PULL
	ProtocolSurveyor   Protocol = C.WEIDA_NNG_PROTOCOL_SURVEYOR
	ProtocolRespondent Protocol = C.WEIDA_NNG_PROTOCOL_RESPONDENT
	ProtocolBus        Protocol = C.WEIDA_NNG_PROTOCOL_BUS
)

// protocolNames is what this package calls each protocol, the Python
// package's PROTOCOLS: NNG spells PAIR v0 "pair", this package "pair0".
var protocolNames = map[Protocol]string{
	ProtocolPair0:      "pair0",
	ProtocolPair1:      "pair1",
	ProtocolPub:        "pub",
	ProtocolSub:        "sub",
	ProtocolReq:        "req",
	ProtocolRep:        "rep",
	ProtocolPush:       "push",
	ProtocolPull:       "pull",
	ProtocolSurveyor:   "surveyor",
	ProtocolRespondent: "respondent",
	ProtocolBus:        "bus",
}

// String is the protocol's name ("req", "pair0", ...).
func (p Protocol) String() string {
	if name, ok := protocolNames[p]; ok {
		return name
	}
	return fmt.Sprintf("Protocol(%#x)", int(p))
}

// Protocols is the library's protocols, in its order
// (weida_nng_protocol_count, _at).
func Protocols() []Protocol {
	n := int(C.weida_nng_protocol_count())
	return internal.List(n, func(i int) Protocol { return Protocol(C.weida_nng_protocol_at(C.size_t(i))) })
}

// ProtocolNamed is the protocol of a name String gives, false for none.
func ProtocolNamed(name string) (Protocol, bool) {
	for p, n := range protocolNames {
		if n == name {
			return p, true
		}
	}
	return 0, false
}

// Role is the side of a pipe: the dialler's or the listener's.
type Role int

// The two roles.
const (
	RoleDial   Role = C.WEIDA_NNG_ROLE_DIAL
	RoleListen Role = C.WEIDA_NNG_ROLE_LISTEN
)

func (r Role) String() string {
	switch r {
	case RoleDial:
		return "dial"
	case RoleListen:
		return "listen"
	}
	return fmt.Sprintf("Role(%d)", int(r))
}

// Broadcast is what a broadcast became: how many peers took a copy and how
// many could not. PUB, BUS and SURVEYOR are best effort and NNG's own send
// reports success either way; this is the only place the second number
// exists.
type Broadcast struct {
	Queued  int
	Dropped int
}

func (b Broadcast) String() string {
	return fmt.Sprintf("Broadcast(queued=%d, dropped=%d)", b.Queued, b.Dropped)
}

// Message is a message as a RawSocket sees it: a Header and a Body, which
// go out in that order. The eleven cooked socket types take and give the
// body alone; a raw receive returns the message exactly as it arrived, the
// protocol's header words (a request id, a tag stack, a hop count) in front
// of the Body, with an empty Header, and a raw send takes the header words
// either in front of the Body or as the Header.
type Message struct {
	Header []byte
	Body   []byte
}

// Equal reports whether m and o hold the same header and body.
func (m Message) Equal(o Message) bool {
	return bytes.Equal(m.Header, o.Header) && bytes.Equal(m.Body, o.Body)
}

func (m Message) String() string {
	return fmt.Sprintf("Message(header=%d bytes, body=%d bytes)", len(m.Header), len(m.Body))
}

// build is the message as a C message for one call; drop it after.
func (m Message) build() (*C.weida_nng_message, error) {
	var out *C.weida_nng_message
	var e internal.Record
	rc := C.go_nng_message_from_parts(bytesIn(m.Header), C.size_t(len(m.Header)), bytesIn(m.Body), C.size_t(len(m.Body)), &out, rec(&e))
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	return out, nil
}

// takeMessage copies a received message out and drops it.
func takeMessage(p *C.weida_nng_message) Message {
	defer C.weida_nng_message_drop(p)
	var n C.size_t
	header := C.weida_nng_message_header(p, &n)
	m := Message{Header: internal.Bytes(header, n)}
	body := C.weida_nng_message_body(p, &n)
	m.Body = internal.Bytes(body, n)
	if m.Header == nil {
		m.Header = []byte{}
	}
	if m.Body == nil {
		m.Body = []byte{}
	}
	return m
}

// takeBody is the body of a received message, copied out, and the message
// dropped.
func takeBody(p *C.weida_nng_message) []byte {
	defer C.weida_nng_message_drop(p)
	var n C.size_t
	body := C.weida_nng_message_body(p, &n)
	if b := internal.Bytes(body, n); b != nil {
		return b
	}
	return []byte{}
}

// PipeInfo is what is known of one pipe, copied out of the library when
// it arrived, so holding one pins nothing of the connection. No field is a
// sender identity: SP has none.
type PipeInfo struct {
	// ID names the pipe within its socket.
	ID   uint32
	Role Role
	// Peer is the peer's protocol where the handshake told it, 0
	// otherwise.
	Peer Protocol
	// URL is the endpoint the pipe belongs to.
	URL string
	// LocalAddr and RemoteAddr are the transport's own addresses where it
	// has them, "" otherwise.
	LocalAddr, RemoteAddr string
	// UID and GID are what the kernel said about the peer of an ipc://
	// pipe at connect time, what an allow-list authorizes on; PID is the
	// peer process, an observation, never a basis for authorization. nil
	// on any other transport.
	UID, GID, PID *uint32
	// TLSVerified says on a tls+tcp:// pipe whether the peer presented a
	// certificate that validated; nil on any other transport.
	TLSVerified *bool
	// TLSCommonName and TLSAltNames are what the peer's certificate
	// carried, for display and not for matching.
	TLSCommonName string
	TLSAltNames   []string
}

func (p PipeInfo) String() string {
	return fmt.Sprintf("PipeInfo(id=%d, role=%s, url=%q)", p.ID, p.Role, p.URL)
}

// copyPipeInfo copies a pipe info out; the caller drops it.
func copyPipeInfo(p *C.weida_nng_pipe_info) PipeInfo {
	info := PipeInfo{ID: uint32(C.weida_nng_pipe_info_id(p)), Role: Role(C.weida_nng_pipe_info_role(p))}
	var protocol C.int
	if C.weida_nng_pipe_info_peer(p, &protocol) == 1 {
		info.Peer = Protocol(protocol)
	}
	var endpoint *C.weida_nng_endpoint
	var e internal.Record
	rc := C.go_nng_pipe_info_endpoint(p, &endpoint, rec(&e))
	if check(rc, &e) == nil {
		var n C.size_t
		url := C.weida_nng_endpoint_url(endpoint, &n)
		info.URL = internal.String(url, n)
		C.weida_nng_endpoint_drop(endpoint)
	}
	var n C.size_t
	local := C.weida_nng_pipe_info_local_addr(p, &n)
	info.LocalAddr = internal.String(local, n)
	remote := C.weida_nng_pipe_info_remote_addr(p, &n)
	info.RemoteAddr = internal.String(remote, n)
	var uid, gid, pid C.uint32_t
	if C.weida_nng_pipe_info_credentials(p, &uid, &gid) == 1 {
		u, g := uint32(uid), uint32(gid)
		info.UID, info.GID = &u, &g
	}
	if C.weida_nng_pipe_info_credentials_pid(p, &pid) == 1 {
		v := uint32(pid)
		info.PID = &v
	}
	var verified C.int
	if C.weida_nng_pipe_info_tls_verified(p, &verified) == 1 {
		v := verified != 0
		info.TLSVerified = &v
	}
	common := C.weida_nng_pipe_info_tls_common_name(p, &n)
	info.TLSCommonName = internal.String(common, n)
	count := int(C.weida_nng_pipe_info_tls_alt_name_count(p))
	info.TLSAltNames = internal.List(count, func(i int) string {
		var n C.size_t
		name := C.weida_nng_pipe_info_tls_alt_name(p, C.size_t(i), &n)
		return internal.String(name, n)
	})
	return info
}

// takePipeInfos copies a pipe snapshot out, in id order, and drops it.
func takePipeInfos(l *C.weida_nng_pipe_infos) ([]PipeInfo, error) {
	defer C.weida_nng_pipe_infos_drop(l)
	n := int(C.weida_nng_pipe_infos_len(l))
	infos := make([]PipeInfo, 0, n)
	for i := range n {
		var p *C.weida_nng_pipe_info
		var e internal.Record
		rc := C.go_nng_pipe_infos_at(l, C.size_t(i), &p, rec(&e))
		if err := check(rc, &e); err != nil {
			return nil, err
		}
		infos = append(infos, copyPipeInfo(p))
		C.weida_nng_pipe_info_drop(p)
	}
	return infos, nil
}

// Scope is where an NNG option applies.
type Scope int

// The five scopes.
const (
	ScopeSocket    Scope = C.WEIDA_NNG_SCOPE_SOCKET
	ScopeDialer    Scope = C.WEIDA_NNG_SCOPE_DIALER
	ScopeListener  Scope = C.WEIDA_NNG_SCOPE_LISTENER
	ScopePipe      Scope = C.WEIDA_NNG_SCOPE_PIPE
	ScopeTransport Scope = C.WEIDA_NNG_SCOPE_TRANSPORT
)

func (s Scope) String() string {
	switch s {
	case ScopeSocket:
		return "socket"
	case ScopeDialer:
		return "dialer"
	case ScopeListener:
		return "listener"
	case ScopePipe:
		return "pipe"
	case ScopeTransport:
		return "transport"
	}
	return fmt.Sprintf("Scope(%d)", int(s))
}

// Option is one row of nng_options(5) as this library answers it
// (weida-nng's optiontable.rs): the Name NNG uses, the Scope, whether it
// is Honoured, a Note (what honours it, or what is missing), HonouredBy
// (the Rust item that carries it, "" when refused) and the Refusal: why it
// is refused, "" when it is honoured.
type Option struct {
	Name       string
	Scope      Scope
	Honoured   bool
	Note       string
	Refusal    string
	HonouredBy string
}

func (o Option) String() string {
	if o.Honoured {
		return "Option(" + o.Name + ", honoured)"
	}
	return "Option(" + o.Name + ", refused)"
}

// optionRow reads row i of the library's table.
func optionRow(i int) Option {
	n := C.size_t(i)
	var length C.size_t
	name := C.weida_nng_option_name(n, &length)
	row := Option{
		Name:     internal.String(name, length),
		Scope:    Scope(C.weida_nng_option_scope(n)),
		Honoured: C.weida_nng_option_is_honoured(n) == 1,
	}
	note := C.weida_nng_option_note(n, &length)
	row.Note = internal.String(note, length)
	by := C.weida_nng_option_honoured_by(n, &length)
	row.HonouredBy = internal.String(by, length)
	if !row.Honoured {
		var e internal.Record
		rc := C.go_nng_option_check(n, rec(&e))
		if failed, ok := check(rc, &e).(*Error); ok {
			row.Refusal = failed.Message
		}
	}
	return row
}

var optionTable = sync.OnceValue(func() []Option {
	n := int(C.weida_nng_option_count())
	return internal.List(n, optionRow)
})

// Options is every row of nng_options(5) the library carries, in its
// order: the Python package's OPTIONS.
func Options() []Option {
	return slices.Clone(optionTable())
}

// OptionNamed is the row of NNG's name for an option
// (weida_nng_option_lookup), false for a name NNG does not have: the
// Python package's option(name).
func OptionNamed(name string) (Option, bool) {
	n, err := cString("name", name)
	if err != nil {
		return Option{}, false
	}
	defer internal.Free(n)
	var index C.size_t
	var e internal.Record
	rc := C.go_nng_option_lookup(n, &index, rec(&e))
	if check(rc, &e) != nil || rc == 0 {
		return Option{}, false
	}
	return optionTable()[int(index)], true
}

// RequireHonoured is nil for an option the library honours, the refusal
// (ErrNotSup with its reason) for one NNG has and the library refuses, and
// ErrInvalidValue for a name that is no NNG option
// (weida_nng_option_require_honoured): what a program ported from NNG
// asks before it relies on an option.
func RequireHonoured(name string) error {
	n, err := cString("name", name)
	if err != nil {
		return err
	}
	defer internal.Free(n)
	var e internal.Record
	return check(C.go_nng_option_require_honoured(n, rec(&e)), &e)
}
