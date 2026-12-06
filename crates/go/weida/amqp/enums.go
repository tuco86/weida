package amqp

// #include "weida_amqp_go.h"
import "C"

import (
	"fmt"
	"strings"
	"time"
)

// The library's bounds (R7), each equal to the Rust constant it names.
const (
	// Port is AMQP's port, SecurePort amqps's.
	Port       = C.WEIDA_AMQP_PORT
	SecurePort = C.WEIDA_AMQP_SECURE_PORT

	DefaultMaxFrameSize         = C.WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE
	DefaultIdleTimeOut          = time.Duration(C.WEIDA_AMQP_DEFAULT_IDLE_TIME_OUT_MS) * time.Millisecond
	DefaultChannelMax           = C.WEIDA_AMQP_DEFAULT_CHANNEL_MAX
	DefaultHandshakeTimeout     = time.Duration(C.WEIDA_AMQP_DEFAULT_HANDSHAKE_TIMEOUT_MS) * time.Millisecond
	DefaultCloseBudget          = time.Duration(C.WEIDA_AMQP_DEFAULT_CLOSE_BUDGET_MS) * time.Millisecond
	DefaultWriteTimeout         = time.Duration(C.WEIDA_AMQP_DEFAULT_WRITE_TIMEOUT_MS) * time.Millisecond
	DefaultMaxResolvedAddresses = C.WEIDA_AMQP_DEFAULT_MAX_RESOLVED_ADDRESSES
	// MaxTimeout is the longest duration an option takes.
	MaxTimeout            = time.Duration(C.WEIDA_AMQP_MAX_TIMEOUT_MS) * time.Millisecond
	DefaultHandleMax      = C.WEIDA_AMQP_DEFAULT_HANDLE_MAX
	DefaultWindow         = C.WEIDA_AMQP_DEFAULT_WINDOW
	DefaultMaxMessageSize = C.WEIDA_AMQP_DEFAULT_MAX_MESSAGE_SIZE
	MaxQueuedReports      = C.WEIDA_AMQP_MAX_QUEUED_REPORTS
	DefaultMaxUnsettled   = C.WEIDA_AMQP_DEFAULT_MAX_UNSETTLED
	OutgoingQueue         = C.WEIDA_AMQP_OUTGOING_QUEUE
	MinKeepalive          = time.Duration(C.WEIDA_AMQP_MIN_KEEPALIVE_MS) * time.Millisecond
	SASLMaxRounds         = C.WEIDA_AMQP_SASL_MAX_ROUNDS

	// SourceDescriptor and TargetDescriptor are the descriptors of the two
	// termini (Part 3 section 3.5).
	SourceDescriptor = C.WEIDA_AMQP_SOURCE_DESCRIPTOR
	TargetDescriptor = C.WEIDA_AMQP_TARGET_DESCRIPTOR
)

// The SASL outcome codes of Part 5 section 5.3.3.6, the ReasonCode of a
// KindSasl failure.
const (
	SASLCodeOK      = C.WEIDA_AMQP_SASL_CODE_OK
	SASLCodeAuth    = C.WEIDA_AMQP_SASL_CODE_AUTH
	SASLCodeSys     = C.WEIDA_AMQP_SASL_CODE_SYS
	SASLCodeSysPerm = C.WEIDA_AMQP_SASL_CODE_SYS_PERM
	SASLCodeSysTemp = C.WEIDA_AMQP_SASL_CODE_SYS_TEMP
)

// named is a string enumeration's name, or what refuses a value outside it.
type named[T comparable] struct {
	what  string // "a role"
	rule  string // "Part 2 section 2.7.3 names two: " or "the names are: "
	names []string
	cs    []T
}

func (n named[T]) name(v T) (string, bool) {
	for i, c := range n.cs {
		if c == v {
			return n.names[i], true
		}
	}
	return "", false
}

func (n named[T]) parse(s string) (T, error) {
	for i, name := range n.names {
		if name == s {
			return n.cs[i], nil
		}
	}
	var zero T
	return zero, n.refuse(fmt.Sprintf("%q", s))
}

// refuse is Configuration naming the set (Python's text).
func (n named[T]) refuse(shown string) error {
	return configuration("%s is not %s; %s%s", shown, n.what, n.rule, strings.Join(n.names, ", "))
}

func (n named[T]) str(v T, typ string, raw int) string {
	if s, ok := n.name(v); ok {
		return s
	}
	return fmt.Sprintf("%s(%d)", typ, raw)
}

// Role is which end of a link this is (Part 2 section 2.7.3).
type Role int

const (
	Sender   Role = C.WEIDA_AMQP_ROLE_SENDER
	Receiver Role = C.WEIDA_AMQP_ROLE_RECEIVER
)

var roles = named[Role]{"a role", "Part 2 section 2.7.3 names two: ", []string{"sender", "receiver"}, []Role{Sender, Receiver}}

func (r Role) String() string { return roles.str(r, "Role", int(r)) }

// ParseRole is the role of a name, ErrConfiguration naming the two for
// another.
func ParseRole(name string) (Role, error) { return roles.parse(name) }

func (r Role) check() error {
	if _, ok := roles.name(r); !ok {
		return roles.refuse(r.String())
	}
	return nil
}

// SenderSettleMode is a link's snd-settle-mode; the zero value leaves the
// library's default (mixed).
type SenderSettleMode int

const (
	Unsettled SenderSettleMode = iota + 1
	Settled
	Mixed
)

var senderSettleModes = named[SenderSettleMode]{"a snd-settle-mode", "Part 2 section 2.7.3 names three: ",
	[]string{"unsettled", "settled", "mixed"}, []SenderSettleMode{Unsettled, Settled, Mixed}}

func (m SenderSettleMode) String() string {
	return senderSettleModes.str(m, "SenderSettleMode", int(m))
}

// ParseSenderSettleMode is the mode of a name, ErrConfiguration naming
// the three for another.
func ParseSenderSettleMode(name string) (SenderSettleMode, error) {
	return senderSettleModes.parse(name)
}

func (m SenderSettleMode) wire() (C.int, error) {
	switch m {
	case Unsettled:
		return C.WEIDA_AMQP_SND_SETTLE_MODE_UNSETTLED, nil
	case Settled:
		return C.WEIDA_AMQP_SND_SETTLE_MODE_SETTLED, nil
	case Mixed:
		return C.WEIDA_AMQP_SND_SETTLE_MODE_MIXED, nil
	}
	return 0, senderSettleModes.refuse(m.String())
}

func senderSettleModeOf[N ~int32 | ~int](v N) SenderSettleMode {
	switch C.int(v) {
	case C.WEIDA_AMQP_SND_SETTLE_MODE_UNSETTLED:
		return Unsettled
	case C.WEIDA_AMQP_SND_SETTLE_MODE_SETTLED:
		return Settled
	case C.WEIDA_AMQP_SND_SETTLE_MODE_MIXED:
		return Mixed
	}
	return 0
}

// ReceiverSettleMode is a link's rcv-settle-mode; the zero value leaves
// the library's default (first).
type ReceiverSettleMode int

const (
	First ReceiverSettleMode = iota + 1
	Second
)

var receiverSettleModes = named[ReceiverSettleMode]{"a rcv-settle-mode", "Part 2 section 2.7.3 names two: ",
	[]string{"first", "second"}, []ReceiverSettleMode{First, Second}}

func (m ReceiverSettleMode) String() string {
	return receiverSettleModes.str(m, "ReceiverSettleMode", int(m))
}

// ParseReceiverSettleMode is the mode of a name, ErrConfiguration naming
// the two for another.
func ParseReceiverSettleMode(name string) (ReceiverSettleMode, error) {
	return receiverSettleModes.parse(name)
}

func (m ReceiverSettleMode) wire() (C.int, error) {
	switch m {
	case First:
		return C.WEIDA_AMQP_RCV_SETTLE_MODE_FIRST, nil
	case Second:
		return C.WEIDA_AMQP_RCV_SETTLE_MODE_SECOND, nil
	}
	return 0, receiverSettleModes.refuse(m.String())
}

func receiverSettleModeOf[N ~int32 | ~int](v N) ReceiverSettleMode {
	switch C.int(v) {
	case C.WEIDA_AMQP_RCV_SETTLE_MODE_FIRST:
		return First
	case C.WEIDA_AMQP_RCV_SETTLE_MODE_SECOND:
		return Second
	}
	return 0
}

// Durability is a terminus's durability; the zero value leaves the
// library's default (none).
type Durability int

const (
	DurableNone Durability = iota + 1
	DurableConfiguration
	DurableUnsettledState
)

var durabilities = named[Durability]{"a terminus durability", "the names are: ",
	[]string{"none", "configuration", "unsettled-state"}, []Durability{DurableNone, DurableConfiguration, DurableUnsettledState}}

func (d Durability) String() string { return durabilities.str(d, "Durability", int(d)) }

// ParseDurability is the durability of a name, ErrConfiguration naming the
// three for another.
func ParseDurability(name string) (Durability, error) { return durabilities.parse(name) }

func (d Durability) wire() (C.int, error) {
	switch d {
	case DurableNone:
		return C.WEIDA_AMQP_DURABILITY_NONE, nil
	case DurableConfiguration:
		return C.WEIDA_AMQP_DURABILITY_CONFIGURATION, nil
	case DurableUnsettledState:
		return C.WEIDA_AMQP_DURABILITY_UNSETTLED_STATE, nil
	}
	return 0, durabilities.refuse(d.String())
}

func durabilityOf[N ~int32 | ~int](v N) Durability {
	switch C.int(v) {
	case C.WEIDA_AMQP_DURABILITY_NONE:
		return DurableNone
	case C.WEIDA_AMQP_DURABILITY_CONFIGURATION:
		return DurableConfiguration
	case C.WEIDA_AMQP_DURABILITY_UNSETTLED_STATE:
		return DurableUnsettledState
	}
	return 0
}

// ExpiryPolicy is when a terminus's expiry starts; the zero value leaves
// the library's default (session-end).
type ExpiryPolicy int

const (
	ExpireLinkDetach ExpiryPolicy = iota + 1
	ExpireSessionEnd
	ExpireConnectionClose
	ExpireNever
)

var expiryPolicies = named[ExpiryPolicy]{"an expiry policy", "the names are: ",
	[]string{"link-detach", "session-end", "connection-close", "never"},
	[]ExpiryPolicy{ExpireLinkDetach, ExpireSessionEnd, ExpireConnectionClose, ExpireNever}}

func (p ExpiryPolicy) String() string { return expiryPolicies.str(p, "ExpiryPolicy", int(p)) }

// ParseExpiryPolicy is the policy of a name, ErrConfiguration naming the
// four for another.
func ParseExpiryPolicy(name string) (ExpiryPolicy, error) { return expiryPolicies.parse(name) }

func (p ExpiryPolicy) wire() (C.int, error) {
	switch p {
	case ExpireLinkDetach:
		return C.WEIDA_AMQP_EXPIRY_POLICY_LINK_DETACH, nil
	case ExpireSessionEnd:
		return C.WEIDA_AMQP_EXPIRY_POLICY_SESSION_END, nil
	case ExpireConnectionClose:
		return C.WEIDA_AMQP_EXPIRY_POLICY_CONNECTION_CLOSE, nil
	case ExpireNever:
		return C.WEIDA_AMQP_EXPIRY_POLICY_NEVER, nil
	}
	return 0, expiryPolicies.refuse(p.String())
}

func expiryPolicyOf[N ~int32 | ~int](v N) ExpiryPolicy {
	switch C.int(v) {
	case C.WEIDA_AMQP_EXPIRY_POLICY_LINK_DETACH:
		return ExpireLinkDetach
	case C.WEIDA_AMQP_EXPIRY_POLICY_SESSION_END:
		return ExpireSessionEnd
	case C.WEIDA_AMQP_EXPIRY_POLICY_CONNECTION_CLOSE:
		return ExpireConnectionClose
	case C.WEIDA_AMQP_EXPIRY_POLICY_NEVER:
		return ExpireNever
	}
	return 0
}

// DistributionMode is a source's distribution-mode; the zero value is
// none.
type DistributionMode int

const (
	Move DistributionMode = iota + 1
	Copy
)

var distributionModes = named[DistributionMode]{"a distribution mode", "the names are: ",
	[]string{"move", "copy"}, []DistributionMode{Move, Copy}}

func (m DistributionMode) String() string {
	return distributionModes.str(m, "DistributionMode", int(m))
}

// ParseDistributionMode is the mode of a name, ErrConfiguration naming the
// two for another.
func ParseDistributionMode(name string) (DistributionMode, error) {
	return distributionModes.parse(name)
}

func (m DistributionMode) wire() (C.int, error) {
	switch m {
	case Move:
		return C.WEIDA_AMQP_DISTRIBUTION_MODE_MOVE, nil
	case Copy:
		return C.WEIDA_AMQP_DISTRIBUTION_MODE_COPY, nil
	}
	return 0, distributionModes.refuse(m.String())
}

func distributionModeOf[N ~int32 | ~int](v N) DistributionMode {
	switch C.int(v) {
	case C.WEIDA_AMQP_DISTRIBUTION_MODE_MOVE:
		return Move
	case C.WEIDA_AMQP_DISTRIBUTION_MODE_COPY:
		return Copy
	}
	return 0
}

// TLSMode is how TLS is reached (Part 5 section 5.2): TLS from the first
// octet (direct, amqps) or after the TLS protocol header in the clear
// (layered). TLSModeNone is no TLS; on ConnectOptions it is the default,
// direct where TLS terms are given.
type TLSMode int

const (
	TLSModeNone    TLSMode = C.WEIDA_AMQP_TLS_MODE_NONE
	TLSModeLayered TLSMode = C.WEIDA_AMQP_TLS_MODE_LAYERED
	TLSModeDirect  TLSMode = C.WEIDA_AMQP_TLS_MODE_DIRECT
)

var tlsModes = named[TLSMode]{"a TLS mode", "the names are: ",
	[]string{"layered", "direct"}, []TLSMode{TLSModeLayered, TLSModeDirect}}

func (m TLSMode) String() string {
	if m == TLSModeNone {
		return "none"
	}
	return tlsModes.str(m, "TLSMode", int(m))
}

// ParseTLSMode is the mode of a name, ErrConfiguration naming the two for
// another.
func ParseTLSMode(name string) (TLSMode, error) { return tlsModes.parse(name) }

// OutcomeKind is one of the four terminal delivery states of Part 3
// section 3.4, its descriptor.
type OutcomeKind int

const (
	// Received (0x23) is the one non-terminal state: describing how far a
	// partial body got, it is no outcome, and a disposition refuses it.
	Received OutcomeKind = 0x23
	Accepted OutcomeKind = C.WEIDA_AMQP_OUTCOME_ACCEPTED
	Rejected OutcomeKind = C.WEIDA_AMQP_OUTCOME_REJECTED
	Released OutcomeKind = C.WEIDA_AMQP_OUTCOME_RELEASED
	Modified OutcomeKind = C.WEIDA_AMQP_OUTCOME_MODIFIED
)

var outcomeKinds = named[OutcomeKind]{"a delivery outcome", "Part 3 section 3.4 names four: ",
	[]string{"accepted", "rejected", "released", "modified"}, []OutcomeKind{Accepted, Rejected, Released, Modified}}

func (k OutcomeKind) String() string {
	if k == Received {
		return "received"
	}
	return outcomeKinds.str(k, "OutcomeKind", int(k))
}

// ParseOutcomeKind is the outcome of a name, ErrConfiguration naming the
// four for another, and for received, which is no outcome.
func ParseOutcomeKind(name string) (OutcomeKind, error) {
	if name == "received" {
		return 0, Received.check()
	}
	return outcomeKinds.parse(name)
}

func (k OutcomeKind) check() error {
	if k == Received {
		return configuration("`received` is not an outcome: it is the one non-terminal delivery state and describes how far a partial body got, so settling with it would be settling on a progress report")
	}
	if _, ok := outcomeKinds.name(k); !ok {
		return outcomeKinds.refuse(k.String())
	}
	return nil
}

// ConnectionStateKind is where a connection is.
type ConnectionStateKind int

const (
	ConnectionOpen    ConnectionStateKind = C.WEIDA_AMQP_CONNECTION_STATE_OPEN
	ConnectionClosing ConnectionStateKind = C.WEIDA_AMQP_CONNECTION_STATE_CLOSING
	ConnectionClosed  ConnectionStateKind = C.WEIDA_AMQP_CONNECTION_STATE_CLOSED
	ConnectionFailed  ConnectionStateKind = C.WEIDA_AMQP_CONNECTION_STATE_FAILED
)

var connectionStates = named[ConnectionStateKind]{names: []string{"open", "closing", "closed", "failed"},
	cs: []ConnectionStateKind{ConnectionOpen, ConnectionClosing, ConnectionClosed, ConnectionFailed}}

func (k ConnectionStateKind) String() string {
	return connectionStates.str(k, "ConnectionStateKind", int(k))
}

// SessionStateKind is where a session is.
type SessionStateKind int

const (
	SessionBeginning  SessionStateKind = C.WEIDA_AMQP_SESSION_STATE_BEGINNING
	SessionBegun      SessionStateKind = C.WEIDA_AMQP_SESSION_STATE_BEGUN
	SessionEnding     SessionStateKind = C.WEIDA_AMQP_SESSION_STATE_ENDING
	SessionDiscarding SessionStateKind = C.WEIDA_AMQP_SESSION_STATE_DISCARDING
	SessionEnded      SessionStateKind = C.WEIDA_AMQP_SESSION_STATE_ENDED
)

var sessionStates = named[SessionStateKind]{names: []string{"beginning", "begun", "ending", "discarding", "ended"},
	cs: []SessionStateKind{SessionBeginning, SessionBegun, SessionEnding, SessionDiscarding, SessionEnded}}

func (k SessionStateKind) String() string { return sessionStates.str(k, "SessionStateKind", int(k)) }

// LinkStateKind is where a link is.
type LinkStateKind int

const (
	LinkAttaching LinkStateKind = C.WEIDA_AMQP_LINK_STATE_ATTACHING
	LinkAttached  LinkStateKind = C.WEIDA_AMQP_LINK_STATE_ATTACHED
	LinkDetaching LinkStateKind = C.WEIDA_AMQP_LINK_STATE_DETACHING
	LinkDetached  LinkStateKind = C.WEIDA_AMQP_LINK_STATE_DETACHED
)

var linkStates = named[LinkStateKind]{names: []string{"attaching", "attached", "detaching", "detached"},
	cs: []LinkStateKind{LinkAttaching, LinkAttached, LinkDetaching, LinkDetached}}

func (k LinkStateKind) String() string { return linkStates.str(k, "LinkStateKind", int(k)) }

// LinkEventKind is the kind of a LinkEvent.
type LinkEventKind int

const (
	EventDelivery LinkEventKind = C.WEIDA_AMQP_LINK_EVENT_DELIVERY
	EventOutcome  LinkEventKind = C.WEIDA_AMQP_LINK_EVENT_OUTCOME
	EventFlow     LinkEventKind = C.WEIDA_AMQP_LINK_EVENT_FLOW
	EventDetached LinkEventKind = C.WEIDA_AMQP_LINK_EVENT_DETACHED
)

var linkEvents = named[LinkEventKind]{names: []string{"delivery", "outcome", "flow", "detached"},
	cs: []LinkEventKind{EventDelivery, EventOutcome, EventFlow, EventDetached}}

func (k LinkEventKind) String() string { return linkEvents.str(k, "LinkEventKind", int(k)) }

// SessionEventKind is the kind of a SessionEvent: the session has one.
type SessionEventKind int

const EventEnded SessionEventKind = C.WEIDA_AMQP_SESSION_EVENT_ENDED

func (k SessionEventKind) String() string {
	if k == EventEnded {
		return "ended"
	}
	return fmt.Sprintf("SessionEventKind(%d)", int(k))
}

// BodyKind is which body sections a message has (Part 3 section 3.2):
// none, data sections, amqp-sequence sections or one amqp-value.
type BodyKind int

const (
	BodyEmpty    BodyKind = C.WEIDA_AMQP_BODY_EMPTY
	BodyData     BodyKind = C.WEIDA_AMQP_BODY_DATA
	BodySequence BodyKind = C.WEIDA_AMQP_BODY_SEQUENCE
	BodyValue    BodyKind = C.WEIDA_AMQP_BODY_VALUE
)

var bodyKinds = named[BodyKind]{names: []string{"empty", "data", "sequence", "value"},
	cs: []BodyKind{BodyEmpty, BodyData, BodySequence, BodyValue}}

func (k BodyKind) String() string { return bodyKinds.str(k, "BodyKind", int(k)) }
