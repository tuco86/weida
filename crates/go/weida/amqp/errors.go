package amqp

// #include "weida_amqp_go.h"
import "C"

import (
	"fmt"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Code is a status code of libweida_amqp (docs/c/amqp.md, "Errors"),
// positive.
type Code int

// The 17 variants of the library's error, in declaration order, and the
// ABI's own five codes. CodeConnectionClosed is the peer closing the
// connection, CodeClosed a handle that was closed: the names that read
// alike stay apart, as in the library.
const (
	CodeIO                    Code = C.WEIDA_AMQP_EIO
	CodeRuntime               Code = C.WEIDA_AMQP_ERUNTIME
	CodeDecode                Code = C.WEIDA_AMQP_EDECODE
	CodeEncode                Code = C.WEIDA_AMQP_EENCODE
	CodeBadProtocolHeader     Code = C.WEIDA_AMQP_EBAD_PROTOCOL_HEADER
	CodeSecurityLayerRequired Code = C.WEIDA_AMQP_ESECURITY_LAYER_REQUIRED
	CodeVersionMismatch       Code = C.WEIDA_AMQP_EVERSION_MISMATCH
	CodeSASL                  Code = C.WEIDA_AMQP_ESASL
	CodeNoSharedSASLMechanism Code = C.WEIDA_AMQP_ENO_SHARED_SASL_MECHANISM
	CodeTLS                   Code = C.WEIDA_AMQP_ETLS
	CodeConnectionClosed      Code = C.WEIDA_AMQP_ECONNECTION_CLOSED
	CodeLocal                 Code = C.WEIDA_AMQP_ELOCAL
	CodeIdleTimeout           Code = C.WEIDA_AMQP_EIDLE_TIMEOUT
	CodeWriteTimeout          Code = C.WEIDA_AMQP_EWRITE_TIMEOUT
	CodeHandshakeTimeout      Code = C.WEIDA_AMQP_EHANDSHAKE_TIMEOUT
	CodeConnectionGone        Code = C.WEIDA_AMQP_ECONNECTION_GONE
	CodeConfiguration         Code = C.WEIDA_AMQP_ECONFIGURATION

	CodeAgain  Code = C.WEIDA_AMQP_EAGAIN
	CodeIntr   Code = C.WEIDA_AMQP_EINTR
	CodeInval  Code = C.WEIDA_AMQP_EINVAL
	CodeClosed Code = C.WEIDA_AMQP_ECLOSED
	CodePanic  Code = C.WEIDA_AMQP_EPANIC
)

// String is the code's description (weida_amqp_strerror), "unknown error"
// for a code the library does not define.
func (c Code) String() string {
	return C.GoString(C.weida_amqp_strerror(C.int(c)))
}

// Kind is what failed, named as the Python package's exception class for
// it (docs/libraries/amqp-py.md §6): one Kind per variant of the library's
// error, one per AMQP error condition of Part 2 sections 2.8.15 to 2.8.18
// and Part 4 section 4.5.8, five for the ABI's own codes, and KindAmqpError
// for a code this package does not know. A Kind is an error, so
// errors.Is(err, amqp.KindLinkStolen) is Python's `except LinkStolen`.
type Kind string

func (k Kind) Error() string { return string(k) }

// Symbol is the amqp: condition symbol the kind stands for, false for a
// kind that is no condition.
func (k Kind) Symbol() (string, bool) {
	s, ok := Conditions[k]
	return s, ok
}

// The 17 kinds of the library's own failures, one per variant of its
// error.
const (
	KindIo                    Kind = "Io"
	KindRuntime               Kind = "Runtime"
	KindDecode                Kind = "Decode"
	KindEncode                Kind = "Encode"
	KindBadProtocolHeader     Kind = "BadProtocolHeader"
	KindSecurityLayerRequired Kind = "SecurityLayerRequired"
	KindVersionMismatch       Kind = "VersionMismatch"
	KindSasl                  Kind = "Sasl"
	KindNoSharedSaslMechanism Kind = "NoSharedSaslMechanism"
	KindTls                   Kind = "Tls"
	KindClosed                Kind = "Closed"
	KindLocal                 Kind = "Local"
	KindIdleTimeout           Kind = "IdleTimeout"
	KindWriteTimeout          Kind = "WriteTimeout"
	KindHandshakeTimeout      Kind = "HandshakeTimeout"
	KindConnectionGone        Kind = "ConnectionGone"
	KindConfiguration         Kind = "Configuration"
)

// The five kinds of the ABI's own codes, and the base: the kind of a code
// this package does not know. KindTimeout (EAGAIN) is a wait of the
// caller's own giving up, which in Go is its context's error: no method
// returns it.
const (
	KindTimeout         Kind = "Timeout"
	KindInterrupted     Kind = "Interrupted"
	KindInvalidArgument Kind = "InvalidArgument"
	KindHandleClosed    Kind = "HandleClosed"
	KindPanic           Kind = "Panic"

	KindAmqpError Kind = "AmqpError"
)

// The 28 kinds of the conditions the specification names.
const (
	KindInternalError             Kind = "InternalError"
	KindNotFound                  Kind = "NotFound"
	KindUnauthorizedAccess        Kind = "UnauthorizedAccess"
	KindDecodeError               Kind = "DecodeError"
	KindResourceLimitExceeded     Kind = "ResourceLimitExceeded"
	KindNotAllowed                Kind = "NotAllowed"
	KindInvalidField              Kind = "InvalidField"
	KindNotImplemented            Kind = "NotImplemented"
	KindResourceLocked            Kind = "ResourceLocked"
	KindPreconditionFailed        Kind = "PreconditionFailed"
	KindResourceDeleted           Kind = "ResourceDeleted"
	KindIllegalState              Kind = "IllegalState"
	KindFrameSizeTooSmall         Kind = "FrameSizeTooSmall"
	KindConnectionForced          Kind = "ConnectionForced"
	KindConnectionFramingError    Kind = "ConnectionFramingError"
	KindConnectionRedirect        Kind = "ConnectionRedirect"
	KindSessionWindowViolation    Kind = "SessionWindowViolation"
	KindSessionErrantLink         Kind = "SessionErrantLink"
	KindSessionHandleInUse        Kind = "SessionHandleInUse"
	KindSessionUnattachedHandle   Kind = "SessionUnattachedHandle"
	KindLinkDetachForced          Kind = "LinkDetachForced"
	KindLinkTransferLimitExceeded Kind = "LinkTransferLimitExceeded"
	KindLinkMessageSizeExceeded   Kind = "LinkMessageSizeExceeded"
	KindLinkRedirect              Kind = "LinkRedirect"
	KindLinkStolen                Kind = "LinkStolen"
	KindTransactionUnknownID      Kind = "TransactionUnknownId"
	KindTransactionRollback       Kind = "TransactionRollback"
	KindTransactionTimeout        Kind = "TransactionTimeout"
)

// Conditions is the symbol each condition kind stands for (Python's
// CONDITIONS): a Go name cannot hold a colon, and a broker's documentation
// is written in symbols. Read it, do not change it.
var Conditions = map[Kind]string{
	KindInternalError:             "amqp:internal-error",
	KindNotFound:                  "amqp:not-found",
	KindUnauthorizedAccess:        "amqp:unauthorized-access",
	KindDecodeError:               "amqp:decode-error",
	KindResourceLimitExceeded:     "amqp:resource-limit-exceeded",
	KindNotAllowed:                "amqp:not-allowed",
	KindInvalidField:              "amqp:invalid-field",
	KindNotImplemented:            "amqp:not-implemented",
	KindResourceLocked:            "amqp:resource-locked",
	KindPreconditionFailed:        "amqp:precondition-failed",
	KindResourceDeleted:           "amqp:resource-deleted",
	KindIllegalState:              "amqp:illegal-state",
	KindFrameSizeTooSmall:         "amqp:frame-size-too-small",
	KindConnectionForced:          "amqp:connection:forced",
	KindConnectionFramingError:    "amqp:connection:framing-error",
	KindConnectionRedirect:        "amqp:connection:redirect",
	KindSessionWindowViolation:    "amqp:session:window-violation",
	KindSessionErrantLink:         "amqp:session:errant-link",
	KindSessionHandleInUse:        "amqp:session:handle-in-use",
	KindSessionUnattachedHandle:   "amqp:session:unattached-handle",
	KindLinkDetachForced:          "amqp:link:detach-forced",
	KindLinkTransferLimitExceeded: "amqp:link:transfer-limit-exceeded",
	KindLinkMessageSizeExceeded:   "amqp:link:message-size-exceeded",
	KindLinkRedirect:              "amqp:link:redirect",
	KindLinkStolen:                "amqp:link:stolen",
	KindTransactionUnknownID:      "amqp:transaction:unknown-id",
	KindTransactionRollback:       "amqp:transaction:rollback",
	KindTransactionTimeout:        "amqp:transaction:timeout",
}

// bySymbol is the kind of each condition symbol.
var bySymbol = func() map[string]Kind {
	m := make(map[string]Kind, len(Conditions))
	for k, s := range Conditions {
		m[s] = k
	}
	return m
}()

// plainKinds is the kind of each code, without a condition.
var plainKinds = map[Code]Kind{
	CodeIO:                    KindIo,
	CodeRuntime:               KindRuntime,
	CodeDecode:                KindDecode,
	CodeEncode:                KindEncode,
	CodeBadProtocolHeader:     KindBadProtocolHeader,
	CodeSecurityLayerRequired: KindSecurityLayerRequired,
	CodeVersionMismatch:       KindVersionMismatch,
	CodeSASL:                  KindSasl,
	CodeNoSharedSASLMechanism: KindNoSharedSaslMechanism,
	CodeTLS:                   KindTls,
	CodeConnectionClosed:      KindClosed,
	CodeLocal:                 KindLocal,
	CodeIdleTimeout:           KindIdleTimeout,
	CodeWriteTimeout:          KindWriteTimeout,
	CodeHandshakeTimeout:      KindHandshakeTimeout,
	CodeConnectionGone:        KindConnectionGone,
	CodeConfiguration:         KindConfiguration,

	CodeAgain:  KindTimeout,
	CodeIntr:   KindInterrupted,
	CodeInval:  KindInvalidArgument,
	CodeClosed: KindHandleClosed,
	CodePanic:  KindPanic,
}

// kindOf is the kind of the code c with the condition it came with ("" for
// none), Python's _errors.class_of: a condition of the specification's
// table wins over the code that carried it where that code is a close
// (CodeConnectionClosed, CodeLocal), because the condition is the part a
// program branches on; a vendor's symbol keeps the code's kind.
func kindOf(c Code, condition string) Kind {
	if c == CodeConnectionClosed || c == CodeLocal {
		if k, ok := bySymbol[condition]; ok {
			return k
		}
	}
	if k, ok := plainKinds[c]; ok {
		return k
	}
	return KindAmqpError
}

// Error is a failure of libweida_amqp, with the record the failing call
// left.
//
// errors.Is matches it against the sentinel of its code
// (errors.Is(err, amqp.ErrConnectionClosed)) and against its Kind
// (errors.Is(err, amqp.KindNotFound)); errors.As gives the record.
type Error struct {
	Code Code
	// Kind is what failed, the Python package's exception class.
	Kind Kind
	// Message is the library's text (Python's cause), or the code's
	// description when the failure has none.
	Message string
	// Condition is the amqp: symbol the peer or this client closed with,
	// as it appeared on the wire, or the step a handshake timed out in; ""
	// for none.
	Condition string
	// ReasonCode is the SASL code (SASLCodeAuth, ...) of a KindSasl
	// failure, -1 otherwise.
	ReasonCode int
	// OSCode is the raw OS error of a KindIo failure that carried one.
	OSCode int
}

func (e *Error) Error() string {
	return "weida_amqp: " + e.Message
}

// Is reports whether target is an *Error with the same code or the Kind
// of this error.
func (e *Error) Is(target error) bool {
	switch t := target.(type) {
	case *Error:
		return t.Code == e.Code
	case Kind:
		return t == e.Kind
	}
	return false
}

// One sentinel per code, for errors.Is.
var (
	ErrIO                    = sentinel(CodeIO)
	ErrRuntime               = sentinel(CodeRuntime)
	ErrDecode                = sentinel(CodeDecode)
	ErrEncode                = sentinel(CodeEncode)
	ErrBadProtocolHeader     = sentinel(CodeBadProtocolHeader)
	ErrSecurityLayerRequired = sentinel(CodeSecurityLayerRequired)
	ErrVersionMismatch       = sentinel(CodeVersionMismatch)
	ErrSASL                  = sentinel(CodeSASL)
	ErrNoSharedSASLMechanism = sentinel(CodeNoSharedSASLMechanism)
	ErrTLS                   = sentinel(CodeTLS)
	ErrConnectionClosed      = sentinel(CodeConnectionClosed)
	ErrLocal                 = sentinel(CodeLocal)
	ErrIdleTimeout           = sentinel(CodeIdleTimeout)
	ErrWriteTimeout          = sentinel(CodeWriteTimeout)
	ErrHandshakeTimeout      = sentinel(CodeHandshakeTimeout)
	ErrConnectionGone        = sentinel(CodeConnectionGone)
	ErrConfiguration         = sentinel(CodeConfiguration)

	ErrAgain  = sentinel(CodeAgain)
	ErrIntr   = sentinel(CodeIntr)
	ErrInval  = sentinel(CodeInval)
	ErrClosed = sentinel(CodeClosed)
	ErrPanic  = sentinel(CodePanic)
)

func sentinel(c Code) *Error {
	return newError(c, 0, c.String(), "", 0)
}

// newError is the error of the code c with the record's SASL reason, text,
// condition and OS error.
func newError(c Code, reason int, message, condition string, osCode int) *Error {
	err := &Error{Code: c, Kind: kindOf(c, condition), Message: message, Condition: condition, ReasonCode: -1}
	if c == CodeSASL {
		err.ReasonCode = reason
	}
	if err.Kind == KindIo {
		err.OSCode = osCode
	}
	if err.Message == "" {
		err.Message = c.String()
	}
	return err
}

// failure is the error of a failure of libweida_amqp (lib's Error).
func failure(f internal.Failure) error {
	return newError(Code(f.Code), f.Reason, f.Message, f.Condition, f.OSCode)
}

// configuration is ErrConfiguration with a message of this package: a
// name outside its set, a SASL choice the protocol cannot express (Python's
// Configuration of its own checks).
func configuration(format string, args ...any) error {
	return lib.Fail(int(CodeConfiguration), fmt.Sprintf(format, args...))
}

// inval is ErrInval with a message naming what is refused.
func inval(format string, args ...any) error {
	return lib.Fail(internal.EINVAL, fmt.Sprintf(format, args...))
}

// OutcomeError is a Send whose message went on the wire and whose wait for
// the outcome ended (its context's error is Err, which Unwrap returns):
// the outcome stays with the link, and Settled(ctx, DeliveryID) waits for
// it again.
type OutcomeError struct {
	DeliveryID uint32
	Err        error
}

func (e *OutcomeError) Error() string {
	return fmt.Sprintf("weida_amqp: delivery %d was sent, the wait for its outcome ended: %v", e.DeliveryID, e.Err)
}

// Unwrap is the error that ended the wait.
func (e *OutcomeError) Unwrap() error { return e.Err }
