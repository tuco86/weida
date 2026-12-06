package nats

// #include "weida_nats_go.h"
import "C"

import (
	"fmt"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Code is a status code of libweida_nats (docs/c/nats.md, "Errors"),
// positive.
type Code int

// The 25 variants of the library's error, in declaration order, and the
// ABI's own five codes.
const (
	CodeIO                     Code = C.WEIDA_NATS_EIO
	CodeRuntime                Code = C.WEIDA_NATS_ERUNTIME
	CodeDecode                 Code = C.WEIDA_NATS_EDECODE
	CodeEncode                 Code = C.WEIDA_NATS_EENCODE
	CodeProtocol               Code = C.WEIDA_NATS_EPROTOCOL
	CodeServer                 Code = C.WEIDA_NATS_ESERVER
	CodeAuthenticationRequired Code = C.WEIDA_NATS_EAUTHENTICATION_REQUIRED
	CodeNonceMissing           Code = C.WEIDA_NATS_ENONCE_MISSING
	CodeSignature              Code = C.WEIDA_NATS_ESIGNATURE
	CodeTLSRequired            Code = C.WEIDA_NATS_ETLS_REQUIRED
	CodeTLSUnsupported         Code = C.WEIDA_NATS_ETLS_UNSUPPORTED
	CodeTLS                    Code = C.WEIDA_NATS_ETLS
	CodePayloadTooLarge        Code = C.WEIDA_NATS_EPAYLOAD_TOO_LARGE
	CodeControlLineTooLong     Code = C.WEIDA_NATS_ECONTROL_LINE_TOO_LONG
	CodeHeadersUnsupported     Code = C.WEIDA_NATS_EHEADERS_UNSUPPORTED
	CodeNoResponders           Code = C.WEIDA_NATS_ENO_RESPONDERS
	CodeRequestTimeout         Code = C.WEIDA_NATS_EREQUEST_TIMEOUT
	CodeStaleConnection        Code = C.WEIDA_NATS_ESTALE_CONNECTION
	CodeHandshakeTimeout       Code = C.WEIDA_NATS_EHANDSHAKE_TIMEOUT
	CodeWriteTimeout           Code = C.WEIDA_NATS_EWRITE_TIMEOUT
	CodeConnectionGone         Code = C.WEIDA_NATS_ECONNECTION_GONE
	CodeTooManySubscriptions   Code = C.WEIDA_NATS_ETOO_MANY_SUBSCRIPTIONS
	CodeTooManyPendingRequests Code = C.WEIDA_NATS_ETOO_MANY_PENDING_REQUESTS
	CodeInvalidSubject         Code = C.WEIDA_NATS_EINVALID_SUBJECT
	CodeConfiguration          Code = C.WEIDA_NATS_ECONFIGURATION

	CodeAgain  Code = C.WEIDA_NATS_EAGAIN
	CodeIntr   Code = C.WEIDA_NATS_EINTR
	CodeInval  Code = C.WEIDA_NATS_EINVAL
	CodeClosed Code = C.WEIDA_NATS_ECLOSED
	CodePanic  Code = C.WEIDA_NATS_EPANIC
)

// String is the code's description (weida_nats_strerror), "unknown error"
// for a code the library does not define.
func (c Code) String() string {
	return C.GoString(C.weida_nats_strerror(C.int(c)))
}

// Kind is what failed, named as the Python package's exception class for
// it (docs/libraries/nats-py.md §5): one per variant of the library's
// error, the CamelCase of its constant's name, four for the ABI's own
// codes, and KindNatsError for a code this package does not know. A Kind
// is an error, so errors.Is(err, nats.KindNoResponders) is Python's
// `except NoResponders`.
type Kind string

func (k Kind) Error() string { return string(k) }

// The 25 kinds of the library's codes.
const (
	KindIo                     Kind = "Io"
	KindRuntime                Kind = "Runtime"
	KindDecode                 Kind = "Decode"
	KindEncode                 Kind = "Encode"
	KindProtocol               Kind = "Protocol"
	KindServer                 Kind = "Server"
	KindAuthenticationRequired Kind = "AuthenticationRequired"
	KindNonceMissing           Kind = "NonceMissing"
	KindSignature              Kind = "Signature"
	KindTlsRequired            Kind = "TlsRequired"
	KindTlsUnsupported         Kind = "TlsUnsupported"
	KindTls                    Kind = "Tls"
	KindPayloadTooLarge        Kind = "PayloadTooLarge"
	KindControlLineTooLong     Kind = "ControlLineTooLong"
	KindHeadersUnsupported     Kind = "HeadersUnsupported"
	KindNoResponders           Kind = "NoResponders"
	KindRequestTimeout         Kind = "RequestTimeout"
	KindStaleConnection        Kind = "StaleConnection"
	KindHandshakeTimeout       Kind = "HandshakeTimeout"
	KindWriteTimeout           Kind = "WriteTimeout"
	KindConnectionGone         Kind = "ConnectionGone"
	KindTooManySubscriptions   Kind = "TooManySubscriptions"
	KindTooManyPendingRequests Kind = "TooManyPendingRequests"
	KindInvalidSubject         Kind = "InvalidSubject"
	KindConfiguration          Kind = "Configuration"
)

// The four kinds of the ABI's own codes, and the base: the kind of a code
// this package does not know.
const (
	KindInvalidArgument Kind = "InvalidArgument"
	KindClosed          Kind = "Closed"
	KindPanic           Kind = "Panic"
	KindInterrupted     Kind = "Interrupted"

	KindNatsError Kind = "NatsError"
)

// kinds is the kind of every code, Python's _errors._BY_CODE.
var kinds = map[Code]Kind{
	CodeIO:                     KindIo,
	CodeRuntime:                KindRuntime,
	CodeDecode:                 KindDecode,
	CodeEncode:                 KindEncode,
	CodeProtocol:               KindProtocol,
	CodeServer:                 KindServer,
	CodeAuthenticationRequired: KindAuthenticationRequired,
	CodeNonceMissing:           KindNonceMissing,
	CodeSignature:              KindSignature,
	CodeTLSRequired:            KindTlsRequired,
	CodeTLSUnsupported:         KindTlsUnsupported,
	CodeTLS:                    KindTls,
	CodePayloadTooLarge:        KindPayloadTooLarge,
	CodeControlLineTooLong:     KindControlLineTooLong,
	CodeHeadersUnsupported:     KindHeadersUnsupported,
	CodeNoResponders:           KindNoResponders,
	CodeRequestTimeout:         KindRequestTimeout,
	CodeStaleConnection:        KindStaleConnection,
	CodeHandshakeTimeout:       KindHandshakeTimeout,
	CodeWriteTimeout:           KindWriteTimeout,
	CodeConnectionGone:         KindConnectionGone,
	CodeTooManySubscriptions:   KindTooManySubscriptions,
	CodeTooManyPendingRequests: KindTooManyPendingRequests,
	CodeInvalidSubject:         KindInvalidSubject,
	CodeConfiguration:          KindConfiguration,
	// The ABI's own codes: EAGAIN is the caller's wait giving up, which is
	// what RequestTimeout means to the caller of a receive.
	CodeAgain:  KindRequestTimeout,
	CodeIntr:   KindInterrupted,
	CodeInval:  KindInvalidArgument,
	CodeClosed: KindClosed,
	CodePanic:  KindPanic,
}

// kindOf is the kind of the code c, Python's _errors.class_of.
func kindOf(c Code) Kind {
	if k, ok := kinds[c]; ok {
		return k
	}
	return KindNatsError
}

// Error is a failure of libweida_nats, with the record the failing call
// left.
//
// errors.Is matches it against the sentinel of its code
// (errors.Is(err, nats.ErrNoResponders)) and against its Kind
// (errors.Is(err, nats.KindNoResponders)); errors.As gives the record.
type Error struct {
	Code Code
	// Kind is what failed, the Python package's exception class.
	Kind Kind
	// Message is the library's text (Python's cause), or the code's
	// description when the failure has none.
	Message string
	// Condition is what the failure names beyond its text: the rule a
	// subject broke, the server's sentence of an -ERR, the step of the
	// handshake that was waiting; "" otherwise.
	Condition string
	// Max is the bound that was exceeded (the server's max_payload, the
	// control line's, the table's size), -1 for none.
	Max int64
	// OSCode is the raw OS error of a KindIo failure that carried one.
	OSCode int
	// Cause is, for a failed connect, why its signer refused
	// (NonceRequest.Refuse) or what ended the loop serving it
	// (ErrSignerStopped, ErrSignerPanicked, its context's cause): Python's
	// __cause__. Unwrap returns it.
	Cause error
}

func (e *Error) Error() string {
	return "weida_nats: " + e.Message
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

// Unwrap is the signer's cause, nil for none.
func (e *Error) Unwrap() error { return e.Cause }

// One sentinel per code, for errors.Is.
var (
	ErrIO                     = sentinel(CodeIO)
	ErrRuntime                = sentinel(CodeRuntime)
	ErrDecode                 = sentinel(CodeDecode)
	ErrEncode                 = sentinel(CodeEncode)
	ErrProtocol               = sentinel(CodeProtocol)
	ErrServer                 = sentinel(CodeServer)
	ErrAuthenticationRequired = sentinel(CodeAuthenticationRequired)
	ErrNonceMissing           = sentinel(CodeNonceMissing)
	ErrSignature              = sentinel(CodeSignature)
	ErrTLSRequired            = sentinel(CodeTLSRequired)
	ErrTLSUnsupported         = sentinel(CodeTLSUnsupported)
	ErrTLS                    = sentinel(CodeTLS)
	ErrPayloadTooLarge        = sentinel(CodePayloadTooLarge)
	ErrControlLineTooLong     = sentinel(CodeControlLineTooLong)
	ErrHeadersUnsupported     = sentinel(CodeHeadersUnsupported)
	ErrNoResponders           = sentinel(CodeNoResponders)
	ErrRequestTimeout         = sentinel(CodeRequestTimeout)
	ErrStaleConnection        = sentinel(CodeStaleConnection)
	ErrHandshakeTimeout       = sentinel(CodeHandshakeTimeout)
	ErrWriteTimeout           = sentinel(CodeWriteTimeout)
	ErrConnectionGone         = sentinel(CodeConnectionGone)
	ErrTooManySubscriptions   = sentinel(CodeTooManySubscriptions)
	ErrTooManyPendingRequests = sentinel(CodeTooManyPendingRequests)
	ErrInvalidSubject         = sentinel(CodeInvalidSubject)
	ErrConfiguration          = sentinel(CodeConfiguration)

	ErrAgain  = sentinel(CodeAgain)
	ErrIntr   = sentinel(CodeIntr)
	ErrInval  = sentinel(CodeInval)
	ErrClosed = sentinel(CodeClosed)
	ErrPanic  = sentinel(CodePanic)
)

func sentinel(c Code) *Error {
	return newError(c, c.String(), "", -1, 0)
}

// newError is the error of the code c with the record's text, condition,
// bound (-1 for none) and OS error.
func newError(c Code, message, condition string, max int64, osCode int) *Error {
	err := &Error{Code: c, Kind: kindOf(c), Message: message, Condition: condition, Max: max}
	if max < 0 {
		err.Max = -1
	}
	if err.Kind == KindIo {
		err.OSCode = osCode
	}
	if err.Message == "" {
		err.Message = c.String()
	}
	return err
}

// failure is the error of a failure of libweida_nats (lib's Error).
func failure(f internal.Failure) error {
	return newError(Code(f.Code), f.Message, f.Condition, f.Max, f.OSCode)
}

// configuration is the ErrConfiguration of a value this package refuses
// where it is given (a negative duration, a contradiction of options), the
// class the Python package raises for it.
func configuration(format string, args ...any) error {
	return lib.Fail(int(CodeConfiguration), fmt.Sprintf(format, args...))
}
