package http

// #include "weida_http_go.h"
import "C"

import "git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"

// Code is a status code of libweida_http (docs/c/http.md, "Errors"),
// positive.
type Code int

// The 14 variants of the library's error, in declaration order, and the
// ABI's own five codes.
const (
	CodeIO               Code = C.WEIDA_HTTP_EIO
	CodeRuntime          Code = C.WEIDA_HTTP_ERUNTIME
	CodeDecode           Code = C.WEIDA_HTTP_EDECODE
	CodeEncode           Code = C.WEIDA_HTTP_EENCODE
	CodeTLS              Code = C.WEIDA_HTTP_ETLS
	CodeTimeout          Code = C.WEIDA_HTTP_ETIMEOUT
	CodeProtocol         Code = C.WEIDA_HTTP_EPROTOCOL
	CodeReset            Code = C.WEIDA_HTTP_ERESET
	CodeGoingAway        Code = C.WEIDA_HTTP_EGOING_AWAY
	CodeConnectionClosed Code = C.WEIDA_HTTP_ECONNECTION_CLOSED
	CodeTooLarge         Code = C.WEIDA_HTTP_ETOO_LARGE
	CodeUnsupported      Code = C.WEIDA_HTTP_EUNSUPPORTED
	CodeConfiguration    Code = C.WEIDA_HTTP_ECONFIGURATION
	CodeInvalidURL       Code = C.WEIDA_HTTP_EINVALID_URL

	CodeAgain  Code = C.WEIDA_HTTP_EAGAIN
	CodeIntr   Code = C.WEIDA_HTTP_EINTR
	CodeInval  Code = C.WEIDA_HTTP_EINVAL
	CodeClosed Code = C.WEIDA_HTTP_ECLOSED
	CodePanic  Code = C.WEIDA_HTTP_EPANIC
)

// String is the code's description (weida_http_strerror), "unknown error"
// for a code the library does not define.
func (c Code) String() string {
	return C.GoString(C.weida_http_strerror(C.int(c)))
}

// Kind is what failed, named as the Python package's exception class for it
// (docs/libraries/http-py.md §7): one per variant of the library's error,
// four for the ABI's own codes, and KindHttpError for a code this package
// does not know. A Kind is an error, so errors.Is(err, http.KindTimeout) is
// Python's `except Timeout`.
type Kind string

func (k Kind) Error() string { return string(k) }

// The kinds of the 14 variants, named as Python names them: the variant's
// name, but DecodeError, EncodeError and ProtocolError with a suffix and
// ConnectionClosed for the variant Closed (the ABI's Closed is a closed
// handle).
const (
	KindIo               Kind = "Io"
	KindRuntime          Kind = "Runtime"
	KindDecodeError      Kind = "DecodeError"
	KindEncodeError      Kind = "EncodeError"
	KindTls              Kind = "Tls"
	KindTimeout          Kind = "Timeout"
	KindProtocolError    Kind = "ProtocolError"
	KindReset            Kind = "Reset"
	KindGoingAway        Kind = "GoingAway"
	KindConnectionClosed Kind = "ConnectionClosed"
	KindTooLarge         Kind = "TooLarge"
	KindUnsupported      Kind = "Unsupported"
	KindConfiguration    Kind = "Configuration"
	KindInvalidUrl       Kind = "InvalidUrl"
)

// The four kinds of the ABI's own codes, and the base: the kind of a code
// this package does not know.
const (
	KindInvalidArgument Kind = "InvalidArgument"
	KindClosed          Kind = "Closed"
	KindPanic           Kind = "Panic"
	KindInterrupted     Kind = "Interrupted"

	KindHttpError Kind = "HttpError"
)

// kinds is the kind of each code, Python's _errors._BY_NAME.
var kinds = map[Code]Kind{
	CodeIO:               KindIo,
	CodeRuntime:          KindRuntime,
	CodeDecode:           KindDecodeError,
	CodeEncode:           KindEncodeError,
	CodeTLS:              KindTls,
	CodeTimeout:          KindTimeout,
	CodeProtocol:         KindProtocolError,
	CodeReset:            KindReset,
	CodeGoingAway:        KindGoingAway,
	CodeConnectionClosed: KindConnectionClosed,
	CodeTooLarge:         KindTooLarge,
	CodeUnsupported:      KindUnsupported,
	CodeConfiguration:    KindConfiguration,
	CodeInvalidURL:       KindInvalidUrl,
	// The ABI's own codes: EAGAIN is the caller's wait giving up, which is
	// what Timeout means to the caller of a blocking call.
	CodeAgain:  KindTimeout,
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
	return KindHttpError
}

// Error is a failure of libweida_http, with the record the failing call
// left.
//
// errors.Is matches it against the sentinel of its code
// (errors.Is(err, http.ErrTooLarge)) and against its Kind
// (errors.Is(err, http.KindTooLarge)); errors.As gives the record.
type Error struct {
	Code Code
	// Kind is what failed, the Python package's exception class.
	Kind Kind
	// Message is the library's text (Python's cause), or the code's
	// description when the failure has none.
	Message string
	// Condition is what the library names beyond its text: the step of a
	// KindTimeout ("the TCP connect", "the response head"), the feature of
	// a KindUnsupported ("CONNECT"); "" otherwise.
	Condition string
	// OSCode is the raw OS error of a KindIo failure that carried one, 0
	// otherwise (Python's os_errno).
	OSCode int
	// ReasonCode is the error code of a KindReset (an HTTP/2 RST_STREAM or
	// an HTTP/3 stream reset, saturated to a C int), -1 otherwise
	// (Python's reason_code).
	ReasonCode int
	// Max is the cap of a KindTooLarge, in bytes: the max the caller
	// named; -1 otherwise.
	Max int64
}

func (e *Error) Error() string {
	return "weida_http: " + e.Message
}

// Is reports whether target is an *Error with the same code or the Kind of
// this error.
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
	ErrIO               = sentinel(CodeIO)
	ErrRuntime          = sentinel(CodeRuntime)
	ErrDecode           = sentinel(CodeDecode)
	ErrEncode           = sentinel(CodeEncode)
	ErrTLS              = sentinel(CodeTLS)
	ErrTimeout          = sentinel(CodeTimeout)
	ErrProtocol         = sentinel(CodeProtocol)
	ErrReset            = sentinel(CodeReset)
	ErrGoingAway        = sentinel(CodeGoingAway)
	ErrConnectionClosed = sentinel(CodeConnectionClosed)
	ErrTooLarge         = sentinel(CodeTooLarge)
	ErrUnsupported      = sentinel(CodeUnsupported)
	ErrConfiguration    = sentinel(CodeConfiguration)
	ErrInvalidURL       = sentinel(CodeInvalidURL)

	ErrAgain  = sentinel(CodeAgain)
	ErrIntr   = sentinel(CodeIntr)
	ErrInval  = sentinel(CodeInval)
	ErrClosed = sentinel(CodeClosed)
	ErrPanic  = sentinel(CodePanic)
)

func sentinel(c Code) *Error {
	return newError(internal.Failure{Code: int(c), Max: -1})
}

// newError is the error of the failure f: its code's kind, its text (the
// code's description when it has none), and the fields of the record that
// belong to that kind.
func newError(f internal.Failure) *Error {
	c := Code(f.Code)
	err := &Error{Code: c, Kind: kindOf(c), Message: f.Message, Condition: f.Condition, ReasonCode: -1, Max: -1}
	switch c {
	case CodeIO:
		err.OSCode = f.OSCode
	case CodeReset:
		err.ReasonCode = f.Reason
	case CodeTooLarge:
		err.Max = f.Max
	}
	if err.Message == "" {
		err.Message = c.String()
	}
	return err
}

// failure is the error of a failure of libweida_http (lib's Error).
func failure(f internal.Failure) error {
	return newError(f)
}
