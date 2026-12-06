package zmq

// #include "weida_zmq_go.h"
import "C"

import (
	"fmt"
	"strings"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Code is a status code of libweida_zmq (docs/c/zmq.md, "Errors"),
// positive.
type Code int

// The 18 codes of the library's own failures, in declaration order, and the
// ABI's five, the first of which, EAGAIN, is also the library's would-block.
const (
	CodeFSM            Code = C.WEIDA_ZMQ_EFSM
	CodeTerm           Code = C.WEIDA_ZMQ_ETERM
	CodeHostUnreach    Code = C.WEIDA_ZMQ_EHOSTUNREACH
	CodeMFile          Code = C.WEIDA_ZMQ_EMFILE
	CodeInvalidValue   Code = C.WEIDA_ZMQ_EINVALID_VALUE
	CodeProtoNoSupport Code = C.WEIDA_ZMQ_EPROTONOSUPPORT
	CodeNoCompatProto  Code = C.WEIDA_ZMQ_ENOCOMPATPROTO
	CodeAccess         Code = C.WEIDA_ZMQ_EACCES
	CodeAddrInUse      Code = C.WEIDA_ZMQ_EADDRINUSE
	CodeAddrNotAvail   Code = C.WEIDA_ZMQ_EADDRNOTAVAIL
	CodeNotSock        Code = C.WEIDA_ZMQ_ENOTSOCK
	CodeInterrupted    Code = C.WEIDA_ZMQ_EINTERRUPTED
	CodeMThread        Code = C.WEIDA_ZMQ_EMTHREAD
	CodeMsgSize        Code = C.WEIDA_ZMQ_EMSGSIZE
	CodeNotSup         Code = C.WEIDA_ZMQ_ENOTSUP
	CodeTimedOut       Code = C.WEIDA_ZMQ_ETIMEDOUT
	CodeNoEnt          Code = C.WEIDA_ZMQ_ENOENT
	CodeIO             Code = C.WEIDA_ZMQ_EIO

	CodeAgain  Code = C.WEIDA_ZMQ_EAGAIN
	CodeIntr   Code = C.WEIDA_ZMQ_EINTR
	CodeInval  Code = C.WEIDA_ZMQ_EINVAL
	CodeClosed Code = C.WEIDA_ZMQ_ECLOSED
	CodePanic  Code = C.WEIDA_ZMQ_EPANIC
)

// String is the code's description (weida_zmq_strerror), "unknown error"
// for a code the library does not define.
func (c Code) String() string {
	return C.GoString(C.weida_zmq_strerror(C.int(c)))
}

// Kind is what failed, named as the Python package's exception class for it
// (docs/libraries/zmq-py.md §9 item 6): libzmq's errno name for each of the
// library's codes and its would-block, a name of its own for each of the
// ABI's four other codes, and KindZmqError for a code this package does not
// know. A Kind is an error, so errors.Is(err, zmq.KindEFSM) is Python's
// `except EFSM`.
type Kind string

func (k Kind) Error() string { return string(k) }

// The 19 errno names: the library's 18 codes and EAGAIN.
const (
	KindEAGAIN          Kind = "EAGAIN"
	KindEFSM            Kind = "EFSM"
	KindETERM           Kind = "ETERM"
	KindEHOSTUNREACH    Kind = "EHOSTUNREACH"
	KindEMFILE          Kind = "EMFILE"
	KindEINVAL          Kind = "EINVAL"
	KindEPROTONOSUPPORT Kind = "EPROTONOSUPPORT"
	KindENOCOMPATPROTO  Kind = "ENOCOMPATPROTO"
	KindEACCES          Kind = "EACCES"
	KindEADDRINUSE      Kind = "EADDRINUSE"
	KindEADDRNOTAVAIL   Kind = "EADDRNOTAVAIL"
	KindENOTSOCK        Kind = "ENOTSOCK"
	KindEINTR           Kind = "EINTR"
	KindEMTHREAD        Kind = "EMTHREAD"
	KindEMSGSIZE        Kind = "EMSGSIZE"
	KindENOTSUP         Kind = "ENOTSUP"
	KindETIMEDOUT       Kind = "ETIMEDOUT"
	KindENOENT          Kind = "ENOENT"
	KindEIO             Kind = "EIO"
)

// The kinds of the ABI's four other codes, and the base: the kind of a code
// this package does not know.
const (
	KindInvalidArgument Kind = "InvalidArgument"
	KindClosed          Kind = "Closed"
	KindPanic           Kind = "Panic"
	KindInterrupted     Kind = "Interrupted"

	KindZmqError Kind = "ZmqError"
)

// kinds is the kind of every code: WEIDA_ZMQ_EINVALID_VALUE is libzmq's
// EINVAL and WEIDA_ZMQ_EINTERRUPTED its EINTR, while the ABI's own
// WEIDA_ZMQ_EINVAL and WEIDA_ZMQ_EINTR are a caller's mistake and a signal.
var kinds = map[Code]Kind{
	CodeFSM:            KindEFSM,
	CodeTerm:           KindETERM,
	CodeHostUnreach:    KindEHOSTUNREACH,
	CodeMFile:          KindEMFILE,
	CodeInvalidValue:   KindEINVAL,
	CodeProtoNoSupport: KindEPROTONOSUPPORT,
	CodeNoCompatProto:  KindENOCOMPATPROTO,
	CodeAccess:         KindEACCES,
	CodeAddrInUse:      KindEADDRINUSE,
	CodeAddrNotAvail:   KindEADDRNOTAVAIL,
	CodeNotSock:        KindENOTSOCK,
	CodeInterrupted:    KindEINTR,
	CodeMThread:        KindEMTHREAD,
	CodeMsgSize:        KindEMSGSIZE,
	CodeNotSup:         KindENOTSUP,
	CodeTimedOut:       KindETIMEDOUT,
	CodeNoEnt:          KindENOENT,
	CodeIO:             KindEIO,

	CodeAgain:  KindEAGAIN,
	CodeIntr:   KindInterrupted,
	CodeInval:  KindInvalidArgument,
	CodeClosed: KindClosed,
	CodePanic:  KindPanic,
}

// kindOf is the kind of the code c, KindZmqError for one this package does
// not know.
func kindOf(c Code) Kind {
	if k, ok := kinds[c]; ok {
		return k
	}
	return KindZmqError
}

// Error is a failure of libweida_zmq, with the record the failing call left.
//
// errors.Is matches it against the sentinel of its code
// (errors.Is(err, zmq.ErrFSM)) and against its Kind
// (errors.Is(err, zmq.KindEFSM)); errors.As gives the record.
//
// Two failures share CodeAgain: the library's own EAGAIN (an expired
// ZMQ_SNDTIMEO or ZMQ_RCVTIMEO, a nowait call that found nothing, a
// monitor that dropped events), whose Errno is "EAGAIN", and a nowait call
// that found the socket held by an operation in flight, whose Errno is "".
// A caller's own wait giving up is not an *Error: a method returns its
// context's error.
type Error struct {
	Code Code
	// Kind is what failed, the Python package's exception class.
	Kind Kind
	// Errno is libzmq's errno name the library recorded with the failure
	// (weida_zmq_last_error_errno), whatever code the ABI gave it: "EINVAL"
	// for CodeInvalidValue, "EAGAIN" for the library's own EAGAIN; "" for a
	// failure of the ABI's own.
	Errno string
	// Message is the library's text without its leading errno name
	// (Python's cause), or the code's description when the failure has none.
	Message string
}

func (e *Error) Error() string {
	return "weida_zmq: " + string(e.Kind) + ": " + e.Message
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
	ErrFSM            = sentinel(CodeFSM)
	ErrTerm           = sentinel(CodeTerm)
	ErrHostUnreach    = sentinel(CodeHostUnreach)
	ErrMFile          = sentinel(CodeMFile)
	ErrInvalidValue   = sentinel(CodeInvalidValue)
	ErrProtoNoSupport = sentinel(CodeProtoNoSupport)
	ErrNoCompatProto  = sentinel(CodeNoCompatProto)
	ErrAccess         = sentinel(CodeAccess)
	ErrAddrInUse      = sentinel(CodeAddrInUse)
	ErrAddrNotAvail   = sentinel(CodeAddrNotAvail)
	ErrNotSock        = sentinel(CodeNotSock)
	ErrInterrupted    = sentinel(CodeInterrupted)
	ErrMThread        = sentinel(CodeMThread)
	ErrMsgSize        = sentinel(CodeMsgSize)
	ErrNotSup         = sentinel(CodeNotSup)
	ErrTimedOut       = sentinel(CodeTimedOut)
	ErrNoEnt          = sentinel(CodeNoEnt)
	ErrIO             = sentinel(CodeIO)

	ErrAgain  = sentinel(CodeAgain)
	ErrIntr   = sentinel(CodeIntr)
	ErrInval  = sentinel(CodeInval)
	ErrClosed = sentinel(CodeClosed)
	ErrPanic  = sentinel(CodePanic)
)

func sentinel(c Code) *Error {
	return newError(c, "", "")
}

// newError is the error of the code c with libzmq's errno name and the
// library's text, whose leading errno name it drops (Message is the cause).
func newError(c Code, errno, message string) *Error {
	if errno != "" {
		message = strings.TrimPrefix(message, errno+": ")
	}
	if message == "" {
		message = c.String()
	}
	return &Error{Code: c, Kind: kindOf(c), Errno: errno, Message: message}
}

// failure is the error of a failure of libweida_zmq (lib's Error).
func failure(f internal.Failure) error {
	return newError(Code(f.Code), f.Errno, f.Message)
}

// refused is the library's EINVAL (CodeInvalidValue, Kind "EINVAL") with a
// message of this package's own: a value the library's rules refuse that the
// package finds before calling C (an empty message, a routing id, an option
// value of the wrong kind).
func refused(format string, args ...any) *Error {
	return &Error{Code: CodeInvalidValue, Kind: KindEINVAL, Errno: "EINVAL", Message: fmt.Sprintf(format, args...)}
}

// notSock is libzmq's ENOTSOCK with a message of this package's own: a call
// on a socket that was closed or split.
func notSock(message string) *Error {
	return &Error{Code: CodeNotSock, Kind: KindENOTSOCK, Errno: "ENOTSOCK", Message: message}
}
