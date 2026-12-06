package nng

// #include "weida_nng_go.h"
import "C"

import (
	"strings"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Code is a status code of libweida_nng (docs/c/nng.md, "Errors"),
// positive.
type Code int

// The 23 variants of the library's error, in declaration order, and the
// ABI's own five codes. Four variants are named like an ABI code and mean
// something else (docs/c/nng.md, "Errors"): CodeObjectClosed is NNG's
// ECLOSED (the socket was closed by CloseSocket or a shutdown) where
// CodeClosed is the ABI's (the handle was released), CodeInvalidValue
// NNG's EINVAL where CodeInval is a value refused before the library saw
// it, CodeWouldBlock NNG's EAGAIN where CodeAgain is a wait giving up, and
// CodeInterrupted NNG's EINTR where CodeIntr is a signal.
const (
	CodeState        Code = C.WEIDA_NNG_ESTATE
	CodeTimedOut     Code = C.WEIDA_NNG_ETIMEDOUT
	CodeObjectClosed Code = C.WEIDA_NNG_EOBJECT_CLOSED
	CodeMsgSize      Code = C.WEIDA_NNG_EMSGSIZE
	CodeConnRefused  Code = C.WEIDA_NNG_ECONNREFUSED
	CodeConnAborted  Code = C.WEIDA_NNG_ECONNABORTED
	CodeConnReset    Code = C.WEIDA_NNG_ECONNRESET
	CodeUnreachable  Code = C.WEIDA_NNG_EUNREACHABLE
	CodeAddrInUse    Code = C.WEIDA_NNG_EADDRINUSE
	CodeAddrInval    Code = C.WEIDA_NNG_EADDRINVAL
	CodeNotSup       Code = C.WEIDA_NNG_ENOTSUP
	CodeInvalidValue Code = C.WEIDA_NNG_EINVALID_VALUE
	CodeWouldBlock   Code = C.WEIDA_NNG_EWOULD_BLOCK
	CodeProto        Code = C.WEIDA_NNG_EPROTO
	CodePeerAuth     Code = C.WEIDA_NNG_EPEERAUTH
	CodePerm         Code = C.WEIDA_NNG_EPERM
	CodeNoEnt        Code = C.WEIDA_NNG_ENOENT
	CodeReadOnly     Code = C.WEIDA_NNG_EREADONLY
	CodeWriteOnly    Code = C.WEIDA_NNG_EWRITEONLY
	CodeCanceled     Code = C.WEIDA_NNG_ECANCELED
	CodeInterrupted  Code = C.WEIDA_NNG_EINTERRUPTED
	CodeNoFiles      Code = C.WEIDA_NNG_ENOFILES
	CodeSysErr       Code = C.WEIDA_NNG_ESYSERR

	CodeAgain  Code = C.WEIDA_NNG_EAGAIN
	CodeIntr   Code = C.WEIDA_NNG_EINTR
	CodeInval  Code = C.WEIDA_NNG_EINVAL
	CodeClosed Code = C.WEIDA_NNG_ECLOSED
	CodePanic  Code = C.WEIDA_NNG_EPANIC
)

// String is the code's description (weida_nng_strerror), "unknown error"
// for a code the library does not define.
func (c Code) String() string {
	return C.GoString(C.weida_nng_strerror(C.int(c)))
}

// Kind is what failed, named as the Python package's exception class for
// it (docs/libraries/nng-py.md §9 item 7): NNG's errno for each of the 23
// variants, InvalidArgument, Closed and Panic for the ABI's own codes, and
// NngError for a code this package does not know. A Kind is an error, so
// errors.Is(err, nng.KindESTATE) is Python's `except ESTATE`.
type Kind string

func (k Kind) Error() string { return string(k) }

// The 23 kinds of the library's variants, named as NNG names them.
const (
	KindESTATE       Kind = "ESTATE"
	KindETIMEDOUT    Kind = "ETIMEDOUT"
	KindECLOSED      Kind = "ECLOSED"
	KindEMSGSIZE     Kind = "EMSGSIZE"
	KindECONNREFUSED Kind = "ECONNREFUSED"
	KindECONNABORTED Kind = "ECONNABORTED"
	KindECONNRESET   Kind = "ECONNRESET"
	KindEUNREACHABLE Kind = "EUNREACHABLE"
	KindEADDRINUSE   Kind = "EADDRINUSE"
	KindEADDRINVAL   Kind = "EADDRINVAL"
	KindENOTSUP      Kind = "ENOTSUP"
	KindEINVAL       Kind = "EINVAL"
	KindEAGAIN       Kind = "EAGAIN"
	KindEPROTO       Kind = "EPROTO"
	KindEPEERAUTH    Kind = "EPEERAUTH"
	KindEPERM        Kind = "EPERM"
	KindENOENT       Kind = "ENOENT"
	KindEREADONLY    Kind = "EREADONLY"
	KindEWRITEONLY   Kind = "EWRITEONLY"
	KindECANCELED    Kind = "ECANCELED"
	KindEINTR        Kind = "EINTR"
	KindENOFILES     Kind = "ENOFILES"
	KindESYSERR      Kind = "ESYSERR"
)

// The three kinds of the ABI's own codes that have no NNG name, and the
// base: the kind of a code this package does not know.
const (
	KindInvalidArgument Kind = "InvalidArgument"
	KindClosed          Kind = "Closed"
	KindPanic           Kind = "Panic"

	KindNngError Kind = "NngError"
)

// kinds is the kind of every code, Python's _errors table: the four
// variants named like ABI codes are NNG's names, and the ABI's EAGAIN,
// the caller's own wait giving up, is ETIMEDOUT, which is what it means to
// the caller of a blocking receive.
var kinds = map[Code]Kind{
	CodeState:        KindESTATE,
	CodeTimedOut:     KindETIMEDOUT,
	CodeObjectClosed: KindECLOSED,
	CodeMsgSize:      KindEMSGSIZE,
	CodeConnRefused:  KindECONNREFUSED,
	CodeConnAborted:  KindECONNABORTED,
	CodeConnReset:    KindECONNRESET,
	CodeUnreachable:  KindEUNREACHABLE,
	CodeAddrInUse:    KindEADDRINUSE,
	CodeAddrInval:    KindEADDRINVAL,
	CodeNotSup:       KindENOTSUP,
	CodeInvalidValue: KindEINVAL,
	CodeWouldBlock:   KindEAGAIN,
	CodeProto:        KindEPROTO,
	CodePeerAuth:     KindEPEERAUTH,
	CodePerm:         KindEPERM,
	CodeNoEnt:        KindENOENT,
	CodeReadOnly:     KindEREADONLY,
	CodeWriteOnly:    KindEWRITEONLY,
	CodeCanceled:     KindECANCELED,
	CodeInterrupted:  KindEINTR,
	CodeNoFiles:      KindENOFILES,
	CodeSysErr:       KindESYSERR,

	CodeAgain:  KindETIMEDOUT,
	CodeIntr:   KindEINTR,
	CodeInval:  KindInvalidArgument,
	CodeClosed: KindClosed,
	CodePanic:  KindPanic,
}

// Kind is the kind of the code, KindNngError for one this package does not
// know.
func (c Code) Kind() Kind {
	if k, ok := kinds[c]; ok {
		return k
	}
	return KindNngError
}

// Error is a failure of libweida_nng, with the record the failing call
// left.
//
// errors.Is matches it against the sentinel of its code
// (errors.Is(err, nng.ErrState)) and against its Kind
// (errors.Is(err, nng.KindESTATE)); errors.As gives the record.
type Error struct {
	Code Code
	// Kind is what failed, NNG's errno, the Python package's exception
	// class.
	Kind Kind
	// Message is the library's text without the "NNG_E...: " it starts
	// with, which is Condition (Python's cause), or the code's description
	// when the failure has none.
	Message string
	// Condition is NNG's name for the failure ("NNG_ESTATE"), "" for the
	// ABI's own codes and for a failure this package found itself.
	Condition string
	// Cause is, for a dial whose pipe the socket's pipe-event gate
	// refused because the loop serving it went away, why it went away
	// (ErrPipeEventsStopped, ErrPipeEventsPanicked, its context's cause):
	// Python's __cause__. Unwrap returns it.
	Cause error
}

func (e *Error) Error() string {
	if e.Condition != "" {
		return "weida_nng: " + e.Condition + ": " + e.Message
	}
	return "weida_nng: " + e.Message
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

// Unwrap is the cause of a refusal by the pipe-event gate, nil for none.
func (e *Error) Unwrap() error { return e.Cause }

// One sentinel per code, for errors.Is.
var (
	ErrState        = sentinel(CodeState)
	ErrTimedOut     = sentinel(CodeTimedOut)
	ErrObjectClosed = sentinel(CodeObjectClosed)
	ErrMsgSize      = sentinel(CodeMsgSize)
	ErrConnRefused  = sentinel(CodeConnRefused)
	ErrConnAborted  = sentinel(CodeConnAborted)
	ErrConnReset    = sentinel(CodeConnReset)
	ErrUnreachable  = sentinel(CodeUnreachable)
	ErrAddrInUse    = sentinel(CodeAddrInUse)
	ErrAddrInval    = sentinel(CodeAddrInval)
	ErrNotSup       = sentinel(CodeNotSup)
	ErrInvalidValue = sentinel(CodeInvalidValue)
	ErrWouldBlock   = sentinel(CodeWouldBlock)
	ErrProto        = sentinel(CodeProto)
	ErrPeerAuth     = sentinel(CodePeerAuth)
	ErrPerm         = sentinel(CodePerm)
	ErrNoEnt        = sentinel(CodeNoEnt)
	ErrReadOnly     = sentinel(CodeReadOnly)
	ErrWriteOnly    = sentinel(CodeWriteOnly)
	ErrCanceled     = sentinel(CodeCanceled)
	ErrInterrupted  = sentinel(CodeInterrupted)
	ErrNoFiles      = sentinel(CodeNoFiles)
	ErrSysErr       = sentinel(CodeSysErr)

	ErrAgain  = sentinel(CodeAgain)
	ErrIntr   = sentinel(CodeIntr)
	ErrInval  = sentinel(CodeInval)
	ErrClosed = sentinel(CodeClosed)
	ErrPanic  = sentinel(CodePanic)
)

func sentinel(c Code) *Error {
	return newError(c, c.String(), "")
}

// newError is the error of the code c with the library's text and its
// condition; the text loses the "<condition>: " it starts with.
func newError(c Code, message, condition string) *Error {
	if condition != "" {
		message = strings.TrimPrefix(message, condition+": ")
	}
	if message == "" {
		message = c.String()
	}
	return &Error{Code: c, Kind: c.Kind(), Message: message, Condition: condition}
}

// failure is the error of a failure of libweida_nng (lib's Error).
func failure(f internal.Failure) error {
	return newError(Code(f.Code), f.Message, f.Condition)
}

// wouldBlock is NNG's EAGAIN, for a RecvNowait that found nothing (the
// ABI's own EAGAIN is a wait giving up, which RecvNowait does not wait
// for).
func wouldBlock() error {
	return newError(CodeWouldBlock, "the operation would block", "NNG_EAGAIN")
}
