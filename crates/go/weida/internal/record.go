// Package internal is the infrastructure every package of the module
// shares: the record of a failure, handles, waiting in Go's netpoller,
// request queues, values crossing cgo, and the client TLS terms. README.md
// beside this file is the contract a protocol package follows.
//
// cgo gives each package its own C types, so nothing here takes a C type of
// another package: pointers cross as unsafe.Pointer or as a type parameter
// (CString[C.char]), lengths as Go integers, and the record of a failure as
// *Record, which a package converts to its own *C.weida_go_error.
package internal

/*
#cgo CFLAGS: -I${SRCDIR}/../include

// Every generated header, so that building this package compiles them all
// in one translation unit: the C compilers of every platform see each
// library's wrappers, and their names cannot clash, before a package uses
// them. Nothing here calls the libraries.
#include "weida_go.h"
#include "weida_amqp_go.h"
#include "weida_http_go.h"
#include "weida_mqtt_go.h"
#include "weida_nats_go.h"
#include "weida_nng_go.h"
#include "weida_zmq_go.h"
*/
import "C"

import "unsafe"

// The ABI's own codes, the same in every library (docs/c/README.md, "The
// prefix rule"); a status is their negative.
const (
	EAGAIN  = C.WEIDA_GO_EAGAIN
	EINTR   = C.WEIDA_GO_EINTR
	EINVAL  = C.WEIDA_GO_EINVAL
	ECLOSED = C.WEIDA_GO_ECLOSED
	EPANIC  = C.WEIDA_GO_EPANIC
)

// Record is weida_go_core.h's weida_go_error: the record of one failure, which
// a library's go_<name> wrapper copies out in the cgo call that failed. A
// package passes (*C.weida_go_error)(unsafe.Pointer(e)) to its wrappers and
// hands the status and the record to its Library's Check, which frees the
// strings the record holds. The zero value is an empty record.
type Record C.weida_go_error

// Failure is the record of one failure in Go values. A field the library
// does not have is zero; Max is -1 where it has none or the failure carries
// none.
type Failure struct {
	// Code is the failure's code, positive.
	Code int
	// Message is the library's Display text; "" when the failure has no
	// record (a status the Go side made, such as ECLOSED of a closed
	// handle).
	Message string
	// LossCause is weida's ConnectionLost cause.
	LossCause int
	// Reason is the protocol's reason (mqtt, http) or SASL (amqp) code.
	Reason int
	// OSCode is Io's raw OS error.
	OSCode int
	// Max is TooLarge's limit (weida, nats, http).
	Max int64
	// Fingerprint is weida's Untrusted fingerprint.
	Fingerprint string
	// Condition is what the failure names beyond its text (mqtt, amqp,
	// nats, nng, http).
	Condition string
	// Errno is libzmq's errno name (zmq).
	Errno string
}

// again reports whether rc is the ABI's "not yet", which a wait tries
// again: -EAGAIN without an errno name in e. libweida_zmq's own EAGAIN (an
// expired ZMQ_RCVTIMEO or ZMQ_SNDTIMEO, a ZMQ_DONTWAIT call that found
// nothing, a lagging monitor) carries libzmq's errno name, which its
// generated record copies, and is a failure like any other.
func (e *Record) again(rc int) bool {
	return rc == -EAGAIN && (e == nil || e.errno_name == nil)
}

// Take is the failure of the status rc, which is negative, with the record
// e holds when e is the record of that failure (its code is rc's); it
// frees the strings e holds either way. A nil e holds none.
func (e *Record) Take(rc int) Failure {
	f := Failure{Code: -rc, Max: -1}
	if e == nil {
		return f
	}
	if int(e.code) == f.Code {
		f.LossCause = int(e.loss_cause)
		f.Reason = int(e.reason)
		f.OSCode = int(e.os_code)
		f.Max = int64(e.max)
		f.Message = takeString(&e.message)
		f.Fingerprint = takeString(&e.fingerprint)
		f.Condition = takeString(&e.condition)
		f.Errno = takeString(&e.errno_name)
	}
	for _, s := range []**C.char{&e.message, &e.fingerprint, &e.condition, &e.errno_name} {
		takeString(s)
	}
	return f
}

func takeString(s **C.char) string {
	if *s == nil {
		return ""
	}
	v := C.GoString(*s)
	C.free(unsafe.Pointer(*s))
	*s = nil
	return v
}

// Library is what a package tells the shared code about its library.
type Library struct {
	// Name starts the messages of the errors the shared code makes itself,
	// such as "weida: waiting on a readiness descriptor: ...": the
	// package's name for its library ("weida", "weida_mqtt").
	Name string
	// Error is the package's error of a failure: its own error type, whose
	// Is matches the package's sentinel of f.Code.
	Error func(f Failure) error
}

// Check is nil for a status that is not negative, and otherwise the
// package's error of the failure, with the record e holds (Record.Take).
func (l *Library) Check(rc int, e *Record) error {
	if rc >= 0 {
		return nil
	}
	return l.Error(e.Take(rc))
}

// Fail is the package's error of the code with a message of its own: a
// failure the Go side finds before calling C (a NUL in a string, a nil
// argument, a key it cannot export), or "" for the code's description.
func (l *Library) Fail(code int, message string) error {
	return l.Error(Failure{Code: code, Message: message, Max: -1})
}

// Closed is the package's error of a closed handle, ECLOSED.
func (l *Library) Closed() error { return l.Fail(ECLOSED, "") }

// Inval is the package's error of an invalid argument, EINVAL.
func (l *Library) Inval() error { return l.Fail(EINVAL, "") }
