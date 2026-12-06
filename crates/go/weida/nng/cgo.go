// Package nng is the nanomsg Scalability Protocols of weida for Go: a cgo
// package over the C ABI libweida_nng (docs/c/nng.md), whose functions it
// links from libweida_full.a, the archive every package of this module links
// (docs/libraries/weida-go.md). Its API is the Python package weida_nng's in
// Go's idiom (docs/libraries/nng-go.md): a Context owns the reactor, the
// inproc:// namespace and the socket ceiling; the eleven socket types are
// eleven Go types whose method sets are NNG's direction table (a PubSocket
// has no Recv); every method that waits takes a context.Context first;
// every handle type has Close; and a failure is an *Error that errors.Is
// matches against the sentinel of its code and the Kind (NNG's errno, the
// Python package's exception class) it is.
//
//	nngCtx, _ := nng.NewContext(nil)
//	defer nngCtx.Close()
//	server, _ := nng.NewRepSocket(nngCtx, nil)
//	defer server.Close()
//	client, _ := nng.NewReqSocket(nngCtx, nil)
//	defer client.Close()
//	url, _ := server.Listen(ctx, "tcp://127.0.0.1:0", nil) // the port it got
//	client.Dial(ctx, url, nil)
//	client.Send(ctx, []byte("Hello"))
//	request, _ := server.Recv(ctx)
//	server.Send(ctx, []byte("World"))
//	reply, _ := client.Recv(ctx)
//
// TLS is SocketOptions.TLS over tls+tcp://; RawSocket and Device hand the
// protocol header to the application and forward between two raw sockets;
// a socket's Pipes say what is connected (the peer credentials of an ipc://
// pipe, what TLS verified), and its PipeEvents are the pipe-event queue
// whose AddPre questions the caller answers while dials and listens wait.
// No call blocks in C: every C call only tries, and a call that would block
// parks its goroutine in Go's netpoller on the handle's readiness
// descriptor until the next try can succeed, its context ends, or the
// handle is closed.
package nng

// The preamble every package of the module has but for the library
// (internal/README.md): the system libraries are the root package's
// (cgo.go there says where they come from).

/*
#cgo CFLAGS: -I${SRCDIR}/../include
#cgo linux LDFLAGS: -lweida_full -lgcc_s -lutil -lrt -lpthread -lm -ldl -lc
#cgo darwin LDFLAGS: -lweida_full -liconv -lc -lm
#include "weida_nng_go.h"
*/
import "C"

import (
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Version is the version of the linked libweida_nng, the workspace version
// every library of one build carries, e.g. "0.1.0-alpha.18-dev".
func Version() string {
	return C.GoString(C.weida_nng_version())
}

// lib is what the shared code knows of libweida_nng: its name and the error
// of a failure.
var lib = &internal.Library{Name: "weida_nng", Error: failure}

// rec is the record e as this package's C type, for a go_ wrapper.
func rec(e *internal.Record) *C.weida_go_error {
	return (*C.weida_go_error)(unsafe.Pointer(e))
}

// check turns a status, a C call's or a Handle.Call's, into an error,
// taking the record e holds when it is the record of this failure.
func check[S ~int | ~int32](rc S, e *internal.Record) error {
	return lib.Check(int(rc), e)
}

// cString is s as a C string for one call, or the ErrInval naming the
// argument when s holds a NUL, which C would see cut short.
func cString(name, s string) (*C.char, error) {
	return internal.CStringArg[C.char](lib, name, s)
}

// bytesIn is b for one C call that copies it: NULL for nil, a non-NULL
// pointer for an empty, non-nil slice.
func bytesIn(b []byte) *C.uint8_t {
	return internal.BytesIn[C.uint8_t](b)
}

// millis is d in whole milliseconds, rounded, for the argument name; a
// negative duration is ErrInval.
func millis(name string, d time.Duration) (int64, error) {
	return internal.Millis(lib, name, d)
}

// micros is a duration of the ABI's microseconds.
func micros(us C.uint64_t) time.Duration {
	return internal.Micros(uint64(us))
}

func flag(b bool) C.int {
	if b {
		return 1
	}
	return 0
}

// inval is ErrInval with a message of this package's naming the argument.
func inval(message string) error {
	return lib.Fail(internal.EINVAL, message)
}
