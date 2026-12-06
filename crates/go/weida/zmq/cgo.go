// Package zmq is ZeroMQ (ZMTP 3.1) for Go with no libzmq in it: a cgo
// package over the C ABI libweida_zmq (docs/c/zmq.md), whose functions it
// links from libweida_full.a, the archive every package of this module links
// (docs/libraries/weida-go.md). Its API is the Python package weida_zmq's in
// Go's idiom (docs/libraries/zmq-go.md): a Context owns the reactor, each of
// the eleven socket types is a type of its own, every method that waits takes
// a context.Context first, every handle type has Close, and a failure is an
// *Error that errors.Is matches against the sentinel of its code and the Kind
// (the Python package's exception class, libzmq's errno name) it is.
//
//	zctx, _ := zmq.NewContext(nil)
//	defer zctx.Close()
//	server, _ := zmq.NewRepSocket(zctx, nil)
//	client, _ := zmq.NewReqSocket(zctx, nil)
//	endpoint, _ := server.Bind(ctx, "tcp://127.0.0.1:0") // the port chosen
//	client.Connect(ctx, endpoint)
//	client.Send(ctx, zmq.Multipart{[]byte("Hello")})
//	request, _ := server.Recv(ctx) // [Hello]
//	server.Send(ctx, zmq.Multipart{[]byte("World")})
//	reply, _ := client.Recv(ctx) // [World]
//
// No call blocks in C: every C call only tries, and a call that would block
// parks its goroutine in Go's netpoller on the handle's readiness descriptor
// until the next try can succeed, its context ends, or the handle is closed.
// A receive parked on a socket holds nothing, so a send, a connect or a
// subscribe on the same socket from another goroutine goes first; a send
// waiting for room holds the socket until it is queued, and a plain call
// meanwhile waits for it. Split hands out the two halves of a DEALER,
// ROUTER, PAIR, XPUB or XSUB for a send and a receive in flight at once.
package zmq

// The preamble every package of the module has but for the library
// (internal/README.md): the system libraries are the root package's
// (cgo.go there says where they come from).

/*
#cgo CFLAGS: -I${SRCDIR}/../include
#cgo linux LDFLAGS: -lweida_full -lgcc_s -lutil -lrt -lpthread -lm -ldl -lc
#cgo darwin LDFLAGS: -lweida_full -liconv -lc -lm
#include "weida_zmq_go.h"
*/
import "C"

import (
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Version is the version of the linked libweida_zmq, the workspace version
// every library of one build carries, e.g. "0.1.0-alpha.18-dev".
func Version() string {
	return C.GoString(C.weida_zmq_version())
}

// lib is what the shared code knows of libweida_zmq: its name and the error
// of a failure.
var lib = &internal.Library{Name: "weida_zmq", Error: failure}

// rec is the record e as this package's C type, for a go_ wrapper.
func rec(e *internal.Record) *C.weida_go_error {
	return (*C.weida_go_error)(unsafe.Pointer(e))
}

// check turns a status, a C call's or a Handle.Call's, into an error,
// taking the record e holds when it is the record of this failure.
func check[S ~int | ~int32](rc S, e *internal.Record) error {
	return lib.Check(int(rc), e)
}
