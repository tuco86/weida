// Package nats is the Core NATS client of weida for Go: a cgo package over
// the C ABI libweida_nats (docs/c/nats.md), whose functions it links from
// libweida_full.a, the archive every package of this module links
// (docs/libraries/weida-go.md). Its API is the Python package weida_nats's
// in Go's idiom (docs/libraries/nats-go.md): Connect returns a Connection
// that owns a reactor, every method that waits takes a context.Context
// first, every handle type has Close, and a failure is an *Error that
// errors.Is matches against the sentinel of its code and the Kind (the
// Python package's exception class) it is.
//
//	nc, err := nats.Connect(ctx, "127.0.0.1", nats.DefaultPort, nil)
//	if err != nil { ... }
//	defer nc.Close()
//	orders, _ := nc.Subscribe(ctx, "orders.>")
//	_ = nc.Publish(ctx, "orders.created", []byte("{}"))
//	message, _ := orders.Next(ctx)
//	// The window is mandatory: a request that can hang is a bug.
//	reply, err := nc.Request(ctx, "service.echo", []byte("ping"), 2*time.Second)
//	switch {
//	case errors.Is(err, nats.ErrNoResponders): // 503: nobody was subscribed, now
//	case errors.Is(err, nats.ErrRequestTimeout): // the window closed
//	}
//	_ = nc.Shutdown(ctx)
//
// No call blocks in C: every C call only tries, and a call that would block
// parks its goroutine in Go's netpoller on the handle's readiness
// descriptor until the next try can succeed, its context ends, or the
// handle is closed. Nothing reconnects and there is no JetStream, as in the
// library: Closed reports why a connection ended and RemoteInfo.ConnectURLs
// where else a server listens.
package nats

// The preamble every package of the module has but for the library
// (internal/README.md): the system libraries are the root package's
// (cgo.go there says where they come from).

/*
#cgo CFLAGS: -I${SRCDIR}/../include
#cgo linux LDFLAGS: -lweida_full -lgcc_s -lutil -lrt -lpthread -lm -ldl -lc
#cgo darwin LDFLAGS: -lweida_full -liconv -lc -lm
#include "weida_nats_go.h"
*/
import "C"

import (
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Version is the version of the linked libweida_nats, the workspace
// version every library of one build carries, e.g. "0.1.0-alpha.18-dev".
func Version() string {
	return C.GoString(C.weida_nats_version())
}

// lib is what the shared code knows of libweida_nats: its name and the
// error of a failure.
var lib = &internal.Library{Name: "weida_nats", Error: failure}

// rec is the record e as this package's C type, for a go_ wrapper.
func rec(e *internal.Record) *C.weida_go_error {
	return (*C.weida_go_error)(unsafe.Pointer(e))
}

// check turns a status, a C call's or a Handle.Call's, into an error,
// taking the record e holds when it is the record of this failure.
func check[S ~int | ~int32](rc S, e *internal.Record) error {
	return lib.Check(int(rc), e)
}
