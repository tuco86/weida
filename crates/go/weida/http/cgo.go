// Package http is the HTTP/1.1, HTTP/2 and HTTP/3 client and server of
// weida for Go: a cgo package over the C ABI libweida_http (docs/c/http.md),
// whose functions it links from libweida_full.a, the archive every package
// of this module links (docs/libraries/weida-go.md). Its API is the Python
// package weida_http's in Go's idiom (docs/libraries/http-go.md): a Context
// owns the reactor, a Client sends requests, a Server binds listeners and
// hands out one Exchange per request (pull-style: there is no handler and
// no router), every method that waits takes a context.Context first, every
// handle type has Close, and a failure is an *Error that errors.Is matches
// against the sentinel of its code and the Kind (the Python package's
// exception class) it is.
//
// The package name is net/http's; import it under a name of its own:
//
//	import whttp "git.doodleshnookie.net/tuco86/weida/crates/go/weida/http"
//
//	server, _ := whttp.NewServer(nil, nil)
//	defer server.Close()
//	address, _ := server.BindTCP(ctx, "127.0.0.1:0")
//	go func() {
//		for exchange, err := range server.Exchanges(ctx) {
//			if err != nil { ... }
//			exchange.Respond(ctx, whttp.StatusOK, nil, []byte("hello"))
//			exchange.Close()
//		}
//	}()
//
//	client, _ := whttp.NewClient(nil, nil)
//	defer client.Close()
//	response, _ := client.Request(ctx, whttp.MethodGet, "http://"+address.String()+"/", nil, nil)
//	defer response.Body.Close()
//	body, _ := response.Body.ReadAll(ctx, 1<<20) // a cap is required: NoCap says none
//	server.Shutdown(ctx)
//
// No call blocks in C: every C call only tries, and a call that would block
// parks its goroutine in Go's netpoller on the readiness descriptor of its
// handle or operation until the next try can succeed, its context ends, or
// the handle is closed.
package http

// The preamble every package of the module has but for the library
// (internal/README.md): the system libraries are the root package's
// (cgo.go there says where they come from).

/*
#cgo CFLAGS: -I${SRCDIR}/../include
#cgo linux LDFLAGS: -lweida_full -lgcc_s -lutil -lrt -lpthread -lm -ldl -lc
#cgo darwin LDFLAGS: -lweida_full -liconv -lc -lm
#include "weida_http_go.h"
*/
import "C"

import (
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Version is the version of the linked libweida_http, the workspace
// version every library of one build carries, e.g. "0.1.0-alpha.18-dev".
func Version() string {
	return C.GoString(C.weida_http_version())
}

// lib is what the shared code knows of libweida_http: its name and the
// error of a failure.
var lib = &internal.Library{Name: "weida_http", Error: failure}

// rec is the record e as this package's C type, for a go_ wrapper.
func rec(e *internal.Record) *C.weida_go_error {
	return (*C.weida_go_error)(unsafe.Pointer(e))
}

// check turns a status, a C call's or a Handle.Call's, into an error,
// taking the record e holds when it is the record of this failure.
func check[S ~int | ~int32](rc S, e *internal.Record) error {
	return lib.Check(int(rc), e)
}
