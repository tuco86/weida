// Package weida is weida for Go: a cgo package over the C ABI libweida
// (docs/decisions/0046-how-each-language-binds-libweida.md), linked
// statically from libweida_full.a, the archive every package of this
// module links (docs/libraries/weida-go.md). Its API mirrors the C ABI's
// current slice: one type per handle, one method per function, a
// context.Context first on every method that waits.
//
// No call blocks in C: every C call only tries, and a call that would block
// parks its goroutine in Go's netpoller on the handle's readiness
// descriptor until the next try can succeed, its context ends, or the
// handle is closed.
//
// The archive's directory comes from the caller, e.g.
// CGO_LDFLAGS=-L<dir with libweida_full.a>; develop.sh builds it and runs
// the checks, and cmd/weida-fetch puts a release's in place for a build
// with no Rust.
package weida

//go:generate go run ./internal/gen

// The system libraries are what `cargo rustc -p weida-full-c --lib
// --crate-type staticlib -- --print native-static-libs` prints on each
// platform (docs/libraries/weida-go.md, "Packaging"), but darwin's
// -lSystem, which cgo's link names already (the linker would warn of the
// duplicate). Every package of the module links the same archive with the
// same list; the linker takes each member of it once.

/*
#cgo CFLAGS: -I${SRCDIR}/include
#cgo linux LDFLAGS: -lweida_full -lgcc_s -lutil -lrt -lpthread -lm -ldl -lc
#cgo darwin LDFLAGS: -lweida_full -liconv -lc -lm
#include "weida_go.h"
*/
import "C"

import (
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Version is the version of the linked libweida, e.g.
// "0.1.0-alpha.11-dev".
func Version() string {
	return C.GoString(C.weida_version())
}

// lib is what the shared code knows of libweida: its name and the error of
// a failure.
var lib = &internal.Library{Name: "weida", Error: failure}

// rec is the record e as this package's C type, for a go_ wrapper.
func rec(e *internal.Record) *C.weida_go_error {
	return (*C.weida_go_error)(unsafe.Pointer(e))
}

// check turns a status, a C call's or a Handle.Call's, into an error,
// taking the record e holds when it is the record of this failure.
func check[S ~int | ~int32](rc S, e *internal.Record) error {
	return lib.Check(int(rc), e)
}
