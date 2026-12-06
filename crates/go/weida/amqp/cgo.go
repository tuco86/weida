// Package amqp is the AMQP 1.0 client of weida for Go: a cgo package over
// the C ABI libweida_amqp (docs/c/amqp.md), whose functions it links from
// libweida_full.a, the archive every package of this module links
// (docs/libraries/weida-go.md). Its API is the Python package weida_amqp's
// in Go's idiom (docs/libraries/amqp-go.md): Connect returns a Connection,
// Begin a Session, Attach a Link; every method that waits takes a
// context.Context first, every handle type has Close, and a failure is an
// *Error that errors.Is matches against the sentinel of its code and the
// Kind (the Python package's exception class, one per AMQP error
// condition) it is.
//
//	conn, err := amqp.Connect(ctx, "127.0.0.1", amqp.Port, &amqp.ConnectOptions{ContainerID: "app"})
//	if err != nil { ... }
//	defer conn.Close()
//	session, _ := conn.Begin(ctx, nil)
//	sender, _ := session.Attach(ctx, "orders", amqp.Sender, "/queues/orders", nil)
//	outcome, _ := sender.Send(ctx, &amqp.Message{Body: amqp.Data([]byte("an order"))})
//	// outcome.Kind == amqp.Accepted: what the receiver committed to
//	receiver, _ := session.Attach(ctx, "invoices", amqp.Receiver, "/queues/invoices", nil)
//	receiver.GrantCredit(ctx, 10) // nothing arrives before this
//	for delivery, err := range receiver.Deliveries(ctx) { ... }
//	conn.Shutdown(ctx) // the AMQP close
//
// No call blocks in C: every C call only tries, and a call that would
// block parks its goroutine in Go's netpoller on the readiness descriptor
// of its operation, link or session until the next try can succeed, its
// context ends, or the handle is closed.
package amqp

// The preamble every package of the module has but for the library
// (internal/README.md): the system libraries are the root package's
// (cgo.go there says where they come from).

/*
#cgo CFLAGS: -I${SRCDIR}/../include
#cgo linux LDFLAGS: -lweida_full -lgcc_s -lutil -lrt -lpthread -lm -ldl -lc
#cgo darwin LDFLAGS: -lweida_full -liconv -lc -lm
#include "weida_amqp_go.h"
*/
import "C"

import (
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Version is the version of the linked libweida_amqp, the workspace
// version every library of one build carries, e.g. "0.1.0-alpha.18-dev".
func Version() string {
	return C.GoString(C.weida_amqp_version())
}

// UnmappedChannelCondition is the condition this client answers a frame on
// an in-range but unmapped channel with (amqp:not-allowed).
func UnmappedChannelCondition() string {
	return C.GoString(C.weida_amqp_unmapped_channel_condition())
}

// lib is what the shared code knows of libweida_amqp: its name and the
// error of a failure.
var lib = &internal.Library{Name: "weida_amqp", Error: failure}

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

// optCString is cString, NULL for "" (none).
func optCString(name, s string) (*C.char, error) {
	if s == "" {
		return nil, nil
	}
	return cString(name, s)
}

// withString calls set with s as a C string and checks its status.
func withString(name, s string, set func(*C.char) C.int, e *internal.Record) error {
	p, err := cString(name, s)
	if err != nil {
		return err
	}
	defer internal.Free(p)
	return check(set(p), e)
}

// bytesIn is b for one C call that copies it: NULL for nil, a non-NULL
// pointer for an empty, non-nil slice (R7: none and empty differ).
func bytesIn(b []byte) *C.uint8_t {
	return internal.BytesIn[C.uint8_t](b)
}

func flag(b bool) C.int {
	if b {
		return 1
	}
	return 0
}

// tristate is the ABI's tri-state flag: -1 none, 1 or 0.
func tristate(b *bool) C.int {
	if b == nil {
		return -1
	}
	return flag(*b)
}

// fromTristate is a tri-state flag read back, nil for none.
func fromTristate(v C.int) *bool {
	if v < 0 {
		return nil
	}
	b := v != 0
	return &b
}

// millis is d in whole milliseconds, rounded, for the option name; a
// negative duration is ErrInval.
func millis(name string, d time.Duration) (int64, error) {
	return internal.Millis(lib, name, d)
}

// fromMillis is a duration of the ABI's milliseconds.
func fromMillis[N ~int64 | ~uint64 | ~uint32](ms N) time.Duration {
	return time.Duration(ms) * time.Millisecond
}

// optMillis is a duration read back that is -1 for none: nil then.
func optMillis(ms C.int64_t) *time.Duration {
	if ms < 0 {
		return nil
	}
	d := fromMillis(int64(ms))
	return &d
}

// str copies a string a handle lends (R7), "" for NULL.
func str(p *C.char, n C.size_t) string { return internal.String(p, n) }

// optStr copies a string a handle lends, nil for NULL (absent).
func optStr(p *C.char, n C.size_t) *string { return internal.OptString(p, n) }

// octets copies bytes a handle lends, nil for NULL.
func octets(p *C.uint8_t, n C.size_t) []byte { return internal.Bytes(p, n) }

// listed is the n strings at(i) of a handle's list.
func listed(n C.size_t, at func(i C.size_t, len *C.size_t) *C.char) []string {
	return internal.List(n, func(i C.size_t) string {
		var l C.size_t
		p := at(i, &l)
		return str(p, l)
	})
}

// addAll adds each of items with add, checking each status.
func addAll(name string, items []string, add func(*C.char) C.int, e *internal.Record) error {
	for _, item := range items {
		if err := withString(name, item, add, e); err != nil {
			return err
		}
	}
	return nil
}
