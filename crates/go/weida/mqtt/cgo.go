// Package mqtt is the MQTT 5.0 client of weida for Go: a cgo package over
// the C ABI libweida_mqtt (docs/c/mqtt.md), whose functions it links from
// libweida_full.a, the archive every package of this module links
// (docs/libraries/weida-go.md). Its API is the Python package weida_mqtt's
// in Go's idiom (docs/libraries/mqtt-go.md): a Context owns the reactor,
// Connect returns a Client and its Events, every method that waits takes a
// context.Context first, every handle type has Close, and a failure is an
// *Error that errors.Is matches against the sentinel of its code and the
// Kind (the Python package's exception class) it is.
//
//	mqttCtx, _ := mqtt.NewContext(0)
//	defer mqttCtx.Close()
//	client, events, err := mqttCtx.Connect(ctx, "127.0.0.1:1883", &mqtt.ConnectOptions{ClientID: "sensor-1"}, nil)
//	if err != nil { ... }
//	defer client.Close()
//	granted, _ := client.Subscribe(ctx, mqtt.Subscription{Filter: "room/+", QoS: mqtt.ExactlyOnce})
//	done, _ := client.Publish(ctx, &mqtt.Message{Topic: "room/12", Payload: []byte("21.5"), QoS: mqtt.ExactlyOnce})
//	// done.Kind == mqtt.Complete: the PUBCOMP arrived
//	for delivery, err := range events.Deliveries(ctx) { ... }
//
// This is a client: MQTT's topology is asymmetric, and retained storage,
// the session store, subscription routing and the Will's timer are the
// server's. No call blocks in C: every C call only tries, and a call that
// would block parks its goroutine in Go's netpoller on the handle's
// readiness descriptor until the next try can succeed, its context ends, or
// the handle is closed.
package mqtt

// The preamble every package of the module has but for the library
// (internal/README.md): the system libraries are the root package's
// (cgo.go there says where they come from).

/*
#cgo CFLAGS: -I${SRCDIR}/../include
#cgo linux LDFLAGS: -lweida_full -lgcc_s -lutil -lrt -lpthread -lm -ldl -lc
#cgo darwin LDFLAGS: -lweida_full -liconv -lc -lm
#include "weida_mqtt_go.h"
*/
import "C"

import (
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Version is the version of the linked libweida_mqtt, the workspace
// version every library of one build carries, e.g. "0.1.0-alpha.18-dev".
func Version() string {
	return C.GoString(C.weida_mqtt_version())
}

// lib is what the shared code knows of libweida_mqtt: its name and the
// error of a failure.
var lib = &internal.Library{Name: "weida_mqtt", Error: failure}

// rec is the record e as this package's C type, for a go_ wrapper.
func rec(e *internal.Record) *C.weida_go_error {
	return (*C.weida_go_error)(unsafe.Pointer(e))
}

// check turns a status, a C call's or a Handle.Call's, into an error,
// taking the record e holds when it is the record of this failure.
func check[S ~int | ~int32](rc S, e *internal.Record) error {
	return lib.Check(int(rc), e)
}
