package mqtt

// #include "weida_mqtt_go.h"
import "C"

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Events is the stream of what arrived on one connection: deliveries, the
// completions of exchanges resumed from an earlier connection, the stored
// messages the library gave up, and the end.
//
// Taking an event is what makes room for the next: the connection stops
// reading its socket while ConnectOptions.IncomingQueue events wait. A QoS
// 1 and 2 delivery is acknowledged once it is queued here. A take that
// gives up (its context ended) leaves the take in flight in the library,
// so the next one gets what it would have; one that ended in the instant
// an event arrived returns the event. Several goroutines may take from one
// Events; each event goes to one of them.
type Events struct{ h internal.Handle }

func dropEvents(p unsafe.Pointer) { C.weida_mqtt_events_drop((*C.weida_mqtt_events)(p)) }

// EventKind is the kind of an Event.
type EventKind int

// Delivered carries a Delivery. Completed is an exchange resumed from an
// earlier connection completing, which has no publish left to return to.
// Abandoned is a message the session held from an earlier connection that
// no longer fits what the server accepts.
const (
	Delivered EventKind = C.WEIDA_MQTT_EVENT_DELIVERED
	Completed EventKind = C.WEIDA_MQTT_EVENT_COMPLETED
	Abandoned EventKind = C.WEIDA_MQTT_EVENT_ABANDONED
)

func (k EventKind) String() string {
	switch k {
	case Delivered:
		return "delivered"
	case Completed:
		return "completed"
	case Abandoned:
		return "abandoned"
	}
	return fmt.Sprintf("EventKind(%d)", int(k))
}

// Event is one event other than the end, copied out when it arrived.
type Event struct {
	Kind EventKind
	// Delivery is a Delivered event's delivery.
	Delivery *Delivery
	// PacketID is the original Packet Identifier of a Completed or
	// Abandoned event.
	PacketID uint16
	// Completion is what a Completed event's hop certified.
	Completion Completion
	// Cause is why the library gave an Abandoned event's message up, an
	// *Error.
	Cause error
}

func (e *Event) String() string {
	switch e.Kind {
	case Delivered:
		return fmt.Sprintf("Event(delivered, %v)", e.Delivery)
	case Completed:
		return fmt.Sprintf("Event(completed, %d, %v)", e.PacketID, e.Completion)
	}
	return fmt.Sprintf("Event(%s, %d, %v)", e.Kind, e.PacketID, e.Cause)
}

// Recv takes the next delivery. It returns io.EOF once the connection
// ended in order (a DISCONNECT of this client) and every delivery was
// taken, and the *Error that ended it otherwise: a server's DISCONNECT is
// ErrServerDisconnected of the Kind of its reason code, the distinction
// MQTT 5 exists to make. The Completed and Abandoned events are not
// deliveries; Recv skips them, NextEvent returns them.
func (e *Events) Recv(ctx context.Context) (*Delivery, error) {
	for {
		event, err := e.NextEvent(ctx)
		switch {
		case err != nil && errors.Is(err, ErrNotConnected):
			return nil, io.EOF
		case err != nil:
			return nil, err
		case event.Kind == Delivered:
			return event.Delivery, nil
		}
	}
}

// NextEvent takes the next event of any kind. The connection's end is an
// error, ErrNotConnected for an orderly one and the server's DISCONNECT as
// in Recv, so a caller that only waited for events does not lose its
// reason code; after it, io.EOF.
func (e *Events) NextEvent(ctx context.Context) (*Event, error) {
	raw, err := internal.Take(ctx, lib, &e.h,
		func(p unsafe.Pointer, fd *int64, r *internal.Record) int {
			return int(C.go_mqtt_events_fd((*C.weida_mqtt_events)(p), (*C.int64_t)(fd), rec(r)))
		},
		func(p unsafe.Pointer, r *internal.Record) (*C.weida_mqtt_event, int) {
			var out *C.weida_mqtt_event
			rc := C.go_mqtt_events_next((*C.weida_mqtt_events)(p), &out, rec(r))
			return out, int(rc)
		})
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, io.EOF
	}
	return decodeEvent(raw)
}

// Deliveries is the iterator of the deliveries, over Recv: it ends at the
// orderly end and yields the error that ended the connection otherwise, or
// ctx's error. Breaking out of the loop loses nothing and leaves the
// stream usable.
func (e *Events) Deliveries(ctx context.Context) iter.Seq2[*Delivery, error] {
	return internal.Seq(func() (*Delivery, bool, error) {
		d, err := e.Recv(ctx)
		if err == io.EOF {
			return nil, false, nil
		}
		return d, err == nil, err
	})
}

// All is the iterator of every event, over NextEvent: it ends at the
// orderly end and yields the error that ended the connection otherwise, or
// ctx's error.
func (e *Events) All(ctx context.Context) iter.Seq2[*Event, error] {
	return internal.Seq(func() (*Event, bool, error) {
		event, err := e.NextEvent(ctx)
		if err == io.EOF || errors.Is(err, ErrNotConnected) {
			return nil, false, nil
		}
		return event, err == nil, err
	})
}

// Close releases the events: the connection's event queue is closed, and
// every take waiting on it returns ErrClosed.
func (e *Events) Close() error { return e.h.Close() }

func (e *Events) String() string { return "Events()" }

// decodeEvent copies an event out and drops it: the event, or the error of
// a DISCONNECTED event.
func decodeEvent(p *C.weida_mqtt_event) (*Event, error) {
	defer C.weida_mqtt_event_drop(p)
	kind := C.weida_mqtt_event_kind(p)
	switch kind {
	case C.WEIDA_MQTT_EVENT_DELIVERED:
		var d *C.weida_mqtt_delivery
		var e internal.Record
		if err := check(C.go_mqtt_event_take_delivery(p, &d, rec(&e)), &e); err != nil {
			return nil, err
		}
		return &Event{Kind: Delivered, Delivery: takeDelivery(d)}, nil
	case C.WEIDA_MQTT_EVENT_COMPLETED:
		var id C.uint16_t
		C.weida_mqtt_event_packet_id(p, &id)
		var completion, reason C.int
		C.weida_mqtt_event_completion(p, &completion, &reason)
		return &Event{
			Kind:       Completed,
			PacketID:   uint16(id),
			Completion: Completion{Kind: CompletionKind(completion), ReasonCode: int(reason)},
		}, nil
	case C.WEIDA_MQTT_EVENT_ABANDONED:
		var id C.uint16_t
		C.weida_mqtt_event_packet_id(p, &id)
		return &Event{Kind: Abandoned, PacketID: uint16(id), Cause: eventError(p, Code(C.weida_mqtt_event_error_code(p)))}, nil
	case C.WEIDA_MQTT_EVENT_DISCONNECTED:
		code := Code(C.weida_mqtt_event_error_code(p))
		if code == 0 {
			code = CodeNotConnected
		}
		return nil, eventError(p, code)
	}
	// A kind this library added and this package does not know: reported
	// as such rather than mapped onto one of the above.
	return nil, lib.Fail(int(CodeConfiguration), fmt.Sprintf(
		"this package does not know the event kind %d; weida_mqtt (Go) is older than libweida_mqtt", kind))
}

// eventError is the error an event carries, of code c.
func eventError(p *C.weida_mqtt_event, c Code) *Error {
	var n C.size_t
	message := C.weida_mqtt_event_error_message(p, &n)
	text := internal.String(message, n)
	return newError(c, int(C.weida_mqtt_event_error_reason(p)), text, "", int(C.weida_mqtt_event_error_os_code(p)))
}
