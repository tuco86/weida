package nng

// #include "weida_nng_go.h"
import "C"

import (
	"context"
	"fmt"
	"iter"
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// ErrPipeEventsStopped is the Cause of a dial whose pipe the gate refused
// because the loop serving it stopped (a break or a return) while it held
// a question it had not answered, or before the question came.
var ErrPipeEventsStopped = internal.ErrStopped

// ErrPipeEventsPanicked is the Cause when the loop panicked.
var ErrPipeEventsPanicked = internal.ErrPanicked

// PipeEvents is a socket's pipe-event gate, the library's pipe-event queue
// (docs/c/nng.md, "The pipe-event queue"): NNG's pipe callback, whose
// AddPre questions (a connection that wants to become a pipe) the caller
// answers with a verdict, Accept or Reject, and whose AddPost and RemPost
// events it is told. Socket.PipeEvents installs it.
//
// The library asks from its reactor and waits for the answer, so the gate
// must be served while the operations that make pipes wait: range over
// Serve in a goroutine of its own, then dial or listen. A goroutine that
// dials and is the only one that could answer deadlocks the dial until
// the question's bound rejects the pipe; an unanswered question never
// hangs.
//
//	events, _ := socket.PipeEvents(0)
//	go func() {
//		for event, err := range events.Serve(ctx) {
//			if err != nil {
//				return
//			}
//			if event.Kind() == nng.AddPre {
//				event.Accept() // or event.Reject("not on the list")
//			}
//		}
//	}()
//	socket.Dial(ctx, url, nil)
//
// When the loop goes away (its context ends, it breaks, returns or
// panics), the gate fails closed: the question it held is rejected unless
// it was answered, and so is every later pipe, and a dial that fails for
// it is ErrPeerAuth whose Cause says why. Close removes the gate from its
// socket, so that later pipes enter unasked, and ends the loop.
type PipeEvents struct {
	h internal.Handle
	q *internal.Queue[*PipeEvent]
	// socket is the socket the gate is installed on, which Close removes
	// it from.
	socket *socket
}

func dropPipeQueue(p unsafe.Pointer) { C.weida_nng_pipe_queue_drop((*C.weida_nng_pipe_queue)(p)) }

func (pe *PipeEvents) queue(p unsafe.Pointer) *C.weida_nng_pipe_queue {
	return (*C.weida_nng_pipe_queue)(p)
}

// newPipeEvents creates a queue whose questions wait boundMs for their
// answer.
func newPipeEvents(boundMs int64, s *socket) (*PipeEvents, error) {
	var out *C.weida_nng_pipe_queue
	var e internal.Record
	if err := check(C.go_nng_pipe_queue_new(C.uint64_t(boundMs), &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	pe := &PipeEvents{socket: s}
	internal.Track(pe, &pe.h, unsafe.Pointer(out), dropPipeQueue)
	pe.q = internal.NewQueue(lib, &pe.h,
		func(p unsafe.Pointer, fd *int64, e *internal.Record) int {
			return int(C.go_nng_pipe_queue_fd(pe.queue(p), (*C.int64_t)(fd), rec(e)))
		},
		pe.recv,
		func(event *PipeEvent) { event.refuse(pe.q.Cause()) })
	return pe, nil
}

// recv takes the next event and copies out what it says.
func (pe *PipeEvents) recv(p unsafe.Pointer, e *internal.Record) (*PipeEvent, bool, int) {
	var out *C.weida_nng_pipe_event
	rc := C.go_nng_pipe_queue_recv(pe.queue(p), &out, rec(e))
	if rc != 0 || out == nil {
		return nil, false, int(rc)
	}
	event := &PipeEvent{kind: PipeEventKind(C.weida_nng_pipe_event_kind(out))}
	var info *C.weida_nng_pipe_info
	var ie internal.Record
	rc = C.go_nng_pipe_event_info(out, &info, rec(&ie))
	if err := check(rc, &ie); err != nil {
		C.weida_nng_pipe_event_drop(out)
		return nil, false, int(rc)
	}
	event.pipe = copyPipeInfo(info)
	C.weida_nng_pipe_info_drop(info)
	internal.Track(event, &event.h, unsafe.Pointer(out), dropPipeEvent)
	if event.kind != AddPre {
		// Told, not asked: done with.
		event.h.Close()
	}
	return event, true, 0
}

// Serve is the iterator of the gate's events, which the loop body answers
// (PipeEvent.Accept, PipeEvent.Reject) where they are AddPre questions,
// there or from another goroutine while the loop runs. It ends when the
// gate is closed (Close, or its socket's Close), and when ctx ends,
// yielding ctx's error once. A gate is served by one loop: a second
// yields ErrInval.
func (pe *PipeEvents) Serve(ctx context.Context) iter.Seq2[*PipeEvent, error] {
	return pe.q.Serve(ctx)
}

// SetBound sets how long every later question waits for its answer before
// the library rejects the pipe, rounded to whole milliseconds.
func (pe *PipeEvents) SetBound(bound time.Duration) error {
	ms, err := millis("bound", bound)
	if err != nil {
		return err
	}
	var e internal.Record
	rc := pe.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nng_pipe_queue_set_bound_ms(pe.queue(p), C.uint64_t(ms), rec(&e)))
	})
	return check(rc, &e)
}

// Dropped is how many told events (AddPost, RemPost) were not queued
// because the gate held PipeQueueCapacity of them unread; 0 once closed.
func (pe *PipeEvents) Dropped() uint64 {
	return get(&pe.h, func(p unsafe.Pointer) uint64 { return uint64(C.weida_nng_pipe_queue_dropped(pe.queue(p))) })
}

// Close removes the gate from its socket, then drops the queue (a queue
// dropped while installed would reject every new pipe), which ends the
// loop over Serve and refuses the question waiting in it. A second Close
// does nothing.
func (pe *PipeEvents) Close() error {
	pe.socket.removeGate(pe)
	return pe.h.Close()
}

func (pe *PipeEvents) String() string {
	if pe.h.Closed() {
		return "PipeEvents(closed)"
	}
	return fmt.Sprintf("PipeEvents(dropped=%d)", pe.Dropped())
}

// PipeEventKind is what a PipeEvent says.
type PipeEventKind int

// AddPre is a connection that wants to become a pipe: a question to
// answer. AddPost is the pipe in the socket, RemPost the pipe gone (only
// for a pipe that was admitted).
const (
	AddPre  PipeEventKind = C.WEIDA_NNG_PIPE_EV_ADD_PRE
	AddPost PipeEventKind = C.WEIDA_NNG_PIPE_EV_ADD_POST
	RemPost PipeEventKind = C.WEIDA_NNG_PIPE_EV_REM_POST
)

func (k PipeEventKind) String() string {
	switch k {
	case AddPre:
		return "add_pre"
	case AddPost:
		return "add_post"
	case RemPost:
		return "rem_post"
	}
	return fmt.Sprintf("PipeEventKind(%d)", int(k))
}

// PipeEvent is one event of a socket's pipes. An AddPre event is answered
// once, by Accept or Reject; one left unanswered (closed, collected, or its
// gate's bound running out) rejects the pipe: a gate that cannot answer
// fails closed.
type PipeEvent struct {
	h    internal.Handle
	kind PipeEventKind
	pipe PipeInfo
}

func dropPipeEvent(p unsafe.Pointer) { C.weida_nng_pipe_event_drop((*C.weida_nng_pipe_event)(p)) }

// Kind is what the event says.
func (e *PipeEvent) Kind() PipeEventKind { return e.kind }

// Pipe is the pipe the event is about.
func (e *PipeEvent) Pipe() PipeInfo { return e.pipe }

// Answered reports whether the event needs no more answer: not an AddPre,
// or answered.
func (e *PipeEvent) Answered() bool { return e.h.Closed() }

// Accept lets the pipe into the socket. ErrClosed when the event was
// answered already, asks no question, or its bound expired.
func (e *PipeEvent) Accept() error {
	var r internal.Record
	rc := e.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nng_pipe_event_accept((*C.weida_nng_pipe_event)(p), rec(&r)))
	})
	e.h.Close()
	return check(rc, &r)
}

// Reject closes the connection, telling the peer nothing (SP has no way to
// say more); cause ("" for none) becomes the text of the ErrPeerAuth the
// failed dial reports. ErrClosed as for Accept.
func (e *PipeEvent) Reject(cause string) error {
	var text *C.char
	if cause != "" {
		var err error
		if text, err = cString("cause", cause); err != nil {
			return err
		}
		defer internal.Free(text)
	}
	var r internal.Record
	rc := e.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nng_pipe_event_reject((*C.weida_nng_pipe_event)(p), text, rec(&r)))
	})
	e.h.Close()
	return check(rc, &r)
}

// refuse rejects a question the loop held unanswered when it went away,
// naming why.
func (e *PipeEvent) refuse(cause error) {
	text := "the loop serving the pipe events went away"
	if cause != nil {
		text += ": " + cause.Error()
	}
	e.Reject(text)
}

// Close releases the event; an AddPre event not answered rejects the pipe.
func (e *PipeEvent) Close() error { return e.h.Close() }

func (e *PipeEvent) String() string {
	return fmt.Sprintf("PipeEvent(%s, pipe=%d)", e.kind, e.pipe.ID)
}
