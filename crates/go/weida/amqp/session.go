package amqp

// #include "weida_amqp_go.h"
import "C"

import (
	"context"
	"fmt"
	"io"
	"iter"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Session is one session: the two channel numberings and the window the
// links on it ride on. It carries the frame half of AMQP's flow control,
// and every link on it competes for that window, so a caller that wants
// two independent windows begins two sessions.
//
// Its reads (IncomingChannel, Windows, State, MaySend) answer while an
// operation of the session (an attach, a flow, an end) runs by waiting for
// it to end: the library lends the session to one at a time.
type Session struct {
	h        internal.Handle
	conn     *Connection
	outgoing uint16
}

func dropSession(p unsafe.Pointer) { C.weida_amqp_session_drop((*C.weida_amqp_session)(p)) }

func newSession(p *C.weida_amqp_session, conn *Connection) *Session {
	s := &Session{conn: conn, outgoing: uint16(C.weida_amqp_session_outgoing_channel(p))}
	return internal.Track(s, &s.h, unsafe.Pointer(p), dropSession)
}

func (s *Session) ptr(p unsafe.Pointer) *C.weida_amqp_session { return (*C.weida_amqp_session)(p) }

// Connection is the connection the session was begun on.
func (s *Session) Connection() *Connection { return s.conn }

// OutgoingChannel is the channel this session writes into every frame it
// sends.
func (s *Session) OutgoingChannel() uint16 { return s.outgoing }

// op runs an operation the package starts on the handle h: marked for the
// reads that wait for it (internal.Handle.OpStarted), started under h's
// read lock, waited on through its descriptor and dropped, which cancels
// it when it did not finish. Closing h ends the wait with ErrClosed.
func op(ctx context.Context, h *internal.Handle, start func(p unsafe.Pointer, e *internal.Record) C.int,
	fd func(out *C.int64_t, e *internal.Record) C.int, wait func(e *internal.Record) C.int, drop func()) error {
	ended := h.OpStarted()
	defer ended()
	var e internal.Record
	if err := check(h.Call(func(p unsafe.Pointer) int { return int(start(p, &e)) }), &e); err != nil {
		return err
	}
	defer drop()
	return lib.Wait(ctx, h,
		func(out *int64, e *internal.Record) int { return int(fd((*C.int64_t)(out), e)) },
		func(e *internal.Record) int { return int(wait(e)) })
}

// read is a read of the handle h that answers EAGAIN while an operation of
// it runs: internal.Library.Access, which waits for those the package
// started; the status it ended with.
func read(ctx context.Context, h *internal.Handle, call func(p unsafe.Pointer, e *internal.Record) C.int) (C.int, error) {
	var rc C.int
	err := lib.Access(ctx, h, func(p unsafe.Pointer, e *internal.Record) int {
		rc = call(p, e)
		return int(rc)
	})
	return rc, err
}

// IncomingChannel is the channel the peer writes into every frame it
// sends (a different number in general), false before its begin arrived.
func (s *Session) IncomingChannel(ctx context.Context) (uint16, bool, error) {
	var v C.uint16_t
	rc, err := read(ctx, &s.h, func(p unsafe.Pointer, e *internal.Record) C.int {
		return C.go_amqp_session_incoming_channel(s.ptr(p), &v, rec(e))
	})
	if err != nil {
		return 0, false, err
	}
	return uint16(v), rc == 1, nil
}

// Windows is a snapshot of the session's six flow-control variables.
func (s *Session) Windows(ctx context.Context) (*Windows, error) {
	var out *C.weida_amqp_windows
	if _, err := read(ctx, &s.h, func(p unsafe.Pointer, e *internal.Record) C.int {
		return C.go_amqp_session_windows(s.ptr(p), &out, rec(e))
	}); err != nil {
		return nil, err
	}
	return takeWindows(out), nil
}

// State is where the session is.
func (s *Session) State(ctx context.Context) (*SessionState, error) {
	var out *C.weida_amqp_session_state
	if _, err := read(ctx, &s.h, func(p unsafe.Pointer, e *internal.Record) C.int {
		return C.go_amqp_session_get_state(s.ptr(p), &out, rec(e))
	}); err != nil {
		return nil, err
	}
	defer C.weida_amqp_session_state_drop(out)
	st := &SessionState{
		Kind:       SessionStateKind(C.weida_amqp_session_state_kind(out)),
		Usable:     C.weida_amqp_session_state_is_usable(out) == 1,
		Discarding: C.weida_amqp_session_state_is_discarding(out) == 1,
	}
	var err error
	st.Condition, err = optCondition(func(c **C.weida_amqp_condition, e *internal.Record) C.int {
		return C.go_amqp_session_state_condition(out, c, rec(e))
	})
	return st, err
}

// MaySend reports whether the session window has room for a frame.
func (s *Session) MaySend(ctx context.Context) (bool, error) {
	rc, err := read(ctx, &s.h, func(p unsafe.Pointer, e *internal.Record) C.int {
		return C.go_amqp_session_may_send(s.ptr(p), rec(e))
	})
	return rc == 1, err
}

// Attach attaches a link named name in role, returning once the peer's
// answering attach arrived: until then nothing is known about what the
// peer created. address names the terminus of this end (a sender's
// target, a receiver's source), "" for none (a sender's anonymous
// terminus: each message then carries its To); options give whole termini
// and the rest, nil for the defaults. The options are built and validated
// before anything starts.
func (s *Session) Attach(ctx context.Context, name string, role Role, address string, options *AttachOptions) (*Link, error) {
	opts, err := linkOptions(name, role, address, options)
	if err != nil {
		return nil, err
	}
	defer C.weida_amqp_link_options_drop(opts)
	var o *C.weida_amqp_session_attach_op
	var link *C.weida_amqp_link
	if err := op(ctx, &s.h,
		func(p unsafe.Pointer, e *internal.Record) C.int {
			return C.go_amqp_session_attach(s.ptr(p), opts, &o, rec(e))
		},
		func(fd *C.int64_t, e *internal.Record) C.int { return C.go_amqp_session_attach_op_fd(o, fd, rec(e)) },
		func(e *internal.Record) C.int { return C.go_amqp_session_attach_op_wait(o, &link, rec(e)) },
		func() { C.weida_amqp_session_attach_op_drop(o) }); err != nil {
		return nil, err
	}
	return newLink(link, s), nil
}

// Flow replenishes the session's incoming window and tells the peer
// (asking for its flow back with echo). The window shrinks as transfer
// frames arrive and grows only when the receiver says so: this is the
// saying so.
func (s *Session) Flow(ctx context.Context, echo bool) error {
	var o *C.weida_amqp_session_flow_op
	return op(ctx, &s.h,
		func(p unsafe.Pointer, e *internal.Record) C.int {
			return C.go_amqp_session_flow(s.ptr(p), flag(echo), &o, rec(e))
		},
		func(fd *C.int64_t, e *internal.Record) C.int { return C.go_amqp_session_flow_op_fd(o, fd, rec(e)) },
		func(e *internal.Record) C.int { return C.go_amqp_session_flow_op_wait(o, rec(e)) },
		func() { C.weida_amqp_session_flow_op_drop(o) })
}

// End ends the session and returns once the peer's end answered it.
// Idempotent.
func (s *Session) End(ctx context.Context) error { return s.EndWith(ctx, "", "") }

// EndWith is End with an end carrying the error condition (an amqp:
// symbol) and description ("" for none).
func (s *Session) EndWith(ctx context.Context, condition, description string) error {
	cond, err := optCString("condition", condition)
	if err != nil {
		return err
	}
	defer internal.Free(cond)
	desc, err := optCString("description", description)
	if err != nil {
		return err
	}
	defer internal.Free(desc)
	var o *C.weida_amqp_session_end_op
	return op(ctx, &s.h,
		func(p unsafe.Pointer, e *internal.Record) C.int {
			return C.go_amqp_session_end(s.ptr(p), cond, desc, &o, rec(e))
		},
		func(fd *C.int64_t, e *internal.Record) C.int { return C.go_amqp_session_end_op_fd(o, fd, rec(e)) },
		func(e *internal.Record) C.int { return C.go_amqp_session_end_op_wait(o, rec(e)) },
		func() { C.weida_amqp_session_end_op_drop(o) })
}

// NextEvent takes the session's next event: its end, with the condition
// the peer's end carried (or, for a session that ended with its
// connection, the connection's). After the last, io.EOF. A take whose
// context ends loses nothing: the take stays in flight in the library.
func (s *Session) NextEvent(ctx context.Context) (*SessionEvent, error) {
	raw, err := internal.Take(ctx, lib, &s.h,
		func(p unsafe.Pointer, fd *int64, e *internal.Record) int {
			return int(C.go_amqp_session_events_fd(s.ptr(p), (*C.int64_t)(fd), rec(e)))
		},
		func(p unsafe.Pointer, e *internal.Record) (*C.weida_amqp_session_event, int) {
			var out *C.weida_amqp_session_event
			rc := C.go_amqp_session_next_event(s.ptr(p), &out, rec(e))
			return out, int(rc)
		})
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, io.EOF
	}
	defer C.weida_amqp_session_event_drop(raw)
	event := &SessionEvent{Kind: SessionEventKind(C.weida_amqp_session_event_kind(raw))}
	event.Condition, err = optCondition(func(c **C.weida_amqp_condition, e *internal.Record) C.int {
		return C.go_amqp_session_event_condition(raw, c, rec(e))
	})
	return event, err
}

// Events is the iterator of the session's events, over NextEvent: it ends
// after the last and yields the error that ended a take otherwise, or
// ctx's error.
func (s *Session) Events(ctx context.Context) iter.Seq2[*SessionEvent, error] {
	return internal.Seq(func() (*SessionEvent, bool, error) {
		event, err := s.NextEvent(ctx)
		if err == io.EOF {
			return nil, false, nil
		}
		return event, err == nil, err
	})
}

// Close releases the caller's reference to the session now: every wait on
// it returns ErrClosed, every later call too. Links made from it keep it
// (R13); the AMQP end is End.
func (s *Session) Close() error { return s.h.Close() }

func (s *Session) String() string { return fmt.Sprintf("Session(channel=%d)", s.outgoing) }

// SessionState is where a session is.
type SessionState struct {
	Kind SessionStateKind
	// Usable reports whether links may still be attached and transfers
	// flow; Discarding that incoming frames are discarded rather than acted
	// upon (an end this session sent with an error).
	Usable     bool
	Discarding bool
	// Condition is a discarding or ended state's condition, nil for none.
	Condition *Condition
}

// SessionEvent is one event of a session: it has one kind, EventEnded.
type SessionEvent struct {
	Kind SessionEventKind
	// Condition is the condition the peer's end carried, nil for none; a
	// condition a caller gave EndWith is not kept.
	Condition *Condition
}

func (e *SessionEvent) String() string {
	if e.Condition == nil {
		return "SessionEvent(" + e.Kind.String() + ")"
	}
	return "SessionEvent(" + e.Kind.String() + ", " + e.Condition.String() + ")"
}

// Windows are the six flow-control variables of a session (Part 2 section
// 2.5.6), and the questions the library answers from them.
// RemoteIncomingWindow at zero is what a stalled sender is waiting for,
// however much link credit it holds.
type Windows struct {
	NextIncomingID       uint32
	IncomingWindow       uint32
	NextOutgoingID       uint32
	OutgoingWindow       uint32
	RemoteIncomingWindow uint32
	RemoteOutgoingWindow uint32
	// SeenRemoteBegin reports whether the peer's begin has been seen.
	SeenRemoteBegin bool
	// MaySend reports whether one more transfer frame fits the peer's
	// incoming window.
	MaySend bool
	// WireNextIncomingID is the next-incoming-id a flow may carry, nil
	// before the peer's begin (it MUST NOT go on the wire then).
	WireNextIncomingID *uint32
}

func (w *Windows) String() string {
	return fmt.Sprintf("Windows(incoming=%d, outgoing=%d, remote_incoming=%d, remote_outgoing=%d)",
		w.IncomingWindow, w.OutgoingWindow, w.RemoteIncomingWindow, w.RemoteOutgoingWindow)
}

func takeWindows(p *C.weida_amqp_windows) *Windows {
	defer C.weida_amqp_windows_drop(p)
	w := &Windows{
		NextIncomingID:       uint32(C.weida_amqp_windows_next_incoming_id(p)),
		IncomingWindow:       uint32(C.weida_amqp_windows_incoming_window(p)),
		NextOutgoingID:       uint32(C.weida_amqp_windows_next_outgoing_id(p)),
		OutgoingWindow:       uint32(C.weida_amqp_windows_outgoing_window(p)),
		RemoteIncomingWindow: uint32(C.weida_amqp_windows_remote_incoming_window(p)),
		RemoteOutgoingWindow: uint32(C.weida_amqp_windows_remote_outgoing_window(p)),
		SeenRemoteBegin:      C.weida_amqp_windows_seen_remote_begin(p) == 1,
		MaySend:              C.weida_amqp_windows_may_send(p) == 1,
	}
	var id C.uint32_t
	var e internal.Record
	rc := C.go_amqp_windows_wire_next_incoming_id(p, &id, rec(&e))
	if rc == 1 {
		v := uint32(id)
		w.WireNextIncomingID = &v
	} else {
		check(rc, &e)
	}
	return w
}
