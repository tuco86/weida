package amqp

// #include "weida_amqp_go.h"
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

// Link is one link: a sender's or a receiver's end, its operations, its
// reads, and the stream of its deliveries and events.
//
// The library lends the link to one operation at a time, in the order
// they were started: a Send waiting for credit holds the link until it
// finishes or its context ends. A take of the link's events or deliveries
// yields to every other call and starts again after it, losing nothing.
// The reads (Credit, Negotiated, State, ...) answer while an operation of
// the link runs by waiting for it to end.
type Link struct {
	h            internal.Handle
	session      *Session
	name         string
	role         Role
	outputHandle uint32
}

func dropLink(p unsafe.Pointer) { C.weida_amqp_link_drop((*C.weida_amqp_link)(p)) }

func newLink(p *C.weida_amqp_link, session *Session) *Link {
	var n C.size_t
	name := C.weida_amqp_link_name(p, &n)
	l := &Link{
		session:      session,
		name:         str(name, n),
		role:         Role(C.weida_amqp_link_role(p)),
		outputHandle: uint32(C.weida_amqp_link_output_handle(p)),
	}
	return internal.Track(l, &l.h, unsafe.Pointer(p), dropLink)
}

func (l *Link) ptr(p unsafe.Pointer) *C.weida_amqp_link { return (*C.weida_amqp_link)(p) }

// Session is the session the link was attached on.
func (l *Link) Session() *Session { return l.session }

// Name is the link's name, its identity between the two containers.
func (l *Link) Name() string { return l.name }

// Role is which end of the link this is.
func (l *Link) Role() Role { return l.role }

// OutputHandle is this end's handle: the number it writes into every
// frame it sends.
func (l *Link) OutputHandle() uint32 { return l.outputHandle }

// InputHandle is the peer's handle, false before its answering attach: a
// different number in general, which is why the answer is correlated by
// name.
func (l *Link) InputHandle(ctx context.Context) (uint32, bool, error) {
	var v C.uint32_t
	rc, err := read(ctx, &l.h, func(p unsafe.Pointer, e *internal.Record) C.int {
		return C.go_amqp_link_input_handle(l.ptr(p), &v, rec(e))
	})
	if err != nil {
		return 0, false, err
	}
	return uint32(v), rc == 1, nil
}

// Negotiated is what the answering attach said: the settle modes actually
// in force and the termini the peer actually created (a broker may narrow
// rcv-settle-mode from second to first); nil before it arrived.
func (l *Link) Negotiated(ctx context.Context) (*Negotiated, error) {
	var out *C.weida_amqp_negotiated
	rc, err := read(ctx, &l.h, func(p unsafe.Pointer, e *internal.Record) C.int {
		return C.go_amqp_link_negotiated(l.ptr(p), &out, rec(e))
	})
	if err != nil || rc != 1 {
		return nil, err
	}
	return takeNegotiated(out)
}

// RemoteSource is the source the peer says is in place, nil before its
// answering attach or when it refused to provide one.
func (l *Link) RemoteSource(ctx context.Context) (*Source, error) {
	var out *C.weida_amqp_source
	rc, err := read(ctx, &l.h, func(p unsafe.Pointer, e *internal.Record) C.int {
		return C.go_amqp_link_remote_source(l.ptr(p), &out, rec(e))
	})
	if err != nil || rc != 1 {
		return nil, err
	}
	return takeSource(out)
}

// RemoteTarget is the target the peer says is in place, nil before its
// answering attach or when it refused to provide one.
func (l *Link) RemoteTarget(ctx context.Context) (*Target, error) {
	var out *C.weida_amqp_target
	rc, err := read(ctx, &l.h, func(p unsafe.Pointer, e *internal.Record) C.int {
		return C.go_amqp_link_remote_target(l.ptr(p), &out, rec(e))
	})
	if err != nil || rc != 1 {
		return nil, err
	}
	return takeTarget(out)
}

// Credit is the link's credit now.
func (l *Link) Credit(ctx context.Context) (*Credit, error) {
	var out *C.weida_amqp_credit
	if _, err := read(ctx, &l.h, func(p unsafe.Pointer, e *internal.Record) C.int {
		return C.go_amqp_link_credit(l.ptr(p), &out, rec(e))
	}); err != nil {
		return nil, err
	}
	return takeCredit(out), nil
}

// State is where the link is.
func (l *Link) State(ctx context.Context) (*LinkState, error) {
	var out *C.weida_amqp_link_state
	if _, err := read(ctx, &l.h, func(p unsafe.Pointer, e *internal.Record) C.int {
		return C.go_amqp_link_get_state(l.ptr(p), &out, rec(e))
	}); err != nil {
		return nil, err
	}
	defer C.weida_amqp_link_state_drop(out)
	s := &LinkState{
		Kind:   LinkStateKind(C.weida_amqp_link_state_kind(out)),
		Usable: C.weida_amqp_link_state_is_usable(out) == 1,
	}
	var err error
	s.Condition, err = optCondition(func(c **C.weida_amqp_condition, e *internal.Record) C.int {
		return C.go_amqp_link_state_condition(out, c, rec(e))
	})
	return s, err
}

// MaySend reports whether a message could go out now. Three conditions,
// because the protocol has three: attached, link credit, and room in the
// session window; a generous grant with a full window sends nothing.
func (l *Link) MaySend(ctx context.Context) (bool, error) {
	rc, err := read(ctx, &l.h, func(p unsafe.Pointer, e *internal.Record) C.int {
		return C.go_amqp_link_may_send(l.ptr(p), rec(e))
	})
	return rc == 1, err
}

// Unsettled are the deliveries this end still holds state for, in
// delivery-id order. Empty is the answer an application usually wants:
// nothing outstanding in either direction.
func (l *Link) Unsettled(ctx context.Context) ([]Pending, error) {
	var out *C.weida_amqp_unsettled
	if _, err := read(ctx, &l.h, func(p unsafe.Pointer, e *internal.Record) C.int {
		return C.go_amqp_link_unsettled(l.ptr(p), &out, rec(e))
	}); err != nil {
		return nil, err
	}
	defer C.weida_amqp_unsettled_drop(out)
	n := C.weida_amqp_unsettled_len(out)
	pending := make([]Pending, 0, int(n))
	for i := range n {
		var entry *C.weida_amqp_pending
		var e internal.Record
		if err := check(C.go_amqp_unsettled_at(out, i, &entry, rec(&e)), &e); err != nil {
			return nil, err
		}
		p, err := takePending(entry)
		if err != nil {
			return nil, err
		}
		pending = append(pending, p)
	}
	return pending, nil
}

// linkOp runs an operation of the link (op).
func (l *Link) linkOp(ctx context.Context, start func(p *C.weida_amqp_link, e *internal.Record) C.int,
	fd func(out *C.int64_t, e *internal.Record) C.int, wait func(e *internal.Record) C.int, drop func()) error {
	return op(ctx, &l.h, func(p unsafe.Pointer, e *internal.Record) C.int { return start(l.ptr(p), e) }, fd, wait, drop)
}

// GrantCredit grants a receiver's credit for credit more messages. It sets
// rather than adds: what goes on the wire is the absolute limit
// delivery-count + link-credit, so granting 10 twice grants 10. Nothing
// arrives before credit is granted, and this package grants none by
// itself.
func (l *Link) GrantCredit(ctx context.Context, credit uint32) error {
	var o *C.weida_amqp_link_grant_credit_op
	return l.linkOp(ctx,
		func(p *C.weida_amqp_link, e *internal.Record) C.int {
			return C.go_amqp_link_grant_credit(p, C.uint32_t(credit), &o, rec(e))
		},
		func(fd *C.int64_t, e *internal.Record) C.int { return C.go_amqp_link_grant_credit_op_fd(o, fd, rec(e)) },
		func(e *internal.Record) C.int { return C.go_amqp_link_grant_credit_op_wait(o, rec(e)) },
		func() { C.weida_amqp_link_grant_credit_op_drop(o) })
}

// Drain asks a receiver's sender to drain: consume the credit that is
// left and report. What turns "wait for a message" into "wait for a
// definite answer".
func (l *Link) Drain(ctx context.Context) error {
	var o *C.weida_amqp_link_drain_op
	return l.linkOp(ctx,
		func(p *C.weida_amqp_link, e *internal.Record) C.int { return C.go_amqp_link_drain(p, &o, rec(e)) },
		func(fd *C.int64_t, e *internal.Record) C.int { return C.go_amqp_link_drain_op_fd(o, fd, rec(e)) },
		func(e *internal.Record) C.int { return C.go_amqp_link_drain_op_wait(o, rec(e)) },
		func() { C.weida_amqp_link_drain_op_drop(o) })
}

// Stop stops a receiver with flow(link-credit=0, echo=true): transfers in
// flight may still arrive, and the echoed flow is the marker after which
// none will.
func (l *Link) Stop(ctx context.Context) error {
	var o *C.weida_amqp_link_stop_op
	return l.linkOp(ctx,
		func(p *C.weida_amqp_link, e *internal.Record) C.int { return C.go_amqp_link_stop(p, &o, rec(e)) },
		func(fd *C.int64_t, e *internal.Record) C.int { return C.go_amqp_link_stop_op_fd(o, fd, rec(e)) },
		func(e *internal.Record) C.int { return C.go_amqp_link_stop_op_wait(o, rec(e)) },
		func() { C.weida_amqp_link_stop_op_drop(o) })
}

// ReplenishSessionWindow grows a receiver's session window back and tells
// the peer (Session.Flow for the link that holds the credit).
func (l *Link) ReplenishSessionWindow(ctx context.Context) error {
	var o *C.weida_amqp_link_replenish_session_window_op
	return l.linkOp(ctx,
		func(p *C.weida_amqp_link, e *internal.Record) C.int {
			return C.go_amqp_link_replenish_session_window(p, &o, rec(e))
		},
		func(fd *C.int64_t, e *internal.Record) C.int {
			return C.go_amqp_link_replenish_session_window_op_fd(o, fd, rec(e))
		},
		func(e *internal.Record) C.int { return C.go_amqp_link_replenish_session_window_op_wait(o, rec(e)) },
		func() { C.weida_amqp_link_replenish_session_window_op_drop(o) })
}

// SendNowait sends one message of a sender and returns once it is on the
// wire, without waiting for its outcome: for a caller that wants many in
// flight and waits for each with Settled; the credit and the window still
// bound how many are. A send waiting for credit holds the link; its
// context ending withdraws it.
func (l *Link) SendNowait(ctx context.Context, m *Message) (Sent, error) {
	msg, err := m.build()
	if err != nil {
		return Sent{}, err
	}
	defer C.weida_amqp_message_drop(msg)
	var o *C.weida_amqp_link_send_op
	var sent *C.weida_amqp_sent
	if err := l.linkOp(ctx,
		func(p *C.weida_amqp_link, e *internal.Record) C.int { return C.go_amqp_link_send(p, msg, &o, rec(e)) },
		func(fd *C.int64_t, e *internal.Record) C.int { return C.go_amqp_link_send_op_fd(o, fd, rec(e)) },
		func(e *internal.Record) C.int { return C.go_amqp_link_send_op_wait(o, &sent, rec(e)) },
		func() { C.weida_amqp_link_send_op_drop(o) }); err != nil {
		return Sent{}, err
	}
	return takeSent(sent), nil
}

// SendPayloadNowait is SendNowait of a message already encoded
// (EncodeMessage, a delivery's Payload): the octets are not parsed again,
// so a forwarder passes on what it received unchanged.
func (l *Link) SendPayloadNowait(ctx context.Context, payload []byte) (Sent, error) {
	var o *C.weida_amqp_link_send_payload_op
	var sent *C.weida_amqp_sent
	if payload == nil {
		payload = []byte{}
	}
	if err := l.linkOp(ctx,
		func(p *C.weida_amqp_link, e *internal.Record) C.int {
			return C.go_amqp_link_send_payload(p, bytesIn(payload), C.size_t(len(payload)), &o, rec(e))
		},
		func(fd *C.int64_t, e *internal.Record) C.int { return C.go_amqp_link_send_payload_op_fd(o, fd, rec(e)) },
		func(e *internal.Record) C.int { return C.go_amqp_link_send_payload_op_wait(o, &sent, rec(e)) },
		func() { C.weida_amqp_link_send_payload_op_drop(o) }); err != nil {
		return Sent{}, err
	}
	return takeSent(sent), nil
}

// Send sends one message of a sender and waits for its terminal state:
// the outcome the receiver committed to, not a boolean and not "the octets
// left". On a link that settles as it sends (snd-settle-mode settled)
// nothing is coming, and Send returns nil once the message is on the
// wire. When ctx ends once the message is on the wire, the error is an
// *OutcomeError naming the delivery, whose outcome stays with the link for
// Settled.
func (l *Link) Send(ctx context.Context, m *Message) (*Outcome, error) {
	sent, err := l.SendNowait(ctx, m)
	if err != nil {
		return nil, err
	}
	return l.outcomeOf(ctx, sent)
}

// SendPayload is Send of a message already encoded.
func (l *Link) SendPayload(ctx context.Context, payload []byte) (*Outcome, error) {
	sent, err := l.SendPayloadNowait(ctx, payload)
	if err != nil {
		return nil, err
	}
	return l.outcomeOf(ctx, sent)
}

func (l *Link) outcomeOf(ctx context.Context, sent Sent) (*Outcome, error) {
	if sent.Settled {
		return nil, nil
	}
	outcome, err := l.Settled(ctx, sent.DeliveryID)
	if err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return nil, &OutcomeError{DeliveryID: sent.DeliveryID, Err: err}
	}
	return outcome, err
}

// Settled waits for the terminal state of one delivery this end sent:
// when it is settled at both ends, the only point at which the answer
// cannot change. Taking it frees the delivery's place in the unsettled
// map. A delivery this end does not hold (settled on send, settled
// already, never sent from here) is ErrConfiguration: waiting for an
// answer that cannot arrive is what a request API must not let a caller
// do. A wait whose context ends keeps the outcome for the next Settled of
// that delivery, unless it arrived in that instant: then it is returned.
func (l *Link) Settled(ctx context.Context, deliveryID uint32) (*Outcome, error) {
	var o *C.weida_amqp_link_settled_op
	var out *C.weida_amqp_outcome
	if err := l.linkOp(ctx,
		func(p *C.weida_amqp_link, e *internal.Record) C.int {
			return C.go_amqp_link_settled(p, C.uint32_t(deliveryID), &o, rec(e))
		},
		func(fd *C.int64_t, e *internal.Record) C.int { return C.go_amqp_link_settled_op_fd(o, fd, rec(e)) },
		func(e *internal.Record) C.int { return C.go_amqp_link_settled_op_wait(o, &out, rec(e)) },
		func() { C.weida_amqp_link_settled_op_drop(o) }); err != nil {
		return nil, err
	}
	return takeOutcome(out)
}

func (l *Link) eventsFd(p unsafe.Pointer, fd *int64, e *internal.Record) int {
	return int(C.go_amqp_link_events_fd(l.ptr(p), (*C.int64_t)(fd), rec(e)))
}

// NextDelivery takes a receiver's next whole message, skipping the events
// that are not one; io.EOF once the link detached before another arrived.
// A take whose context ends loses nothing: the take stays in flight in the
// library, and a delivery taken in that instant is returned.
func (l *Link) NextDelivery(ctx context.Context) (*Delivery, error) {
	raw, err := internal.Take(ctx, lib, &l.h, l.eventsFd,
		func(p unsafe.Pointer, e *internal.Record) (*C.weida_amqp_delivery, int) {
			var out *C.weida_amqp_delivery
			rc := C.go_amqp_link_next_delivery(l.ptr(p), &out, rec(e))
			return out, int(rc)
		})
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, io.EOF
	}
	return takeDelivery(raw), nil
}

// Deliveries is the iterator of the deliveries, over NextDelivery: it ends
// when the link detaches and yields the error that ended a take otherwise,
// or ctx's error. Breaking out of the loop loses nothing and leaves the
// link usable.
func (l *Link) Deliveries(ctx context.Context) iter.Seq2[*Delivery, error] {
	return internal.Seq(func() (*Delivery, bool, error) {
		d, err := l.NextDelivery(ctx)
		if err == io.EOF {
			return nil, false, nil
		}
		return d, err == nil, err
	})
}

// NextEvent takes the link's next event of any kind: a delivery, the
// outcome of a delivery this end sent (reading it takes it, so a link is
// read either through its events or through Send and Settled, not both),
// a flow with the credit it reports, the detach; io.EOF after the last.
func (l *Link) NextEvent(ctx context.Context) (*LinkEvent, error) {
	raw, err := internal.Take(ctx, lib, &l.h, l.eventsFd,
		func(p unsafe.Pointer, e *internal.Record) (*C.weida_amqp_link_event, int) {
			var out *C.weida_amqp_link_event
			rc := C.go_amqp_link_next_event(l.ptr(p), &out, rec(e))
			return out, int(rc)
		})
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, io.EOF
	}
	return takeLinkEvent(raw)
}

// Events is the iterator of the link's events, over NextEvent.
func (l *Link) Events(ctx context.Context) iter.Seq2[*LinkEvent, error] {
	return internal.Seq(func() (*LinkEvent, bool, error) {
		event, err := l.NextEvent(ctx)
		if err == io.EOF {
			return nil, false, nil
		}
		return event, err == nil, err
	})
}

// Accept accepts a delivery: the message was processed and the sender may
// retire it.
func (l *Link) Accept(ctx context.Context, deliveryID uint32) error {
	var o *C.weida_amqp_link_accept_op
	return l.linkOp(ctx,
		func(p *C.weida_amqp_link, e *internal.Record) C.int {
			return C.go_amqp_link_accept(p, C.uint32_t(deliveryID), &o, rec(e))
		},
		func(fd *C.int64_t, e *internal.Record) C.int { return C.go_amqp_link_accept_op_fd(o, fd, rec(e)) },
		func(e *internal.Record) C.int { return C.go_amqp_link_accept_op_wait(o, rec(e)) },
		func() { C.weida_amqp_link_accept_op_drop(o) })
}

// Reject rejects a delivery as invalid and unprocessable, with the error
// condition (an amqp: symbol) and description ("" for none): not
// redelivered by this node, and it increments delivery-count, which a
// redelivery limit counts.
func (l *Link) Reject(ctx context.Context, deliveryID uint32, condition, description string) error {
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
	var o *C.weida_amqp_link_reject_op
	return l.linkOp(ctx,
		func(p *C.weida_amqp_link, e *internal.Record) C.int {
			return C.go_amqp_link_reject(p, C.uint32_t(deliveryID), cond, desc, &o, rec(e))
		},
		func(fd *C.int64_t, e *internal.Record) C.int { return C.go_amqp_link_reject_op_fd(o, fd, rec(e)) },
		func(e *internal.Record) C.int { return C.go_amqp_link_reject_op_wait(o, rec(e)) },
		func() { C.weida_amqp_link_reject_op_drop(o) })
}

// Release releases a delivery, unchanged and available again;
// delivery-count is not incremented.
func (l *Link) Release(ctx context.Context, deliveryID uint32) error {
	var o *C.weida_amqp_link_release_op
	return l.linkOp(ctx,
		func(p *C.weida_amqp_link, e *internal.Record) C.int {
			return C.go_amqp_link_release(p, C.uint32_t(deliveryID), &o, rec(e))
		},
		func(fd *C.int64_t, e *internal.Record) C.int { return C.go_amqp_link_release_op_fd(o, fd, rec(e)) },
		func(e *internal.Record) C.int { return C.go_amqp_link_release_op_wait(o, rec(e)) },
		func() { C.weida_amqp_link_release_op_drop(o) })
}

// Modify makes a delivery available again, with a note. Both flags are
// tri-state because the specification gives them no default: nil leaves
// the node's own policy in charge, which is not false.
func (l *Link) Modify(ctx context.Context, deliveryID uint32, deliveryFailed, undeliverableHere *bool) error {
	var o *C.weida_amqp_link_modify_op
	return l.linkOp(ctx,
		func(p *C.weida_amqp_link, e *internal.Record) C.int {
			return C.go_amqp_link_modify(p, C.uint32_t(deliveryID), tristate(deliveryFailed), tristate(undeliverableHere), &o, rec(e))
		},
		func(fd *C.int64_t, e *internal.Record) C.int { return C.go_amqp_link_modify_op_fd(o, fd, rec(e)) },
		func(e *internal.Record) C.int { return C.go_amqp_link_modify_op_wait(o, rec(e)) },
		func() { C.weida_amqp_link_modify_op_drop(o) })
}

// SettleRange settles every delivery this end holds in first..last with
// one disposition: one frame for a batch is the point of the range.
// Deliveries in it this end no longer holds are not there, which is
// idempotence rather than an error.
func (l *Link) SettleRange(ctx context.Context, first, last uint32, d Disposition) error {
	outcome, err := d.build()
	if err != nil {
		return err
	}
	defer C.weida_amqp_outcome_drop(outcome)
	var o *C.weida_amqp_link_settle_op
	return l.linkOp(ctx,
		func(p *C.weida_amqp_link, e *internal.Record) C.int {
			return C.go_amqp_link_settle(p, C.uint32_t(first), C.uint32_t(last), outcome, &o, rec(e))
		},
		func(fd *C.int64_t, e *internal.Record) C.int { return C.go_amqp_link_settle_op_fd(o, fd, rec(e)) },
		func(e *internal.Record) C.int { return C.go_amqp_link_settle_op_wait(o, rec(e)) },
		func() { C.weida_amqp_link_settle_op_drop(o) })
}

// Detach detaches the link closed, destroying the endpoint at both ends,
// and returns once the peer's detach answered it. Idempotent.
func (l *Link) Detach(ctx context.Context) error { return l.DetachWith(ctx, true, "", "") }

// DetachWith is Detach with closed false for the detach that keeps the
// terminus (Part 2 section 2.6.4), and a detach carrying the error
// condition (an amqp: symbol) and description ("" for none).
func (l *Link) DetachWith(ctx context.Context, closed bool, condition, description string) error {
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
	var o *C.weida_amqp_link_detach_op
	return l.linkOp(ctx,
		func(p *C.weida_amqp_link, e *internal.Record) C.int {
			return C.go_amqp_link_detach(p, flag(closed), cond, desc, &o, rec(e))
		},
		func(fd *C.int64_t, e *internal.Record) C.int { return C.go_amqp_link_detach_op_fd(o, fd, rec(e)) },
		func(e *internal.Record) C.int { return C.go_amqp_link_detach_op_wait(o, rec(e)) },
		func() { C.weida_amqp_link_detach_op_drop(o) })
}

// Close releases the caller's reference to the link now: a take waiting
// on it, and every wait of an operation, returns ErrClosed; operations in
// flight in the library go on. It is not the AMQP detach (Detach).
func (l *Link) Close() error { return l.h.Close() }

func (l *Link) String() string { return fmt.Sprintf("Link(%q, %s)", l.name, l.role) }

// Credit is one link's credit, counted in messages.
type Credit struct {
	Role Role
	// DeliveryCount is where the sequence has reached (an RFC 1982 serial
	// number, not a count).
	DeliveryCount uint32
	// LinkCredit is how many more messages may be sent: zero is a stall,
	// not an error.
	LinkCredit uint32
	// Available is the sender's backlog.
	Available uint32
	// Drain says whether the receiver asked the sender to drain.
	Drain bool
	// DeliveryLimit is the absolute limit the two ends agree on,
	// DeliveryCount + LinkCredit in serial arithmetic.
	DeliveryLimit uint32
	// MaySend reports whether one more message may be sent; the session
	// window must permit the frame as well.
	MaySend bool
}

func takeCredit(p *C.weida_amqp_credit) *Credit {
	defer C.weida_amqp_credit_drop(p)
	return &Credit{
		Role:          Role(C.weida_amqp_credit_role(p)),
		DeliveryCount: uint32(C.weida_amqp_credit_delivery_count(p)),
		LinkCredit:    uint32(C.weida_amqp_credit_link_credit(p)),
		Available:     uint32(C.weida_amqp_credit_available(p)),
		Drain:         C.weida_amqp_credit_drain(p) == 1,
		DeliveryLimit: uint32(C.weida_amqp_credit_delivery_limit(p)),
		MaySend:       C.weida_amqp_credit_may_send(p) == 1,
	}
}

// Negotiated is what the answering attach reported, worth reading rather
// than assuming.
type Negotiated struct {
	SndSettleMode SenderSettleMode
	RcvSettleMode ReceiverSettleMode
	// RemoteSource and RemoteTarget are the termini the peer set, nil where
	// it refused to provide one (after which it MUST detach).
	RemoteSource *Source
	RemoteTarget *Target
	// RemoteMaxMessageSize is the peer's limit, nil for none.
	RemoteMaxMessageSize      *uint64
	RemoteOfferedCapabilities []string
}

// SourceAddress is the address the peer says the source has, "" where it
// gave none.
func (n *Negotiated) SourceAddress() string {
	if n.RemoteSource == nil {
		return ""
	}
	return n.RemoteSource.Address
}

// TargetAddress is the address the peer says the target has, "" where it
// gave none.
func (n *Negotiated) TargetAddress() string {
	if n.RemoteTarget == nil {
		return ""
	}
	return n.RemoteTarget.Address
}

func takeNegotiated(p *C.weida_amqp_negotiated) (*Negotiated, error) {
	defer C.weida_amqp_negotiated_drop(p)
	n := &Negotiated{
		SndSettleMode: senderSettleModeOf(C.weida_amqp_negotiated_snd_settle_mode(p)),
		RcvSettleMode: receiverSettleModeOf(C.weida_amqp_negotiated_rcv_settle_mode(p)),
		RemoteOfferedCapabilities: listed(C.weida_amqp_negotiated_remote_offered_capability_count(p), func(i C.size_t, l *C.size_t) *C.char {
			return C.weida_amqp_negotiated_remote_offered_capability_at(p, i, l)
		}),
	}
	if size := C.weida_amqp_negotiated_remote_max_message_size(p); size >= 0 {
		v := uint64(size)
		n.RemoteMaxMessageSize = &v
	}
	var e internal.Record
	var source *C.weida_amqp_source
	rc := C.go_amqp_negotiated_remote_source(p, &source, rec(&e))
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	var err error
	if rc == 1 {
		if n.RemoteSource, err = takeSource(source); err != nil {
			return nil, err
		}
	}
	var target *C.weida_amqp_target
	rc = C.go_amqp_negotiated_remote_target(p, &target, rec(&e))
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	if rc == 1 {
		if n.RemoteTarget, err = takeTarget(target); err != nil {
			return nil, err
		}
	}
	return n, nil
}

// LinkState is where a link is.
type LinkState struct {
	Kind LinkStateKind
	// Usable reports whether deliveries may flow.
	Usable bool
	// Condition is the condition either end gave when the link detached,
	// nil for none.
	Condition *Condition
}

// Pending is one delivery this end still holds state for: this end's
// outcome and the peer's, nil where none is known yet, and who settled.
type Pending struct {
	DeliveryID   uint32
	DeliveryTag  []byte
	Ours         *Outcome
	Theirs       *Outcome
	SettledHere  bool
	SettledThere bool
}

func takePending(p *C.weida_amqp_pending) (Pending, error) {
	defer C.weida_amqp_pending_drop(p)
	var n C.size_t
	tag := C.weida_amqp_pending_delivery_tag(p, &n)
	out := Pending{
		DeliveryID:   uint32(C.weida_amqp_pending_delivery_id(p)),
		DeliveryTag:  octets(tag, n),
		SettledHere:  C.weida_amqp_pending_settled_here(p) == 1,
		SettledThere: C.weida_amqp_pending_settled_there(p) == 1,
	}
	var err error
	if out.Ours, err = optOutcome(func(o **C.weida_amqp_outcome, e *internal.Record) C.int {
		return C.go_amqp_pending_ours(p, o, rec(e))
	}); err != nil {
		return Pending{}, err
	}
	if out.Theirs, err = optOutcome(func(o **C.weida_amqp_outcome, e *internal.Record) C.int {
		return C.go_amqp_pending_theirs(p, o, rec(e))
	}); err != nil {
		return Pending{}, err
	}
	return out, nil
}

// LinkEvent is one event of a link, copied out when it arrived.
type LinkEvent struct {
	Kind LinkEventKind
	// Delivery is an EventDelivery's delivery.
	Delivery *Delivery
	// DeliveryID, Outcome and Settled are an EventOutcome's: the delivery
	// this end sent, the peer's outcome, and whether it is now settled at
	// both ends (false for a provisional answer under rcv-settle-mode
	// second).
	DeliveryID uint32
	Outcome    *Outcome
	Settled    bool
	// Credit is the credit an EventFlow reports.
	Credit *Credit
	// Condition is the condition an EventDetached carried, from either
	// end; nil for none.
	Condition *Condition
}

func (e *LinkEvent) String() string {
	switch e.Kind {
	case EventDelivery:
		return fmt.Sprintf("LinkEvent(delivery, %v)", e.Delivery)
	case EventOutcome:
		return fmt.Sprintf("LinkEvent(outcome, %d, %v, settled=%v)", e.DeliveryID, e.Outcome, e.Settled)
	case EventFlow:
		return fmt.Sprintf("LinkEvent(flow, credit=%d)", e.Credit.LinkCredit)
	}
	if e.Condition == nil {
		return "LinkEvent(" + e.Kind.String() + ")"
	}
	return "LinkEvent(" + e.Kind.String() + ", " + e.Condition.String() + ")"
}

// takeLinkEvent copies an event out and drops it.
func takeLinkEvent(p *C.weida_amqp_link_event) (*LinkEvent, error) {
	defer C.weida_amqp_link_event_drop(p)
	event := &LinkEvent{Kind: LinkEventKind(C.weida_amqp_link_event_kind(p))}
	var e internal.Record
	switch event.Kind {
	case EventDelivery:
		var d *C.weida_amqp_delivery
		if err := check(C.go_amqp_link_event_delivery(p, &d, rec(&e)), &e); err != nil {
			return nil, err
		}
		event.Delivery = takeDelivery(d)
	case EventOutcome:
		var id C.uint32_t
		var outcome *C.weida_amqp_outcome
		var settled C.int
		if err := check(C.go_amqp_link_event_outcome(p, &id, &outcome, &settled, rec(&e)), &e); err != nil {
			return nil, err
		}
		event.DeliveryID = uint32(id)
		event.Settled = settled == 1
		o, err := takeOutcome(outcome)
		if err != nil {
			return nil, err
		}
		event.Outcome = o
	case EventFlow:
		var c *C.weida_amqp_credit
		if err := check(C.go_amqp_link_event_credit(p, &c, rec(&e)), &e); err != nil {
			return nil, err
		}
		event.Credit = takeCredit(c)
	case EventDetached:
		var err error
		if event.Condition, err = optCondition(func(c **C.weida_amqp_condition, e *internal.Record) C.int {
			return C.go_amqp_link_event_condition(p, c, rec(e))
		}); err != nil {
			return nil, err
		}
	default:
		// A kind this library added and this package does not know:
		// reported as such rather than mapped onto one of the above.
		return nil, configuration("this package does not know the link event kind %d; weida_amqp (Go) is older than libweida_amqp", int(event.Kind))
	}
	return event, nil
}
