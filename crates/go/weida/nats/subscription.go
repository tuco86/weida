package nats

// #include "weida_nats_go.h"
import "C"

import (
	"context"
	"fmt"
	"io"
	"iter"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Subscription is one SUB: the messages the server delivers to it, and
// what it asked for. It keeps its connection alive in the library, so a
// program that keeps a subscription and closes the Connection still has
// its messages.
//
// A subscription ends when it is unsubscribed, when its auto-unsubscribe
// count is reached, when the server refuses it (Refusal) or when the
// connection ends; Next returns io.EOF then, once every message was taken.
// A take that gives up (its context ended) leaves the take in flight in the
// library, so the next one gets what it would have; one that ended in the
// instant a message arrived returns the message. Several goroutines may
// take from one subscription; each message goes to one of them. Closing it
// unsubscribes, as dropping the library's Subscription does, and every
// take waiting on it returns ErrClosed.
type Subscription struct {
	h          internal.Handle
	sid        uint64
	subject    string
	queueGroup *string
}

func dropSubscription(p unsafe.Pointer) {
	C.weida_nats_subscription_drop((*C.weida_nats_subscription)(p))
}

func subscriptionOf(p unsafe.Pointer) *C.weida_nats_subscription {
	return (*C.weida_nats_subscription)(p)
}

// newSubscription tracks a subscription and copies out what never
// changes: its sid, subject and queue group.
func newSubscription(p *C.weida_nats_subscription) (*Subscription, error) {
	s := &Subscription{}
	internal.Track(s, &s.h, unsafe.Pointer(p), dropSubscription)
	var sid C.uint64_t
	var e internal.Record
	if err := check(C.go_nats_subscription_sid(p, &sid, rec(&e)), &e); err != nil {
		s.Close()
		return nil, err
	}
	s.sid = uint64(sid)
	var n C.size_t
	subject := C.weida_nats_subscription_subject(p, &n)
	s.subject = internal.String(subject, n)
	group := C.weida_nats_subscription_queue_group(p, &n)
	s.queueGroup = internal.OptString(group, n)
	return s, nil
}

// SID is the sid this client chose, which every MSG of the subscription
// carries.
func (s *Subscription) SID() uint64 { return s.sid }

// Subject is the subject or pattern the subscription asked for.
func (s *Subscription) Subject() string { return s.subject }

// QueueGroup is the queue group the subscription joined, and false when
// it joined none.
func (s *Subscription) QueueGroup() (string, bool) {
	if s.queueGroup == nil {
		return "", false
	}
	return *s.queueGroup, true
}

// Next takes the next message, waiting for one. It returns io.EOF once
// the subscription has ended and every message was taken.
func (s *Subscription) Next(ctx context.Context) (*Message, error) {
	m, err := internal.Take(ctx, lib, &s.h, subscriptionFd,
		func(p unsafe.Pointer, e *internal.Record) (*C.weida_nats_message, int) {
			var out *C.weida_nats_message
			rc := C.go_nats_subscription_next(subscriptionOf(p), &out, rec(e))
			return out, int(rc)
		})
	return message(m, err)
}

// TryNext takes the next message if one is queued: nil and no error when
// none is, io.EOF once the subscription has ended and every message was
// taken. It never waits; while another goroutine waits in Next, it may
// find nothing, since that take holds what arrives next.
func (s *Subscription) TryNext() (*Message, error) {
	var out *C.weida_nats_message
	var e internal.Record
	rc := s.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_subscription_next(subscriptionOf(p), &out, rec(&e)))
	})
	if rc == -internal.EAGAIN {
		e.Take(rc)
		return nil, nil
	}
	return message(out, check(rc, &e))
}

// message is a take's message: io.EOF for the end of the stream.
func message(p *C.weida_nats_message, err error) (*Message, error) {
	if err != nil {
		return nil, err
	}
	if p == nil {
		return nil, io.EOF
	}
	return takeMessage(p)
}

func subscriptionFd(p unsafe.Pointer, fd *int64, e *internal.Record) int {
	return int(C.go_nats_subscription_fd(subscriptionOf(p), (*C.int64_t)(fd), rec(e)))
}

// Messages is the iterator of the messages, over Next: it ends with the
// subscription and yields the error that ended a take otherwise, or ctx's
// error. Breaking out of the loop loses nothing and leaves the
// subscription usable.
func (s *Subscription) Messages(ctx context.Context) iter.Seq2[*Message, error] {
	return internal.Seq(func() (*Message, bool, error) {
		m, err := s.Next(ctx)
		if err == io.EOF {
			return nil, false, nil
		}
		return m, err == nil, err
	})
}

// Unsubscribe removes the subscription now (UNSUB <sid>). It does not wait
// behind a Next in another goroutine, which returns io.EOF. Messages the
// server had already written stay readable: dropping them would pretend
// the UNSUB travelled back in time. Idempotent.
func (s *Subscription) Unsubscribe(ctx context.Context) error {
	return lib.Try(ctx, &s.h, subscriptionFd, func(p unsafe.Pointer, e *internal.Record) int {
		return int(C.go_nats_subscription_unsubscribe(subscriptionOf(p), rec(e)))
	})
}

// UnsubscribeAfter removes the subscription once it has received maxMsgs
// messages in total (UNSUB <sid> <max>), as the server counts them (a copy
// this client had no room for counts too), so one that has had that many
// ends at once. The count is this client's too, whatever the server sends.
func (s *Subscription) UnsubscribeAfter(ctx context.Context, maxMsgs uint64) error {
	return lib.Try(ctx, &s.h, subscriptionFd, func(p unsafe.Pointer, e *internal.Record) int {
		return int(C.go_nats_subscription_unsubscribe_after(subscriptionOf(p), C.uint64_t(maxMsgs), rec(e)))
	})
}

// Dropped is how many copies for this subscription were dropped because
// its queue (ConnectOptions.SubscriptionQueue messages, or MaxQueuedBytes
// over the connection) was full: Core NATS is at-most-once, and blocking
// would stall every other subscription. Exact while no take is in flight;
// while one is, the count as of the last take that began or finished.
func (s *Subscription) Dropped() (uint64, error) {
	var out C.uint64_t
	var e internal.Record
	rc := s.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_subscription_dropped(subscriptionOf(p), &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return 0, err
	}
	return uint64(out), nil
}

// Refusal is the server's refusal that ended the subscription, nil where
// it did not end that way (as of the last take, as Dropped).
func (s *Subscription) Refusal() (*Refusal, error) {
	var out *C.weida_nats_refusal
	var e internal.Record
	rc := s.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_subscription_refusal(subscriptionOf(p), &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil || rc == 0 {
		return nil, err
	}
	return takeRefusal(out), nil
}

// Close releases the subscription, which unsubscribes; every take waiting
// on it returns ErrClosed.
func (s *Subscription) Close() error { return s.h.Close() }

func (s *Subscription) String() string {
	group := ""
	if s.queueGroup != nil {
		group = fmt.Sprintf(", queue_group=%q", *s.queueGroup)
	}
	return fmt.Sprintf("Subscription(%q, sid=%d%s)", s.subject, s.sid, group)
}

// Refusals is the refusals the server sent from the moment of the
// Connection.Refusals call on: the -ERRs that leave the connection alone.
// ConnectOptions.RefusalQueue bounds what is kept for a reader that falls
// behind, and Lost counts what was let go. It ends with the connection;
// Next returns io.EOF then, once every refusal was taken. A take behaves
// as Subscription.Next's.
type Refusals struct{ h internal.Handle }

func dropRefusals(p unsafe.Pointer) { C.weida_nats_refusals_drop((*C.weida_nats_refusals)(p)) }

func refusalsOf(p unsafe.Pointer) *C.weida_nats_refusals { return (*C.weida_nats_refusals)(p) }

// Next takes the next refusal, waiting for one; io.EOF once the connection
// has ended and every refusal was taken.
func (r *Refusals) Next(ctx context.Context) (*Refusal, error) {
	out, err := internal.Take(ctx, lib, &r.h,
		func(p unsafe.Pointer, fd *int64, e *internal.Record) int {
			return int(C.go_nats_refusals_fd(refusalsOf(p), (*C.int64_t)(fd), rec(e)))
		},
		func(p unsafe.Pointer, e *internal.Record) (*C.weida_nats_refusal, int) {
			var out *C.weida_nats_refusal
			rc := C.go_nats_refusals_next(refusalsOf(p), &out, rec(e))
			return out, int(rc)
		})
	return refusal(out, err)
}

// TryNext takes the next refusal if one is queued: nil and no error when
// none is, io.EOF once the connection has ended and every refusal was
// taken.
func (r *Refusals) TryNext() (*Refusal, error) {
	var out *C.weida_nats_refusal
	var e internal.Record
	rc := r.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_refusals_next(refusalsOf(p), &out, rec(&e)))
	})
	if rc == -internal.EAGAIN {
		e.Take(rc)
		return nil, nil
	}
	return refusal(out, check(rc, &e))
}

func refusal(p *C.weida_nats_refusal, err error) (*Refusal, error) {
	if err != nil {
		return nil, err
	}
	if p == nil {
		return nil, io.EOF
	}
	return takeRefusal(p), nil
}

// All is the iterator of the refusals, over Next: it ends with the
// connection and yields the error that ended a take otherwise, or ctx's
// error. Breaking out of the loop loses nothing.
func (r *Refusals) All(ctx context.Context) iter.Seq2[*Refusal, error] {
	return internal.Seq(func() (*Refusal, bool, error) {
		refusal, err := r.Next(ctx)
		if err == io.EOF {
			return nil, false, nil
		}
		return refusal, err == nil, err
	})
}

// Lost is how many refusals this reader missed because it was too far
// behind to have them kept (ConnectOptions.RefusalQueue). Exact while no
// take is in flight; while one is, the count as of the last take that
// finished.
func (r *Refusals) Lost() (uint64, error) {
	var out C.uint64_t
	var e internal.Record
	rc := r.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_nats_refusals_lost(refusalsOf(p), &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return 0, err
	}
	return uint64(out), nil
}

// Close releases the reader; every take waiting on it returns ErrClosed.
func (r *Refusals) Close() error { return r.h.Close() }

func (r *Refusals) String() string { return "Refusals()" }
