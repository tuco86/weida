package internal

/*
#include "weida_go_core.h"
*/
import "C"

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"os"
	"time"
	"unsafe"
)

// FdFunc writes a readiness descriptor: a go_<lib>_<t>_fd, _recv_fd or
// _events_fd wrapper (out is the wrapper's int64_t *out).
type FdFunc func(out *int64, e *Record) int

// TryFunc is one attempt that does not block: a try or an op wait, through
// its go_ wrapper, which passes timeout_ms = 0.
type TryFunc func(e *Record) int

// PtrFdFunc and PtrTryFunc are FdFunc and TryFunc of a handle's own
// functions, given its C pointer under its read lock.
type (
	PtrFdFunc  func(p unsafe.Pointer, out *int64, e *Record) int
	PtrTryFunc func(p unsafe.Pointer, e *Record) int
)

// Wait runs try until it returns something other than the ABI's "not yet"
// (-EAGAIN without an errno name, Record.again), parking the goroutine in
// Go's netpoller on the descriptor fd writes in between (R11: readable when
// the next try will not block), and returns the package's error of the
// status it ended with, nil for success.
//
// owner, when not nil, is the handle the wait belongs to: closing it ends
// the park with the library's closed error, and a result given back to it
// ends the park for another attempt. Each park watches a duplicate of the
// descriptor of its own, so goroutines waiting on one handle neither queue
// behind each other nor share a deadline. The context ends the park through
// a read deadline in the past; the wait then attempts once more and returns
// what that attempt yields when it succeeds, ctx.Err() otherwise, so a
// result that arrived in that instant is not lost because the wait ended.
// An op wait's caller drops the op once Wait returns (which cancels it when
// it did not finish).
func (l *Library) Wait(ctx context.Context, owner *Handle, fd FdFunc, try TryFunc) error {
	var e Record
	rc := try(&e)
	if !e.again(rc) {
		return l.Check(rc, &e)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	p, err := owner.watch(l, fd)
	if err != nil {
		return err
	}
	defer owner.unwatch(p)
	raw, err := p.f.SyscallConn()
	if err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { p.f.SetReadDeadline(aLongTimeAgo) })
	defer stop()
	attempt := func(uintptr) bool {
		rc = try(&e)
		return !e.again(rc)
	}
	for {
		err = raw.Read(attempt)
		switch {
		case err == nil:
			return l.Check(rc, &e)
		case ctx.Err() != nil:
			return l.last(ctx, try)
		case owner != nil && owner.Closed():
			return l.Closed()
		case errors.Is(err, os.ErrDeadlineExceeded) && p.kicked.Swap(false):
			// Given back to: clear the deadline and attempt again. A
			// cancellation that set its deadline before the clear is seen
			// here; one after it sets the deadline again.
			p.f.SetReadDeadline(time.Time{})
			if ctx.Err() != nil {
				return l.last(ctx, try)
			}
		default:
			return fmt.Errorf("%s: waiting on a readiness descriptor: %w", l.Name, err)
		}
	}
}

// last is a wait's attempt after its context ended.
func (l *Library) last(ctx context.Context, try TryFunc) error {
	var e Record
	rc := try(&e)
	if rc >= 0 {
		return nil
	}
	e.Take(rc)
	return ctx.Err()
}

// Try waits on a try of the handle h (a receive, an accept, a read, a
// queue's recv): try runs with h's pointer under its read lock, and fd is
// h's readiness function (_fd, _recv_fd or _events_fd), also given the
// pointer. Closing h ends the wait with the library's closed error.
func (l *Library) Try(ctx context.Context, h *Handle, fd PtrFdFunc, try PtrTryFunc) error {
	return l.Wait(ctx, h,
		func(out *int64, e *Record) int { return fd(h.ptr(), out, e) },
		func(e *Record) int {
			return h.Call(func(p unsafe.Pointer) int { return try(p, e) })
		})
}

// The pauses of Access between attempts while no op the package started
// holds the handle: the first, and the longest it grows to.
const (
	accessPause    = time.Millisecond
	accessPauseMax = 10 * time.Millisecond
)

// Access runs call, a plain access of h (an accessor, an option, a try_
// send), until it answers something other than the ABI's "not yet"
// (Record.again), and returns the package's error of that, nil for
// success. libweida_zmq's sockets and libweida_amqp's links answer -EAGAIN
// to such a call while an op in flight holds the handle, and no descriptor
// turns readable when it lets go (B-402). So between attempts Access waits
// for the end of the ops the package started on h (Handle.OpStarted), and
// while none runs for a pause of 1 ms, growing to 10 ms (an op it cannot
// see: a proxy's), until ctx ends; ctx's error then. libweida_zmq's own
// EAGAIN (a try_send that found the queue full) is returned at once.
func (l *Library) Access(ctx context.Context, h *Handle, call PtrTryFunc) error {
	pause := accessPause
	for {
		var e Record
		rc := h.Call(func(p unsafe.Pointer) int { return call(p, &e) })
		if !e.again(rc) {
			return l.Check(rc, &e)
		}
		e.Take(rc)
		if idle := h.opsIdle(); idle != nil {
			select {
			case <-idle:
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}
		timer := time.NewTimer(pause)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
		pause = min(2*pause, accessPauseMax)
	}
}

// Take waits for the next item of a take on h, as Try does: an item given
// back to h (Handle.GiveBack) first, else what take returns. take writes
// its result only with a status of 0.
func Take[T any](ctx context.Context, l *Library, h *Handle, fd PtrFdFunc, take func(p unsafe.Pointer, e *Record) (T, int)) (T, error) {
	var v T
	err := l.Try(ctx, h, fd, func(p unsafe.Pointer, e *Record) int {
		if k, ok := h.takeKept(); ok {
			v = k.(T)
			return 0
		}
		got, rc := take(p, e)
		if rc == 0 {
			v = got
		}
		return rc
	})
	return v, err
}

// Seq is the iterator of a stream (events, deliveries, messages): it yields
// each item next returns until next reports the end (more false), and
// yields an error once, then ends. The loop body owns each item it is
// handed; breaking out of the loop loses nothing, since next is not asked
// again.
func Seq[T any](next func() (item T, more bool, err error)) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		for {
			item, more, err := next()
			if err != nil {
				var zero T
				yield(zero, err)
				return
			}
			if !more || !yield(item, nil) {
				return
			}
		}
	}
}

// readiness duplicates a readiness descriptor into an *os.File. The
// library's descriptor is non-blocking (R11), and so is the duplicate,
// which makes os.NewFile register it with the netpoller.
func readiness(l *Library, fd FdFunc) (*os.File, error) {
	var raw int64
	var e Record
	if err := l.Check(fd(&raw, &e), &e); err != nil {
		return nil, err
	}
	dup, err := C.weida_go_dup(C.int64_t(raw))
	if dup < 0 {
		return nil, fmt.Errorf("%s: duplicating a readiness descriptor: %w", l.Name, err)
	}
	return os.NewFile(uintptr(dup), l.Name+"-readiness"), nil
}
