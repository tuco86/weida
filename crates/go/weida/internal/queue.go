package internal

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"sync"
	"unsafe"
)

// Queue serves a library's request queue (docs/c/implementing.md,
// "Synchronous callbacks: the request queue"): mqtt's AUTH rounds, nats's
// nonce signing, nng's pipe events. The library asks from a reactor thread
// and blocks it until the request is answered, refused, or its bound
// expires, so the queue must be served while the operation that needs it
// waits (a connect, a dial, a socket taking connections).
//
// A package keeps one Queue per queue handle, in the value that embeds the
// handle, and exposes Serve as an iterator of requests the caller answers.
type Queue[R any] struct {
	lib *Library
	h   *Handle
	fd  PtrFdFunc
	// recv takes the next request (the queue's _recv through its go_
	// wrapper): a status, and with 0 the request, or ok false once the
	// queue has ended (0 and NULL: every asking side is gone).
	recv func(p unsafe.Pointer, e *Record) (r R, ok bool, rc int)
	// refuse refuses a request the caller did not answer; one already
	// answered or refused it leaves as it is.
	refuse func(r R)

	mu      sync.Mutex
	serving bool
	cause   error
}

// NewQueue is the Queue of the queue handle h, with its readiness
// function, its recv and its refusal.
func NewQueue[R any](l *Library, h *Handle, fd PtrFdFunc, recv func(p unsafe.Pointer, e *Record) (R, bool, int), refuse func(R)) *Queue[R] {
	return &Queue[R]{lib: l, h: h, fd: fd, recv: recv, refuse: refuse}
}

// ErrStopped is the cause of a queue whose serving loop stopped (a break,
// a return), as Cause reports it.
var ErrStopped = errors.New("the loop serving the request queue stopped")

// ErrPanicked is the cause of a queue whose serving loop panicked.
var ErrPanicked = errors.New("the loop serving the request queue panicked")

// Serve is the iterator of the queue's requests: it takes each request,
// waiting in the netpoller, and hands it to the loop body, which answers or
// refuses it, there or from another goroutine while the loop runs. It ends
// when the queue ends (closed, or every asking side gone), and when ctx
// ends, yielding ctx.Err() once.
//
// The loop is the answering side. When it goes away (ctx ends, the body
// breaks, returns or panics) while the queue lives, the queue is closed,
// which refuses every request waiting in it and every later one, the
// request the body was handed last is refused unless it was answered, and
// Cause reports why, for the failure the refusal causes, unless Fail
// recorded a cause before. A queue is served by one loop: a second Serve
// yields the library's EINVAL.
func (q *Queue[R]) Serve(ctx context.Context) iter.Seq2[R, error] {
	return func(yield func(R, error) bool) {
		var zero R
		q.mu.Lock()
		again := q.serving
		q.serving = true
		q.mu.Unlock()
		if again {
			yield(zero, fmt.Errorf("%s: the request queue is served already: %w", q.lib.Name, q.lib.Inval()))
			return
		}
		var last R
		held := false
		cause := ErrPanicked
		defer func() {
			if cause == nil {
				return
			}
			q.mu.Lock()
			if q.cause == nil {
				q.cause = cause
			}
			q.mu.Unlock()
			q.h.Close()
			if held {
				q.refuse(last)
			}
		}()
		for {
			ok := true
			r, err := Take(ctx, q.lib, q.h, q.fd, func(p unsafe.Pointer, e *Record) (R, int) {
				r, more, rc := q.recv(p, e)
				if rc == 0 {
					ok = more
				}
				return r, rc
			})
			switch {
			case err != nil && ctx.Err() != nil:
				cause = context.Cause(ctx)
				yield(zero, err)
				return
			case err != nil && q.h.Closed():
				cause = nil
				return
			case err != nil:
				cause = err
				yield(zero, err)
				return
			case !ok:
				cause = nil
				return
			}
			last, held = r, true
			if !yield(r, nil) {
				cause = ErrStopped
				return
			}
		}
	}
}

// Fail records cause, an error of the caller's own (a key it could not
// read, a signer that failed), as why the queue's requests fail: a package
// calls it before it refuses a request for that cause, so that the
// operation the refusal fails can name it (Cause). The queue lives on.
func (q *Queue[R]) Fail(cause error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.cause == nil {
		q.cause = cause
	}
}

// Cause is why the queue's requests failed: the first of a cause Fail
// recorded and the reason the loop serving the queue went away (ctx's
// cause, context.Cause, ErrStopped, ErrPanicked, or the failure that ended
// it); nil before either, and when the loop ended with the queue.
func (q *Queue[R]) Cause() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.cause
}
