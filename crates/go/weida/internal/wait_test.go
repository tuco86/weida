//go:build integration

package internal

// The integration tier: the waits and the request queue over real
// descriptors, a non-blocking pipe standing in for a library's readiness
// descriptor (R11), each byte in it an item a try takes.

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

// pipe is a stand-in library handle: readable while it holds a byte, and a
// try takes one byte. Its drop only marks a flag of its own allocation.
type pipe struct {
	h    Handle
	r, w int
}

func newPipe(t *testing.T) *pipe {
	t.Helper()
	var fds [2]int
	if err := syscall.Pipe(fds[:]); err != nil {
		t.Fatal(err)
	}
	for _, fd := range fds {
		if err := syscall.SetNonblock(fd, true); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		syscall.Close(fds[0])
		syscall.Close(fds[1])
	})
	p := &pipe{r: fds[0], w: fds[1]}
	return Track(p, &p.h, unsafe.Pointer(new(atomic.Bool)), func(c unsafe.Pointer) { (*atomic.Bool)(c).Store(true) })
}

func (p *pipe) put(t *testing.T, b byte) {
	t.Helper()
	if _, err := syscall.Write(p.w, []byte{b}); err != nil {
		t.Fatal(err)
	}
}

func (p *pipe) fd(_ unsafe.Pointer, out *int64, _ *Record) int {
	*out = int64(p.r)
	return 0
}

// take is one try: the next byte, or -EAGAIN.
func (p *pipe) take(_ unsafe.Pointer, _ *Record) (byte, int) {
	var b [1]byte
	n, err := syscall.Read(p.r, b[:])
	if n == 1 {
		return b[0], 0
	}
	if errors.Is(err, syscall.EAGAIN) {
		return 0, -EAGAIN
	}
	return 0, -EINVAL
}

func TestATakeParksUntilAnItemArrives(t *testing.T) {
	p := newPipe(t)
	got := testkit.Async(func() (byte, error) { return Take(t.Context(), testLib, &p.h, p.fd, p.take) })
	testkit.UntilParked(t, "TestATakeParksUntilAnItemArrives", 1)
	p.put(t, 7)
	if v := testkit.Must(testkit.Await(got))(t); v != 7 {
		t.Errorf("took %d, want 7", v)
	}
}

func TestTwoTakesOnOneHandleBothGetAnItem(t *testing.T) {
	p := newPipe(t)
	takes := []<-chan testkit.Result[byte]{
		testkit.Async(func() (byte, error) { return Take(t.Context(), testLib, &p.h, p.fd, p.take) }),
		testkit.Async(func() (byte, error) { return Take(t.Context(), testLib, &p.h, p.fd, p.take) }),
	}
	testkit.UntilParked(t, "TestTwoTakesOnOneHandleBothGetAnItem", 2)
	p.put(t, 1)
	p.put(t, 2)
	var got []byte
	for _, c := range takes {
		got = append(got, testkit.Must(testkit.Await(c))(t))
	}
	slices.Sort(got)
	if !slices.Equal(got, []byte{1, 2}) {
		t.Errorf("took %v", got)
	}
}

func TestClosingTheHandleEndsAParkedTakeWithClosed(t *testing.T) {
	p := newPipe(t)
	got := testkit.Async(func() (byte, error) { return Take(t.Context(), testLib, &p.h, p.fd, p.take) })
	testkit.UntilParked(t, "TestClosingTheHandleEndsAParkedTakeWithClosed", 1)
	p.h.Close()
	if _, err := testkit.Await(got); codeOf(err) != ECLOSED {
		t.Errorf("a parked take after Close: %v", err)
	}
}

func TestClosingTheHandleWhileAWaitAttemptsDoesNotDeadlock(t *testing.T) {
	// Close holds the handle's write lock while it ends the parks; a wait
	// woken in that instant is inside its attempt, holding its descriptor
	// in raw.Read, on its way to the read lock. Close must not wait for
	// that attempt (closing the descriptor waits for the I/O in flight on
	// it) while it holds the lock.
	p := newPipe(t)
	entered, proceed := make(chan struct{}), make(chan struct{})
	var attempts atomic.Int32
	got := testkit.Async(func() (struct{}, error) {
		return struct{}{}, testLib.Wait(t.Context(), &p.h,
			func(out *int64, e *Record) int { return p.fd(nil, out, e) },
			func(e *Record) int {
				// The second attempt is the first inside the park.
				if attempts.Add(1) == 2 {
					close(entered)
					<-proceed
				}
				return p.h.Call(func(ptr unsafe.Pointer) int {
					_, rc := p.take(ptr, e)
					return rc
				})
			})
	})
	<-entered
	closed := testkit.Async(func() (struct{}, error) { return struct{}{}, p.h.Close() })
	// Let the attempt go on once Close holds the write lock, or is done.
	for {
		if !p.h.mu.TryRLock() {
			break
		}
		done := p.h.closed
		p.h.mu.RUnlock()
		if done {
			break
		}
		runtime.Gosched()
	}
	close(proceed)
	testkit.Must(testkit.Await(closed))(t)
	if _, err := testkit.Await(got); codeOf(err) != ECLOSED {
		t.Errorf("a wait whose handle closed while it attempted: %v", err)
	}
}

func TestAResultGivenBackWakesAParkedTake(t *testing.T) {
	p := newPipe(t)
	got := testkit.Async(func() (byte, error) { return Take(t.Context(), testLib, &p.h, p.fd, p.take) })
	testkit.UntilParked(t, "TestAResultGivenBackWakesAParkedTake", 1)
	p.h.GiveBack(byte(9))
	if v := testkit.Must(testkit.Await(got))(t); v != 9 {
		t.Errorf("took %d, want the 9 given back", v)
	}
}

func TestAnEndedContextEndsTheParkAndLosesNothing(t *testing.T) {
	p := newPipe(t)
	ctx, cancel := context.WithCancel(t.Context())
	got := testkit.Async(func() (byte, error) { return Take(ctx, testLib, &p.h, p.fd, p.take) })
	testkit.UntilParked(t, "TestAnEndedContextEndsTheParkAndLosesNothing", 1)
	cancel()
	if _, err := testkit.Await(got); !errors.Is(err, context.Canceled) {
		t.Errorf("a canceled take: %v", err)
	}

	// An op whose result came in the instant its wait ended: the wait's
	// last attempt returns it. Nothing makes the descriptor readable, so
	// only the last attempt can see it.
	var done atomic.Bool
	op := func(*Record) int {
		if done.Load() {
			return 0
		}
		return -EAGAIN
	}
	ctx, cancel = context.WithCancel(t.Context())
	waited := testkit.Async(func() (struct{}, error) {
		return struct{}{}, testLib.Wait(ctx, nil, func(out *int64, e *Record) int { return p.fd(nil, out, e) }, op)
	})
	testkit.UntilParked(t, "TestAnEndedContextEndsTheParkAndLosesNothing", 1)
	done.Store(true)
	cancel()
	if _, err := testkit.Await(waited); err != nil {
		t.Errorf("a wait whose result came as it ended: %v", err)
	}
}

// request is a stand-in request of a queue: answered once, or refused.
type request struct {
	id       byte
	mu       sync.Mutex
	answered bool
	refused  bool
}

func (r *request) answer() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.refused {
		r.answered = true
	}
}

func (r *request) refuse() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.answered {
		r.refused = true
	}
}

// newQueue is a Queue over the pipe: each byte is a request, 0 the end of
// the queue.
func newQueue(p *pipe) *Queue[*request] {
	return NewQueue(testLib, &p.h, p.fd,
		func(ptr unsafe.Pointer, e *Record) (*request, bool, int) {
			b, rc := p.take(ptr, e)
			if rc != 0 {
				return nil, false, rc
			}
			if b == 0 {
				return nil, false, 0
			}
			return &request{id: b}, true, 0
		},
		(*request).refuse)
}

func TestTheQueueIsServedUntilItEnds(t *testing.T) {
	p := newPipe(t)
	q := newQueue(p)
	for _, b := range []byte{1, 2, 0} {
		p.put(t, b)
	}
	var ids []byte
	for r, err := range q.Serve(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		r.answer()
		ids = append(ids, r.id)
	}
	if !slices.Equal(ids, []byte{1, 2}) || q.Cause() != nil || p.h.Closed() {
		t.Errorf("served %v, cause %v, queue closed %v", ids, q.Cause(), p.h.Closed())
	}
}

func TestALoopThatStopsRefusesWhatItHeldAndClosesTheQueue(t *testing.T) {
	p := newPipe(t)
	q := newQueue(p)
	p.put(t, 1)
	var held *request
	for r, err := range q.Serve(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		held = r
		break
	}
	if held == nil || !held.refused || !p.h.Closed() || !errors.Is(q.Cause(), ErrStopped) {
		t.Errorf("after a break: held %+v, queue closed %v, cause %v", held, p.h.Closed(), q.Cause())
	}

	p = newPipe(t)
	q = newQueue(p)
	p.put(t, 1)
	for r, err := range q.Serve(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		r.answer()
		break
	}
	if !p.h.Closed() {
		t.Error("the queue lives on after its loop stopped")
	}
}

func TestAQueueWhoseContextEndsYieldsItsErrorOnce(t *testing.T) {
	p := newPipe(t)
	q := newQueue(p)
	ctx, cancel := context.WithCancel(t.Context())
	served := testkit.Async(func() ([]error, error) {
		var errs []error
		for _, err := range q.Serve(ctx) {
			errs = append(errs, err)
		}
		return errs, nil
	})
	testkit.UntilParked(t, "TestAQueueWhoseContextEndsYieldsItsErrorOnce", 1)
	cancel()
	errs := testkit.Must(testkit.Await(served))(t)
	if len(errs) != 1 || !errors.Is(errs[0], context.Canceled) || !errors.Is(q.Cause(), context.Canceled) || !p.h.Closed() {
		t.Errorf("errors %v, cause %v, queue closed %v", errs, q.Cause(), p.h.Closed())
	}
}

func TestARequestRefusedForACauseNamesItAndTheLoopsEndDoesNotReplaceIt(t *testing.T) {
	p := newPipe(t)
	q := newQueue(p)
	p.put(t, 1)
	locked := errors.New("the keyring is locked")
	var held *request
	for r, err := range q.Serve(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		held = r
		q.Fail(locked)
		r.refuse()
		break
	}
	if held == nil || !held.refused || !p.h.Closed() || !errors.Is(q.Cause(), locked) {
		t.Errorf("held %+v, queue closed %v, cause %v", held, p.h.Closed(), q.Cause())
	}
}

func TestAContextCanceledWithACauseIsTheQueuesCause(t *testing.T) {
	p := newPipe(t)
	q := newQueue(p)
	ctx, cancel := context.WithCancelCause(t.Context())
	served := testkit.Async(func() ([]error, error) {
		var errs []error
		for _, err := range q.Serve(ctx) {
			errs = append(errs, err)
		}
		return errs, nil
	})
	testkit.UntilParked(t, "TestAContextCanceledWithACauseIsTheQueuesCause", 1)
	gone := errors.New("the program is shutting down")
	cancel(gone)
	errs := testkit.Must(testkit.Await(served))(t)
	if len(errs) != 1 || !errors.Is(errs[0], context.Canceled) || !errors.Is(q.Cause(), gone) {
		t.Errorf("errors %v, cause %v", errs, q.Cause())
	}
}

func TestAQueueIsServedByOneLoop(t *testing.T) {
	p := newPipe(t)
	q := newQueue(p)
	p.put(t, 1)
	for r, err := range q.Serve(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		r.answer()
		for _, err := range q.Serve(t.Context()) {
			if codeOf(err) != EINVAL {
				t.Errorf("a second loop: %v", err)
			}
		}
		break
	}
}

func TestAnAccessHeldByAnOpItCannotSeeIsTriedAgainUntilItsContextEnds(t *testing.T) {
	p := newPipe(t)
	tries := 0
	held := func(unsafe.Pointer, *Record) int {
		tries++
		if tries < 4 {
			return -EAGAIN
		}
		return 0
	}
	if err := testLib.Access(t.Context(), &p.h, held); err != nil || tries != 4 {
		t.Errorf("an access let go after %d tries: %v", tries, err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	forever := testkit.Async(func() (struct{}, error) {
		return struct{}{}, testLib.Access(ctx, &p.h, func(unsafe.Pointer, *Record) int { return -EAGAIN })
	})
	cancel()
	if _, err := testkit.Await(forever); !errors.Is(err, context.Canceled) {
		t.Errorf("an access held for ever: %v", err)
	}
}
