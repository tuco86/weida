package internal

import (
	"cmp"
	"io"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

// Handle is one C handle owned by a Go value (docs/c/README.md R5): the
// value embeds it (`type Client struct{ h internal.Handle }`) and hands it
// to Track once it has the C pointer.
//
// A call holds the read lock for the duration of its C call and fails with
// ECLOSED once the handle is closed; Close and the consuming calls take the
// write lock, so no call starts after the C drop (or the consuming C call)
// returned. A waiting goroutine holds no lock while it is parked.
//
// A handle the program never closes is dropped once its value is
// unreachable (runtime.AddCleanup). Go's liveness is exact: a value no live
// code uses any more is unreachable while the function that made it still
// runs, so a caller keeps a value alive (uses it later, stores it, or
// runtime.KeepAlive) as long as it needs what the handle does. A goroutine
// parked in a wait on the handle keeps it alive.
type Handle struct {
	mu      sync.RWMutex
	closed  bool
	own     *owned
	cleanup runtime.Cleanup

	// The goroutines parked on this handle, the results given back to it,
	// the ops the package started on it that have not ended, and a channel
	// closed once they have (nil while none runs).
	wmu   sync.Mutex
	parks map[*park]struct{}
	kept  []any
	ops   int
	idle  chan struct{}
}

// owned is what the cleanup of an unreachable value releases: the C
// pointer and the handles attached to it. It is an allocation of its own,
// apart from the value, which the cleanup must not reach.
type owned struct {
	ptr      unsafe.Pointer
	drop     func(unsafe.Pointer)
	attached []*Handle
}

func (o *owned) release() {
	o.drop(o.ptr)
	for _, a := range o.attached {
		a.Close()
	}
}

// Track gives obj's handle h the C pointer p, which drop releases when h is
// closed, or once obj is unreachable without having been closed or
// consumed. It returns obj.
func Track[T any](obj *T, h *Handle, p unsafe.Pointer, drop func(unsafe.Pointer)) *T {
	h.own = &owned{ptr: p, drop: drop}
	h.cleanup = runtime.AddCleanup(obj, (*owned).release, h.own)
	return obj
}

// Call runs f with the C pointer under the read lock; on a closed handle it
// returns -ECLOSED without calling f.
func (h *Handle) Call(f func(p unsafe.Pointer) int) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed {
		return -ECLOSED
	}
	return f(h.own.ptr)
}

// CallAll runs f with the C pointers of hs, in their order, under the read
// lock of each (an array of handles in, such as mqtt's subscriptions). The
// locks are taken in address order, each handle once, so two calls over
// the same handles never wait on each other. On a closed handle it returns
// -ECLOSED without calling f.
func CallAll(hs []*Handle, f func(ps []unsafe.Pointer) int) int {
	order := slices.Clone(hs)
	slices.SortFunc(order, func(a, b *Handle) int {
		return cmp.Compare(uintptr(unsafe.Pointer(a)), uintptr(unsafe.Pointer(b)))
	})
	order = slices.Compact(order)
	for i, h := range order {
		h.mu.RLock()
		if h.closed {
			for _, l := range order[:i+1] {
				l.mu.RUnlock()
			}
			return -ECLOSED
		}
	}
	defer func() {
		for _, h := range order {
			h.mu.RUnlock()
		}
	}()
	ps := make([]unsafe.Pointer, len(hs))
	for i, h := range hs {
		ps[i] = h.own.ptr
	}
	return f(ps)
}

// OpStarted counts an op the package started on h (a send that holds a
// socket or a link) until the returned function is called, once the op
// ended: waited on to its result, or dropped. Access waits for them.
func (h *Handle) OpStarted() (ended func()) {
	h.wmu.Lock()
	h.ops++
	if h.idle == nil {
		h.idle = make(chan struct{})
	}
	h.wmu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			h.wmu.Lock()
			h.ops--
			if h.ops == 0 {
				close(h.idle)
				h.idle = nil
			}
			h.wmu.Unlock()
		})
	}
}

// opsIdle is a channel closed once no op the package started on h runs,
// nil when none runs.
func (h *Handle) opsIdle() <-chan struct{} {
	h.wmu.Lock()
	defer h.wmu.Unlock()
	return h.idle
}

// Consume marks the handle closed without a drop and runs f, a C function
// that consumes the pointer on every return path (R6). The handles
// attached to it are closed, as by Close.
func (h *Handle) Consume(f func(p unsafe.Pointer) int) int {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return -ECLOSED
	}
	rest := h.release()
	rc := f(h.own.ptr)
	h.mu.Unlock()
	rest.close()
	return rc
}

// Close drops the C handle once: every later call fails with ECLOSED, every
// goroutine parked on it returns its library's closed error, a result
// given back to it and every handle attached to it are closed. It always
// returns nil.
func (h *Handle) Close() error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	rest := h.release()
	h.own.drop(h.own.ptr)
	h.mu.Unlock()
	rest.close()
	return nil
}

// Closed reports whether the handle was closed or consumed.
func (h *Handle) Closed() bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.closed
}

// Attach makes other live and die with h: Close, a consuming call and the
// cleanup of h's value close other too (a request queue with the
// connection it serves). On a closed h, other is closed at once. An
// attached handle whose value refers back to h's value is a cycle the
// cleanup never frees.
func (h *Handle) Attach(other *Handle) {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		other.Close()
		return
	}
	h.own.attached = append(h.own.attached, other)
	h.mu.Unlock()
}

// GiveBack hands v, a result a take of h took but could not hand on, back
// to h: the next Take on h returns it before asking the library, and every
// take parked on h attempts again at once (no descriptor turns readable
// for it). On a closed h, v is closed at once when it is an io.Closer, as
// a kept result is when h closes.
func (h *Handle) GiveBack(v any) {
	h.mu.RLock()
	if h.closed {
		h.mu.RUnlock()
		closeValue(v)
		return
	}
	h.wmu.Lock()
	h.kept = append(h.kept, v)
	for p := range h.parks {
		p.kick()
	}
	h.wmu.Unlock()
	h.mu.RUnlock()
}

// takeKept is the oldest result given back to h, if any.
func (h *Handle) takeKept() (any, bool) {
	h.wmu.Lock()
	defer h.wmu.Unlock()
	if len(h.kept) == 0 {
		return nil, false
	}
	v := h.kept[0]
	h.kept[0] = nil
	h.kept = h.kept[1:]
	return v, true
}

// leftovers is what a closing handle closes once its lock is released, so
// that closing them never waits on h's lock.
type leftovers struct {
	attached []*Handle
	kept     []any
}

func (l leftovers) close() {
	for _, v := range l.kept {
		closeValue(v)
	}
	for _, a := range l.attached {
		a.Close()
	}
}

// release marks the handle closed, ends every park on it and stops its
// cleanup; the write lock is held.
//
// A park is ended by a read deadline in the past, never by closing its
// descriptor here: closing an *os.File waits for the I/O in flight on it,
// and a goroutine woken in that instant is inside its attempt (holding
// the descriptor in raw.Read) on its way to the read lock this write lock
// keeps it from, which would deadlock. The wait closes its own descriptor
// once it has seen the handle closed (unwatch).
func (h *Handle) release() leftovers {
	h.closed = true
	h.cleanup.Stop()
	h.wmu.Lock()
	for p := range h.parks {
		p.f.SetReadDeadline(aLongTimeAgo)
	}
	h.parks = nil
	rest := leftovers{attached: h.own.attached, kept: h.kept}
	h.own.attached, h.kept = nil, nil
	h.wmu.Unlock()
	return rest
}

func closeValue(v any) {
	if c, ok := v.(io.Closer); ok {
		c.Close()
	}
}

// park is one goroutine's wait in the netpoller: a duplicate of a readiness
// descriptor of its own.
type park struct {
	f      *os.File
	kicked atomic.Bool
}

// aLongTimeAgo is a read deadline in the past: setting it ends a park.
var aLongTimeAgo = time.Unix(1, 0)

// kick ends the park for another attempt.
func (p *park) kick() {
	p.kicked.Store(true)
	p.f.SetReadDeadline(aLongTimeAgo)
}

// watch opens the descriptor fd writes as a park in the netpoller and
// registers it with the handle, unless the handle is closed; fd runs under
// the read lock. On a nil handle it only opens the park.
func (h *Handle) watch(l *Library, fd FdFunc) (*park, error) {
	if h == nil {
		f, err := readiness(l, fd)
		if err != nil {
			return nil, err
		}
		return &park{f: f}, nil
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed {
		return nil, l.Closed()
	}
	f, err := readiness(l, fd)
	if err != nil {
		return nil, err
	}
	p := &park{f: f}
	h.wmu.Lock()
	if h.parks == nil {
		h.parks = make(map[*park]struct{})
	}
	h.parks[p] = struct{}{}
	h.wmu.Unlock()
	return p, nil
}

func (h *Handle) unwatch(p *park) {
	if h != nil {
		h.wmu.Lock()
		delete(h.parks, p)
		h.wmu.Unlock()
	}
	p.f.Close()
}

// ptr is the C pointer, for a function that runs under the read lock of a
// handle that is not closed.
func (h *Handle) ptr() unsafe.Pointer { return h.own.ptr }
