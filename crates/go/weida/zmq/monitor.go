package zmq

// #include "weida_zmq_go.h"
import "C"

import (
	"context"
	"errors"
	"io"
	"iter"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Monitor is a socket's connection lifecycle (zmq_socket_monitor) as a
// stream of typed events. It ends when its socket is closed or gone, which
// is the end of the stream and not a failure: Recv returns io.EOF, the
// iterator ends. A monitor not read fast enough holds MonitorCapacity events
// and drops the oldest: the receive that finds it is the library's ErrAgain,
// and the stream continues after it.
type Monitor struct{ h internal.Handle }

func dropMonitor(p unsafe.Pointer) { C.weida_zmq_monitor_drop((*C.weida_zmq_monitor)(p)) }

func trackMonitor(p *C.weida_zmq_monitor) *Monitor {
	m := &Monitor{}
	return internal.Track(m, &m.h, unsafe.Pointer(p), dropMonitor)
}

// Recv takes the next event, parking until one arrives; io.EOF once the
// monitored socket is gone. ctx ending is ctx's error and loses nothing.
func (m *Monitor) Recv(ctx context.Context) (MonitorEvent, error) {
	ev, err := internal.Take(ctx, lib, &m.h,
		func(p unsafe.Pointer, fd *int64, e *internal.Record) int {
			return int(C.go_zmq_monitor_fd((*C.weida_zmq_monitor)(p), (*C.int64_t)(fd), rec(e)))
		},
		func(p unsafe.Pointer, e *internal.Record) (*C.weida_zmq_monitor_event, int) {
			var out *C.weida_zmq_monitor_event
			rc := C.go_zmq_monitor_recv((*C.weida_zmq_monitor)(p), &out, rec(e))
			return out, int(rc)
		})
	return monitorResult(ev, err)
}

// RecvNowait is ZMQ_DONTWAIT: the next event if one is queued, ErrAgain if
// not, io.EOF at the end.
func (m *Monitor) RecvNowait() (MonitorEvent, error) {
	var out *C.weida_zmq_monitor_event
	var e internal.Record
	rc := m.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_zmq_monitor_recv((*C.weida_zmq_monitor)(p), &out, rec(&e)))
	})
	return monitorResult(out, check(rc, &e))
}

func monitorResult(ev *C.weida_zmq_monitor_event, err error) (MonitorEvent, error) {
	if errors.Is(err, ErrNotSock) {
		return MonitorEvent{}, io.EOF
	}
	if err != nil {
		return MonitorEvent{}, err
	}
	return takeEvent(ev), nil
}

// Events is the iterator of the events, over Recv: it ends when the
// monitored socket is gone and yields any other error (a lagging monitor's
// ErrAgain, ctx's error) once, then ends. Breaking out of the loop loses
// nothing and leaves the monitor usable.
func (m *Monitor) Events(ctx context.Context) iter.Seq2[MonitorEvent, error] {
	return internal.Seq(func() (MonitorEvent, bool, error) {
		ev, err := m.Recv(ctx)
		if err == io.EOF {
			return MonitorEvent{}, false, nil
		}
		return ev, err == nil, err
	})
}

// Resubscribe is a second receiver of the same stream, which sees the
// events published from now on.
func (m *Monitor) Resubscribe() (*Monitor, error) {
	var out *C.weida_zmq_monitor
	var e internal.Record
	rc := m.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_zmq_monitor_resubscribe((*C.weida_zmq_monitor)(p), &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	return trackMonitor(out), nil
}

// ServePair writes the same events onto pair in libzmq's two-frame
// inproc:// form (DecodeMonitorEvent reads it), which is what the zguide's
// Espresso recipe reads, until the monitored socket is gone, and returns
// then. It serves what is published from this call on, through a
// Resubscribe of m, which stays usable. It holds pair while it runs, so
// plain calls on pair wait for it; ctx ending gives pair back and returns
// ctx's error.
func (m *Monitor) ServePair(ctx context.Context, pair *PairSocket) error {
	if pair == nil {
		return lib.Fail(int(CodeInval), "ServePair takes a PairSocket, not nil")
	}
	pp := pair.endpoints.p
	o, ended, err := pp.start(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_monitor_serve_pair_op
		rc := m.h.Call(func(mp unsafe.Pointer) int {
			return int(C.go_zmq_monitor_serve_pair((*C.weida_zmq_monitor)(mp), (*C.weida_zmq_pair_socket)(ptr), &out, e))
		})
		return op{unsafe.Pointer(out), servePairOp}, C.int(rc)
	})
	if err != nil {
		return err
	}
	defer ended()
	defer servePairOp.drop(o.p)
	return lib.Wait(ctx, &m.h,
		func(fd *int64, e *internal.Record) int { return int(servePairOp.fd(o.p, (*C.int64_t)(fd), rec(e))) },
		func(e *internal.Record) int { return int(servePairOp.wait(o.p, nil, rec(e))) })
}

var servePairOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_monitor_serve_pair_op_fd((*C.weida_zmq_monitor_serve_pair_op)(o), out, e)
	},
	wait: func(o, _ unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_monitor_serve_pair_op_wait((*C.weida_zmq_monitor_serve_pair_op)(o), e)
	},
	drop: func(o unsafe.Pointer) {
		C.weida_zmq_monitor_serve_pair_op_drop((*C.weida_zmq_monitor_serve_pair_op)(o))
	},
}

// Close releases the monitor: a Recv waiting on it ends with ErrClosed.
func (m *Monitor) Close() error { return m.h.Close() }

func (m *Monitor) String() string { return "zmq.Monitor" }
