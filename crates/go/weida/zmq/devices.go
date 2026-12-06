package zmq

// #include "weida_zmq_go.h"
import "C"

import (
	"context"
	"runtime"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Proxy is zmq_proxy: it moves messages both ways between frontend and
// backend, one at a time, copying every message that crosses in either
// direction to capture (nil for none), the zguide's Espresso recipe. It
// runs until a socket goes away, which is a device's ordinary end (ErrTerm
// or ErrNotSock: closing any of its sockets ends it with ErrNotSock at once,
// a side it only writes to as well), or until ctx ends, which ends the device
// and gives the sockets back; it returns the counters it reached. A side
// that does not receive (a PUSH, a PUB) is never read, so a streamer, PULL in
// and PUSH out, forwards. The sockets are held while it runs: a plain call on
// one of them waits for the device to end.
func Proxy(ctx context.Context, frontend, backend, capture DeviceEnd) (ProxyStatistics, error) {
	return runDevice(ctx, frontend, backend, capture, nil)
}

// ProxySteerable is zmq_proxy_steerable: Proxy with libzmq's control
// socket. ControlPause sent to control stops reading both data sockets,
// ControlResume reads again, ControlStatistics is answered on control with
// the eight counters (DecodeProxyStatistics), and ControlTerminate ends the
// device, which returns its counters then. Only STATISTICS is answered: the
// other three are told, not asked.
func ProxySteerable(ctx context.Context, frontend, backend, control, capture DeviceEnd) (ProxyStatistics, error) {
	if endPort(control) == nil {
		return ProxyStatistics{}, lib.Fail(int(CodeInval), "a steerable proxy needs a control socket, not nil")
	}
	return runDevice(ctx, frontend, backend, capture, control)
}

func endPort(end DeviceEnd) *port {
	if end == nil {
		return nil
	}
	return end.devicePort()
}

func runDevice(ctx context.Context, frontend, backend, capture, control DeviceEnd) (ProxyStatistics, error) {
	ports := []*port{endPort(frontend), endPort(backend), endPort(capture), endPort(control)}
	if ports[0] == nil || ports[1] == nil {
		return ProxyStatistics{}, lib.Fail(int(CodeInval), "a proxy needs a frontend and a backend, not nil")
	}
	defer runtime.KeepAlive(ports)
	devices := make([]*C.weida_zmq_device, len(ports))
	defer func() {
		for _, d := range devices {
			C.weida_zmq_device_drop(d)
		}
	}()
	for i, p := range ports {
		if p == nil {
			continue
		}
		d, err := p.device(ctx)
		if err != nil {
			return ProxyStatistics{}, err
		}
		devices[i] = d
	}
	var o *C.weida_zmq_proxy_op
	var e internal.Record
	var rc C.int
	if control == nil {
		rc = C.go_zmq_proxy(devices[0], devices[1], devices[2], &o, rec(&e))
	} else {
		rc = C.go_zmq_proxy_steerable(devices[0], devices[1], devices[2], devices[3], &o, rec(&e))
	}
	if err := check(rc, &e); err != nil {
		return ProxyStatistics{}, err
	}
	// The device holds every socket it runs over: a plain call on one waits
	// for its end (internal.Library.Access).
	for _, p := range ports {
		if p != nil {
			defer p.h.OpStarted()()
		}
	}
	defer C.weida_zmq_proxy_op_drop(o)
	var out C.weida_zmq_proxy_statistics
	err := lib.Wait(ctx, nil,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_zmq_proxy_op_fd(o, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_zmq_proxy_op_wait(o, &out, rec(e))) })
	if err != nil {
		return ProxyStatistics{}, err
	}
	return statistics(&out), nil
}
