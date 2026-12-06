//go:build integration

package zmq

// The integration tier: the monitor's two renderings of one event stream,
// typed events and libzmq's two-frame inproc:// form, and the devices (the
// Python package's tests/integration/test_monitor.py and the JVM package's
// additions).

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

func TestTheMonitorHandsOutTypedEvents(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, ContextOptions{"worker_threads": 2})
	server := keep(t, must(NewPullSocket(c, nil))(t))
	events := keep(t, must(server.Monitor(ctx))(t))
	endpoint := must(server.Bind(ctx, "tcp://127.0.0.1:0"))(t)
	client := keep(t, must(NewPushSocket(c, nil))(t))
	ok(t, client.Connect(ctx, endpoint))
	ok(t, client.Send(ctx, frames("hello")))
	expect(t, server, frames("hello"))
	var seen []string
	for ev, err := range events.Events(ctx) {
		ok(t, err)
		if ev.Endpoint == "" {
			t.Errorf("%v names no endpoint", ev)
		}
		seen = append(seen, ev.Name())
		if slices.Contains(seen, "ACCEPTED") && slices.Contains(seen, "HANDSHAKE_SUCCEEDED") {
			break
		}
	}
	if !slices.Contains(seen, "LISTENING") {
		t.Errorf("events %v", seen)
	}
	// Breaking out of the loop loses nothing: the monitor stays usable.
	ok(t, server.Close())
	for _, err := range events.Events(ctx) {
		ok(t, err)
	}
}

func TestTheStreamEndsWhenItsSocketIsGone(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, ContextOptions{"worker_threads": 2})
	socket := must(NewPullSocket(c, nil))(t)
	events := keep(t, must(socket.Monitor(ctx))(t))
	must(socket.Bind(ctx, "inproc://monitor-end"))(t)
	ok(t, socket.Close())
	// Closing the socket ends the stream: the iterator ends, which is the
	// end and not a failure.
	var collected []string
	for ev, err := range events.Events(ctx) {
		ok(t, err)
		collected = append(collected, ev.Name())
	}
	if !slices.Contains(collected, "LISTENING") {
		t.Errorf("events before the end: %v", collected)
	}
	if _, err := events.Recv(ctx); err != io.EOF {
		t.Errorf("a receive after the end: %v", err)
	}
}

func TestASecondReceiverOfTheSameStreamSeesWhatFollows(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, nil)
	socket := keep(t, must(NewPullSocket(c, nil))(t))
	first := keep(t, must(socket.Monitor(ctx, EventListening))(t))
	second := keep(t, must(first.Resubscribe())(t))
	must(socket.Bind(ctx, "inproc://monitor-twice"))(t)
	for _, m := range []*Monitor{first, second} {
		if ev := must(m.Recv(ctx))(t); ev.ID != EventListening || ev.Endpoint != "inproc://monitor-twice" {
			t.Errorf("%v", ev)
		}
	}
}

func TestTheSameEventsArriveOverTheInprocPairForm(t *testing.T) {
	// What the zguide's Espresso recipe reads: two frames, event and
	// endpoint.
	ctx := t.Context()
	c := newContext(t, ContextOptions{"worker_threads": 3})
	watched := keep(t, must(NewPullSocket(c, nil))(t))
	events := keep(t, must(watched.Monitor(ctx))(t))
	reader := keep(t, must(NewPairSocket(c, nil))(t))
	writer := keep(t, must(NewPairSocket(c, nil))(t))
	must(reader.Bind(ctx, "inproc://monitor.pair"))(t)
	ok(t, writer.Connect(ctx, "inproc://monitor.pair"))
	serving, stop := context.WithCancel(ctx)
	served := testkit.Async(func() (struct{}, error) { return struct{}{}, events.ServePair(serving, writer) })
	testkit.UntilParked(t, "ServePair", 1)

	endpoint := must(watched.Bind(ctx, "tcp://127.0.0.1:0"))(t)
	source := keep(t, must(NewPushSocket(c, nil))(t))
	ok(t, source.Connect(ctx, endpoint))
	ok(t, source.Send(ctx, frames("brew")))
	expect(t, watched, frames("brew"))

	message := must(reader.Recv(ctx))(t)
	if len(message) != 2 || len(message[0]) != 6 || binary.LittleEndian.Uint16(message[0]) == 0 {
		t.Fatalf("libzmq's monitor form is two frames, the first six octets: %q", message)
	}
	ev := must(DecodeMonitorEvent(message))(t)
	if ev.ID != Event(binary.LittleEndian.Uint16(message[0])) || ev.Endpoint != string(message[1]) {
		t.Errorf("%v decoded from %q", ev, message)
	}
	stop()
	if _, err := testkit.Await(served); !errors.Is(err, context.Canceled) {
		t.Errorf("ServePair given up on: %v", err)
	}
	// The PAIR socket is given back: what the writer sends now arrives
	// after the events it wrote before.
	ok(t, writer.Send(ctx, frames("after")))
	for {
		if m := must(reader.Recv(ctx))(t); m.Equal(frames("after")) {
			break
		}
	}
}

func TestAnXSubXPubProxyWithACaptureSocket(t *testing.T) {
	// Both directions cross, and the capture gets a copy of each.
	ctx := t.Context()
	c := newContext(t, ContextOptions{"worker_threads": 4})
	frontend := keep(t, must(NewXSubSocket(c, nil))(t)) // faces the publishers
	backend := keep(t, must(NewXPubSocket(c, nil))(t))  // faces the subscribers
	must(frontend.Bind(ctx, "inproc://proxy.in"))(t)
	must(backend.Bind(ctx, "inproc://proxy.out"))(t)
	capture := keep(t, must(NewPubSocket(c, nil))(t))
	must(capture.Bind(ctx, "inproc://proxy.capture"))(t)
	trace := keep(t, must(NewSubSocket(c, nil))(t))
	ok(t, trace.Connect(ctx, "inproc://proxy.capture"))
	ok(t, trace.Subscribe(ctx, nil))
	// The capture is a PUB: what it is given before the trace's subscription
	// arrived is dropped (the slow joiner), and the subscription crosses the
	// proxy first. So the trace receives a probe before the proxy runs.
	publishedOnce(t, capture, frames("probe"))
	expect(t, trace, frames("probe"))

	running, stop := context.WithCancel(ctx)
	proxied := testkit.Async(func() (ProxyStatistics, error) { return Proxy(running, frontend, backend, capture) })

	publisher := keep(t, must(NewPubSocket(c, nil))(t))
	ok(t, publisher.Connect(ctx, "inproc://proxy.in"))
	subscriber := keep(t, must(NewSubSocket(c, nil))(t))
	ok(t, subscriber.Connect(ctx, "inproc://proxy.out"))
	ok(t, subscriber.Subscribe(ctx, []byte("weather.")))
	// Direction one: the subscription travels from the subscriber through
	// the proxy to the publisher; it arrived when a publish reaches someone.
	publishedOnce(t, publisher, frames("weather.eu", "rain"))
	// Direction two: the message itself, to the subscriber.
	expect(t, subscriber, frames("weather.eu", "rain"))
	// The capture got a copy of what crossed in both directions: the
	// subscription upstream is a message too, and it crossed first.
	var captured []Multipart
	for range 10 {
		captured = append(captured, must(trace.Recv(ctx))(t))
		if slices.ContainsFunc(captured, frames("weather.eu", "rain").Equal) {
			break
		}
	}
	if !slices.ContainsFunc(captured, frames("\x01weather.").Equal) {
		t.Errorf("the capture saw %q", captured)
	}
	stop()
	if _, err := testkit.Await(proxied); !errors.Is(err, context.Canceled) {
		t.Errorf("a proxy given up on: %v", err)
	}
	// The sockets are given back.
	must(frontend.Send(ctx, frames("\x01again")))(t)
}

func TestASteerableProxyPausesResumesReportsAndTerminates(t *testing.T) {
	ctx := t.Context()
	c := newContext(t, ContextOptions{"worker_threads": 4})
	// DEALER on both ends, so both directions of the steering show.
	frontend := keep(t, must(NewDealerSocket(c, nil))(t))
	backend := keep(t, must(NewDealerSocket(c, nil))(t))
	must(frontend.Bind(ctx, "inproc://steer.in"))(t)
	must(backend.Bind(ctx, "inproc://steer.out"))(t)
	// The control socket is a PAIR: libzmq allows PAIR or REP, and REP is
	// no device end.
	control := keep(t, must(NewPairSocket(c, nil))(t))
	must(control.Bind(ctx, "inproc://steer.control"))(t)
	steering := keep(t, must(NewPairSocket(c, nil))(t))
	ok(t, steering.Connect(ctx, "inproc://steer.control"))
	proxied := testkit.Async(func() (ProxyStatistics, error) { return ProxySteerable(ctx, frontend, backend, control, nil) })

	source := keep(t, must(NewDealerSocket(c, nil))(t))
	ok(t, source.Connect(ctx, "inproc://steer.in"))
	sink := keep(t, must(NewDealerSocket(c, nil))(t))
	ok(t, sink.Connect(ctx, "inproc://steer.out"))
	ok(t, source.Send(ctx, frames("one")))
	expect(t, sink, frames("one"))

	// STATISTICS answers on the control socket with the eight counters.
	ok(t, steering.Send(ctx, ControlStatistics))
	counters := must(DecodeProxyStatistics(must(steering.Recv(ctx))(t)))(t)
	if counters.FrontendMessagesIn < 1 {
		t.Errorf("%+v", counters)
	}
	// PAUSE stops reading; RESUME starts again, and the paused message
	// arrives rather than being lost. Only STATISTICS answers, so the test
	// asks for the counters after PAUSE: their answer says the PAUSE before
	// it was read (a command and a message on another socket have no order
	// between them), and only then sends the message the pause must hold.
	ok(t, steering.Send(ctx, ControlPause))
	ok(t, steering.Send(ctx, ControlStatistics))
	if reply := must(steering.Recv(ctx))(t); len(reply) != 8 {
		t.Errorf("a paused proxy answers its control socket with %q", reply)
	}
	ok(t, source.Send(ctx, frames("two")))
	held, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	_, err := sink.Recv(held)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a paused proxy forwarded: %v", err)
	}
	ok(t, steering.Send(ctx, ControlResume))
	expect(t, sink, frames("two"))
	// TERMINATE ends the proxy, which returns its counters.
	ok(t, steering.Send(ctx, ControlTerminate))
	statistics := must(testkit.Await(proxied))(t)
	if statistics.FrontendMessagesIn < 2 || statistics.BackendMessagesOut < 2 || statistics.FrontendBytesIn < 6 {
		t.Errorf("%+v", statistics)
	}
}

func TestAStreamerDeviceForwardsAndAPlainCallWaitsForIt(t *testing.T) {
	// The zguide's streamer, PULL in and PUSH out: a PUSH end cannot be
	// read, and the device does not try. The capture is a PUSH too.
	ctx := t.Context()
	c := newContext(t, ContextOptions{"worker_threads": 4})
	frontend := keep(t, must(NewPullSocket(c, nil))(t))
	backend := keep(t, must(NewPushSocket(c, nil))(t))
	capture := keep(t, must(NewPushSocket(c, nil))(t))
	must(frontend.Bind(ctx, "inproc://streamer.in"))(t)
	must(backend.Bind(ctx, "inproc://streamer.out"))(t)
	must(capture.Bind(ctx, "inproc://streamer.capture"))(t)
	producer := keep(t, must(NewPushSocket(c, nil))(t))
	ok(t, producer.Connect(ctx, "inproc://streamer.in"))
	consumer := keep(t, must(NewPullSocket(c, nil))(t))
	ok(t, consumer.Connect(ctx, "inproc://streamer.out"))
	trace := keep(t, must(NewPullSocket(c, nil))(t))
	ok(t, trace.Connect(ctx, "inproc://streamer.capture"))

	running, stop := context.WithCancel(ctx)
	proxied := testkit.Async(func() (ProxyStatistics, error) { return Proxy(running, frontend, backend, capture) })
	ok(t, producer.Send(ctx, frames("job 1")))
	expect(t, consumer, frames("job 1"))
	expect(t, trace, frames("job 1"))
	// The device holds its sockets: a plain call on one waits for its end.
	last := testkit.Async(func() (string, error) {
		endpoint, _, err := frontend.LastEndpoint(ctx)
		return endpoint, err
	})
	select {
	case r := <-last:
		t.Fatalf("a plain call on a device's socket returned while the device ran: %v", r)
	case <-time.After(50 * time.Millisecond):
	}
	stop()
	if _, err := testkit.Await(proxied); !errors.Is(err, context.Canceled) {
		t.Errorf("a streamer given up on: %v", err)
	}
	if endpoint := must(testkit.Await(last))(t); endpoint != "inproc://streamer.in" {
		t.Errorf("the last endpoint %q", endpoint)
	}
}

func TestClosingAnyEndOfADeviceEndsItWithEnotsock(t *testing.T) {
	// The end it reads, the end it only writes to, and its capture.
	for _, closing := range []string{"frontend", "backend", "capture"} {
		t.Run(closing, func(t *testing.T) {
			ctx := t.Context()
			c := newContext(t, ContextOptions{"worker_threads": 2})
			frontend := keep(t, must(NewPullSocket(c, nil))(t))
			backend := keep(t, must(NewPushSocket(c, nil))(t))
			capture := keep(t, must(NewPushSocket(c, nil))(t))
			ends := map[string]closer{"frontend": frontend, "backend": backend, "capture": capture}
			must(frontend.Bind(ctx, "inproc://closing.in"))(t)
			proxied := testkit.Async(func() (ProxyStatistics, error) { return Proxy(ctx, frontend, backend, capture) })
			testkit.UntilParked(t, "runDevice", 1)
			ok(t, ends[closing].Close())
			if _, err := testkit.Await(proxied); !errors.Is(err, ErrNotSock) {
				t.Errorf("a device whose %s was closed ended with %v", closing, err)
			}
		})
	}
}

func TestOnlyTheSocketsOfThisPackageAreDeviceEnds(t *testing.T) {
	// REQ and REP are no DeviceEnd (the compiler holds it); a nil end is the
	// ABI's EINVAL before anything starts.
	ctx := t.Context()
	c := newContext(t, nil)
	pull := keep(t, must(NewPullSocket(c, nil))(t))
	if _, err := Proxy(ctx, pull, nil, nil); !errors.Is(err, ErrInval) {
		t.Errorf("a proxy without a backend: %v", err)
	}
	var none *PushSocket
	if _, err := Proxy(ctx, pull, none, nil); !errors.Is(err, ErrInval) {
		t.Errorf("a proxy with a nil backend: %v", err)
	}
	if _, err := ProxySteerable(ctx, pull, keep(t, must(NewPushSocket(c, nil))(t)), nil, nil); !errors.Is(err, ErrInval) {
		t.Errorf("a steerable proxy without a control socket: %v", err)
	}
}
