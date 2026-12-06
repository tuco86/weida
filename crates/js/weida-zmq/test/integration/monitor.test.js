// The monitor and the devices. Two renderings of one event stream (an
// async iterator of typed events and libzmq's two-frame `inproc://` PAIR
// form) and the devices over the socket types the patterns use. The Python
// package's tests/integration/test_monitor.py; the proxy test is the
// central one: an XSUB/XPUB proxy with a capture socket, a message crossing
// in each direction, and one captured copy.
import assert from "node:assert/strict";

import * as zmq from "../../lib/index.js";
import { scenario, within } from "../../../shared/testing/waits.js";
import { until } from "./settle.js";

const bytes = (s) => new TextEncoder().encode(s);

scenario("the monitor is an async iterator of typed events", async () => {
  const context = new zmq.Context({ workerThreads: 2 });
  const server = new zmq.PullSocket(context);
  const events = await server.monitor();

  const endpoint = await server.bind("tcp://127.0.0.1:0");
  const client = new zmq.PushSocket(context);
  await client.connect(endpoint);
  await client.send(bytes("hello"));
  assert.ok((await server.recv()).equals([bytes("hello")]));

  const seen = [];
  for await (const event of events) {
    assert.ok(event instanceof zmq.MonitorEvent);
    assert.ok(event.endpoint, event.name);
    seen.push(event.name);
    if (seen.includes("ACCEPTED") && seen.includes("HANDSHAKE_SUCCEEDED")) {
      break;
    }
  }
  assert.ok(seen.includes("LISTENING"), String(seen));
  assert.ok(seen.includes("ACCEPTED"), String(seen));
  // The typed event carries the words, where libzmq's wire form carries a
  // number a caller has to look up.
  assert.ok(seen.every((name) => typeof name === "string"));
  context.drop();
});

scenario("the monitor ends the iteration when its socket is gone", async () => {
  const context = new zmq.Context({ workerThreads: 2 });
  const socket = new zmq.PullSocket(context);
  const events = await socket.monitor();
  await socket.bind("inproc://monitor-end");
  // Dropping the socket ends the stream, which for `for await` is the end
  // of the iteration rather than an error.
  socket.drop();
  const collected = [];
  for await (const event of events) {
    collected.push(event.name);
  }
  assert.ok(collected.length > 0, "the LISTENING event arrived before the end");
  assert.equal(await events.recv(), null);
  context.drop();
});

scenario("a second receiver of the same stream sees what follows", async () => {
  const context = new zmq.Context();
  const socket = new zmq.PullSocket(context);
  const events = await socket.monitor();
  const again = events.resubscribe();
  await socket.bind("inproc://monitor-twice");
  assert.equal((await events.recv()).name, "LISTENING");
  assert.equal((await again.recv()).name, "LISTENING");
  context.drop();
});

scenario("the same events arrive over the inproc pair form", async () => {
  // What the zguide's Espresso recipe reads: two frames, event and endpoint.
  const context = new zmq.Context({ workerThreads: 3 });
  const watched = new zmq.PullSocket(context);
  const events = await watched.monitor();

  const reader = new zmq.PairSocket(context);
  const writer = new zmq.PairSocket(context);
  await reader.bind("inproc://monitor.pair");
  await writer.connect("inproc://monitor.pair");
  const stop = new AbortController();
  const serving = events.servePair(writer, { signal: stop.signal });

  const endpoint = await watched.bind("tcp://127.0.0.1:0");
  const source = new zmq.PushSocket(context);
  await source.connect(endpoint);
  await source.send(bytes("brew"));
  assert.ok((await watched.recv()).equals([bytes("brew")]));

  const message = await reader.recv();
  assert.equal(message.length, 2, "libzmq's monitor form is two frames");
  const view = new DataView(message.at(0).buffer, message.at(0).byteOffset, message.at(0).byteLength);
  assert.notEqual(view.getUint16(0, true), 0);
  assert.ok(view.getUint32(2, true) >= 0);
  const decoded = zmq.MonitorEvent.decode(message);
  assert.equal(decoded.id, view.getUint16(0, true));
  assert.ok(decoded.endpoint.startsWith("tcp://"), decoded.endpoint);

  stop.abort();
  await assert.rejects(serving, { name: "AbortError" });
  context.drop();
});

scenario("an xsub xpub proxy with a capture socket", async () => {
  // Both directions cross, and the capture gets a copy.
  const context = new zmq.Context({ workerThreads: 4 });

  // The proxy's two ends, plus a capture socket for the trace.
  const frontend = new zmq.XSubSocket(context); // faces the publishers
  const backend = new zmq.XPubSocket(context); // faces the subscribers
  await frontend.bind("inproc://proxy.in");
  await backend.bind("inproc://proxy.out");
  const capture = new zmq.PubSocket(context);
  await capture.bind("inproc://proxy.capture");

  const trace = new zmq.SubSocket(context);
  await trace.connect("inproc://proxy.capture");
  await trace.subscribe(new Uint8Array(0));
  // The capture is a PUB: what it is given before the trace's subscription
  // arrived is dropped (the slow joiner), and the subscription crosses the
  // proxy first. So the trace receives a probe before the proxy runs.
  await until(
    "the trace's subscription to reach the capture",
    async () => (await capture.send([bytes("probe")])).delivered === 1,
  );
  assert.ok((await trace.recv()).equals([bytes("probe")]));

  const stop = new AbortController();
  const running = zmq.proxy(frontend, backend, { capture, signal: stop.signal });

  const publisher = new zmq.PubSocket(context);
  await publisher.connect("inproc://proxy.in");
  const subscriber = new zmq.SubSocket(context);
  await subscriber.connect("inproc://proxy.out");
  await subscriber.subscribe(bytes("weather."));

  // Direction one: the subscription travels from the subscriber, through
  // the XPUB, through the proxy, to the XSUB and upstream to the publisher.
  // It has arrived when the publisher's send reaches someone.
  await until(
    "the subscription to reach the publisher",
    async () => (await publisher.send([bytes("weather.eu"), bytes("rain")])).delivered === 1,
  );

  // Direction two: the message itself, all the way to the subscriber.
  assert.ok((await subscriber.recv()).equals([bytes("weather.eu"), bytes("rain")]));

  // And the capture socket got a copy of what crossed, in both directions:
  // the subscription travelling upstream is a message too, and it crossed
  // first.
  const captured = [];
  for (let n = 0; n < 10; n++) {
    captured.push(await trace.recv());
    if (captured.some((m) => m.equals([bytes("weather.eu"), bytes("rain")]))) {
      break;
    }
  }
  assert.ok(captured.some((m) => m.equals([bytes("weather.eu"), bytes("rain")])));
  assert.ok(captured.some((m) => m.equals([bytes("\x01weather.")])));
  stop.abort();
  await assert.rejects(running, { name: "AbortError" });
  context.drop();
});

scenario("a steerable proxy pauses, resumes, reports and terminates", async () => {
  const context = new zmq.Context({ workerThreads: 4 });
  // DEALER on both ends, so both directions of the steering are observable;
  // the streamer's one-way ends are the next test's.
  const frontend = new zmq.DealerSocket(context);
  const backend = new zmq.DealerSocket(context);
  await frontend.bind("inproc://steer.in");
  await backend.bind("inproc://steer.out");
  // The control socket is a PAIR: libzmq allows PAIR or REP, and REP is not
  // a device end here (its alternation is the application's).
  const control = new zmq.PairSocket(context);
  await control.bind("inproc://steer.control");
  const steering = new zmq.PairSocket(context);
  await steering.connect("inproc://steer.control");

  const running = zmq.proxySteerable(frontend, backend, control);

  const source = new zmq.DealerSocket(context);
  await source.connect("inproc://steer.in");
  const sink = new zmq.DealerSocket(context);
  await sink.connect("inproc://steer.out");

  await source.send(bytes("one"));
  assert.ok((await sink.recv()).equals([bytes("one")]));

  // STATISTICS answers on the control socket with the eight counters.
  await steering.send(zmq.CONTROL_STATISTICS);
  const counters = await steering.recv();
  assert.equal(counters.length, 8);
  assert.ok(new DataView(counters.at(0).buffer, counters.at(0).byteOffset, 8).getBigUint64(0, true) >= 1n);
  assert.ok(zmq.ProxyStatistics.decode(counters).frontendMessagesIn >= 1);

  // PAUSE stops reading; RESUME starts again and the paused message arrives
  // rather than being lost. Only STATISTICS answers: the other three
  // commands are told, not asked, which is libzmq's shape. A command and a
  // message on another socket have no order between them, so the test asks
  // for the counters after PAUSE: their answer says the PAUSE before it was
  // read, and only then does it send the message the pause must hold.
  await steering.send(zmq.CONTROL_PAUSE);
  await steering.send(zmq.CONTROL_STATISTICS);
  assert.equal((await steering.recv()).length, 8, "a paused proxy still answers its control socket");
  await source.send(bytes("two"));
  await assert.rejects(sink.recv({ timeoutMs: 200 }), { kind: "EAGAIN" });
  await steering.send(zmq.CONTROL_RESUME);
  assert.ok((await sink.recv()).equals([bytes("two")]));

  // TERMINATE ends the proxy and hands back the counters.
  await steering.send(zmq.CONTROL_TERMINATE);
  const statistics = await within("the proxy to end", running, 5000);
  assert.ok(statistics instanceof zmq.ProxyStatistics);
  assert.ok(statistics.frontendMessagesIn >= 2);
  assert.ok(statistics.backendMessagesOut >= 2);
  assert.ok(statistics.frontendBytesIn >= 6);
  // The sockets are given back: the frontend works on its own again.
  await frontend.send(bytes("after the proxy"));
  assert.ok((await source.recv()).equals([bytes("after the proxy")]));
  context.drop();
});

scenario("req and rep are not device ends", async () => {
  const context = new zmq.Context();
  const request = new zmq.ReqSocket(context);
  const reply = new zmq.RepSocket(context);
  await assert.rejects(zmq.proxy(request, reply), TypeError);
  context.drop();
});

scenario("a streamer device forwards", async () => {
  // The zguide's streamer: PULL in, PUSH out. A PUSH end cannot be read,
  // and the device does not try: it is a side that never delivers rather
  // than an ENOTSUP at the first poll. The capture socket is a PUSH too, so
  // nothing on this device receives but the frontend.
  const context = new zmq.Context({ workerThreads: 4 });
  const frontend = new zmq.PullSocket(context);
  const backend = new zmq.PushSocket(context);
  const capture = new zmq.PushSocket(context);
  await frontend.bind("inproc://streamer.in");
  await backend.bind("inproc://streamer.out");
  await capture.bind("inproc://streamer.capture");

  const producer = new zmq.PushSocket(context);
  await producer.connect("inproc://streamer.in");
  const consumer = new zmq.PullSocket(context);
  await consumer.connect("inproc://streamer.out");
  const trace = new zmq.PullSocket(context);
  await trace.connect("inproc://streamer.capture");

  const stop = new AbortController();
  let ended = false;
  const running = zmq.proxy(frontend, backend, { capture, signal: stop.signal }).finally(() => {
    ended = true;
  });

  await producer.send(bytes("job 1"));
  assert.ok((await consumer.recv()).equals([bytes("job 1")]));
  assert.ok((await trace.recv()).equals([bytes("job 1")]));
  assert.equal(ended, false, "a streamer does not die at its first poll");
  stop.abort();
  await assert.rejects(running, { name: "AbortError" });
  context.drop();
});
