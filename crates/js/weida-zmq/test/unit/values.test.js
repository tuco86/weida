// The values that cross: a message is one Multipart of byte frames, and what
// a send, a device or a monitor reports is a frozen value. The Python
// package's tests/unit/test_values.py and the parts of test_convert.py that
// need no socket.
import assert from "node:assert/strict";
import { test } from "node:test";

import * as zmq from "../../lib/index.js";

const bytes = (s) => new TextEncoder().encode(s);

test("a multipart is a sequence of frames", () => {
  const message = new zmq.Multipart(bytes("one"), bytes(""), bytes("three"));
  assert.equal(message.length, 3);
  assert.deepEqual(message.at(0), bytes("one"));
  assert.deepEqual(message.at(1), bytes(""));
  assert.deepEqual(message.at(-1), bytes("three"));
  assert.equal(message.at(3), undefined);
  assert.deepEqual([...message], [bytes("one"), bytes(""), bytes("three")]);
  assert.deepEqual(message.frames, [bytes("one"), bytes(""), bytes("three")]);
  assert.ok(message.equals([bytes("one"), bytes(""), bytes("three")]));
  assert.ok(message.equals(new zmq.Multipart([bytes("one"), bytes(""), bytes("three")])));
  assert.ok(!message.equals([bytes("one")]));
  assert.ok(!message.equals("not a message"));
  assert.match(String(message), /3 frame\(s\)/);
  assert.ok(Object.isFrozen(message) && Object.isFrozen(message.frames));
});

test("a message of no frames does not exist", () => {
  assert.throws(() => new zmq.Multipart(), { kind: "EINVAL", zmqErrno: "EINVAL" });
  assert.throws(() => new zmq.Multipart([]), { kind: "EINVAL" });
  // The smallest message is one empty frame, and that one is legal: it is
  // the envelope delimiter every request-reply pattern prepends.
  assert.equal(new zmq.Multipart(new Uint8Array(0)).length, 1);
});

test("a frame is bytes and never a string", () => {
  const view = new Uint8Array([1, 2, 3]);
  assert.equal(new zmq.Multipart(view).at(0), view, "a Uint8Array is kept, not copied");
  assert.deepEqual(new zmq.Multipart(new Uint16Array([0x0201]).buffer).at(0), new Uint8Array([1, 2]));
  assert.deepEqual(new zmq.Multipart(new DataView(new Uint8Array([7]).buffer)).at(0), new Uint8Array([7]));
  assert.throws(() => new zmq.Multipart("text"), /encode it first/);
  assert.throws(() => new zmq.Multipart([bytes("a"), "text"]), TypeError);
  assert.throws(() => new zmq.Multipart(42), TypeError);
});

test("a message is a multipart, one frame or an iterable of frames", () => {
  // Each form is accepted by a send: without a peer, ZMQ_DONTWAIT answers
  // EAGAIN, which a refused message never reaches.
  const context = new zmq.Context();
  const source = new zmq.PushSocket(context);
  for (const message of [
    bytes("a"),
    new Uint8Array(0),
    bytes("a").buffer,
    [bytes("a"), new Uint8Array(0)],
    new Set([bytes("a"), bytes("b")]),
    (function* frames() {
      yield bytes("a");
      yield bytes("b");
    })(),
    new zmq.Multipart(bytes("a"), bytes("b")),
  ]) {
    assert.throws(() => source.sendNowait(message), { kind: "EAGAIN" });
  }
  for (const message of ["text", [bytes("a"), "text"], 42, null]) {
    assert.throws(() => source.sendNowait(message), TypeError);
  }
  assert.throws(() => source.sendNowait([]), { kind: "EINVAL" });
  source.drop();
  context.drop();
});

test("the reports of a send are values", () => {
  const sent = new zmq.Sent(true);
  assert.equal(sent.queued, true);
  assert.equal(sent.dropped, false);
  assert.equal(new zmq.Sent(false).dropped, true);
  const published = new zmq.Published(2, 1);
  assert.deepEqual([published.delivered, published.dropped, published.unmatched], [2, 1, 0]);
  const discarded = new zmq.Discarded(3, 4);
  assert.deepEqual([discarded.outgoing, discarded.incoming], [3, 4]);
  for (const value of [sent, published, discarded]) {
    assert.ok(Object.isFrozen(value));
  }
});

test("a monitor event is typed and reads libzmq's two-frame form", () => {
  const accepted = zmq.CONSTANTS.WEIDA_ZMQ_EVENT_ACCEPTED;
  const event = new zmq.MonitorEvent(accepted, "tcp://127.0.0.1:5555", "", 0);
  assert.equal(event.name, "ACCEPTED");
  assert.equal(new zmq.MonitorEvent(0x8000, "", "", 0).name, "EVENT_0x8000");
  // The form the zguide's Espresso recipe reads: the event as a 16-bit and
  // its value as a 32-bit little-endian number, then the endpoint.
  const decoded = zmq.MonitorEvent.decode([
    Uint8Array.of(zmq.CONSTANTS.WEIDA_ZMQ_EVENT_CONNECT_RETRIED, 0, 100, 0, 0, 0),
    bytes("tcp://127.0.0.1:5555"),
  ]);
  assert.ok(decoded instanceof zmq.MonitorEvent);
  assert.equal(decoded.name, "CONNECT_RETRIED");
  assert.equal(decoded.value, 100);
  assert.equal(decoded.endpoint, "tcp://127.0.0.1:5555");
  assert.throws(() => zmq.MonitorEvent.decode([bytes("x")]), zmq.ZmqError);
});

test("the statistics of a steerable proxy read as counters", () => {
  // The reply to CONTROL_STATISTICS: eight frames of a 64-bit
  // little-endian counter each.
  const frames = Array.from({ length: 8 }, (_, i) => {
    const frame = new Uint8Array(8);
    new DataView(frame.buffer).setBigUint64(0, BigInt(i + 1), true);
    return frame;
  });
  const statistics = zmq.ProxyStatistics.decode(frames);
  assert.ok(statistics instanceof zmq.ProxyStatistics);
  assert.deepEqual(
    [
      statistics.frontendMessagesIn,
      statistics.frontendBytesIn,
      statistics.frontendMessagesOut,
      statistics.frontendBytesOut,
      statistics.backendMessagesIn,
      statistics.backendBytesIn,
      statistics.backendMessagesOut,
      statistics.backendBytesOut,
    ],
    [1, 2, 3, 4, 5, 6, 7, 8],
  );
  assert.ok(Object.isFrozen(statistics));
  assert.throws(() => new zmq.ProxyStatistics(), TypeError);
  assert.throws(() => zmq.ProxyStatistics.decode([bytes("x")]), zmq.ZmqError);
});
