// JavaScript values to the ABI's argument shapes: each refusal is thrown
// where the value is written, naming the argument, before anything starts.
// The Python package's tests/unit/test_convert.py; the message's round trip
// through a C handle needs a socket and is
// test/integration/messages.test.js.
import assert from "node:assert/strict";
import { test } from "node:test";

import * as zmq from "../../lib/index.js";

test("a timeout is milliseconds that are a bound, or none", async () => {
  // Refused before the receive starts, so nothing waits here.
  const context = new zmq.Context();
  const sink = new zmq.PullSocket(context);
  for (const bad of [-1, Infinity, NaN, 1e300]) {
    await assert.rejects(sink.recv({ timeoutMs: bad }), RangeError, String(bad));
  }
  for (const bad of ["1", true, 1n]) {
    await assert.rejects(sink.recv({ timeoutMs: bad }), TypeError, String(bad));
  }
  await assert.rejects(sink.recv({ timeout: 1 }), TypeError, "an unknown option is named");
  sink.drop();
  context.drop();
});

test("a duration is the abi's milliseconds, rounded", () => {
  const context = new zmq.Context({ closeBudgetMs: 250.4 });
  assert.equal(context.closeBudgetMs, 250);
  const later = new zmq.Context({ closeBudgetMs: 250.6 });
  assert.equal(later.closeBudgetMs, 251);
  context.drop();
  later.drop();
});

test("a string with a null byte is refused, not truncated", async () => {
  const context = new zmq.Context();
  const socket = new zmq.PairSocket(context);
  await assert.rejects(socket.connect("inproc://a\0b"), RangeError);
  await assert.rejects(socket.connect(new TextEncoder().encode("inproc://a")), TypeError);
  socket.drop();
  context.drop();
});

test("an empty frame is a frame and not none", () => {
  // An empty frame crosses as a non-NULL pointer of length 0 (R7): the
  // library takes it as the envelope delimiter, never as a missing value.
  const context = new zmq.Context();
  const source = new zmq.PushSocket(context);
  assert.throws(() => source.sendNowait([new Uint8Array(0)]), { kind: "EAGAIN" });
  assert.throws(() => source.sendNowait(new ArrayBuffer(0)), { kind: "EAGAIN" });
  const options = new zmq.SocketOptions();
  options.set("ZMQ_XPUB_WELCOME_MSG", new Uint8Array(0));
  source.drop();
  context.drop();
});

test("a number past a C type is refused where it is written", () => {
  assert.throws(() => new zmq.Context({ workerThreads: -1 }), RangeError);
  assert.throws(() => new zmq.Context({ workerThreads: 1.5 }), TypeError);
  assert.throws(() => new zmq.Context({ maxSockets: 2n ** 64n }), RangeError);
});
