// JavaScript values to the C ABI's argument shapes: refused where they are
// written, with the argument's name. The Python package's
// tests/unit/test_convert.py, through the package's own API (the
// conversions themselves are crates/js/shared/lib/convert.js).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as nng from "../../lib/index.js";

const bytes = (s) => new TextEncoder().encode(s);

test("a string is not a payload", async () => {
  assert.throws(() => new nng.Message("text"), (error) => error instanceof TypeError && /body/.test(error.message));
  const payload = bytes("hello");
  assert.equal(new nng.Message(payload).body, payload, "a Uint8Array is kept, not copied");
  const buffer = Buffer.from("hi");
  assert.equal(new nng.Message(buffer).body, buffer, "a Buffer is a Uint8Array");
  const context = new nng.Context({ workerThreads: 1 });
  await assert.rejects(new nng.PushSocket(context).send("text"), (error) => error instanceof TypeError && /body/.test(error.message));
  context.drop();
});

test("a message takes bytes and not text", () => {
  assert.throws(
    () => new nng.Message(null, { header: "text" }),
    (error) => error instanceof TypeError && /header/.test(error.message),
  );
  assert.throws(() => new nng.Message("text"), (error) => error instanceof TypeError && /body/.test(error.message));
});

test("bad milliseconds are refused", () => {
  for (const bad of [Infinity, NaN, -1, 1e30]) {
    assert.throws(() => new nng.SocketOptions({ sendTimeoutMs: bad }), RangeError, String(bad));
  }
});

test("milliseconds that are not numbers are type errors", () => {
  assert.throws(() => new nng.SocketOptions({ sendTimeoutMs: "1" }), TypeError);
  assert.throws(() => new nng.SocketOptions({ sendTimeoutMs: true }), TypeError);
});

test("milliseconds round, not truncate", () => {
  assert.equal(new nng.SocketOptions({ sendTimeoutMs: 0.4 }).sendTimeoutMs, 0);
  assert.equal(new nng.SocketOptions({ sendTimeoutMs: 0.6 }).sendTimeoutMs, 1);
  assert.equal(new nng.SocketOptions({ sendTimeoutMs: 1500 }).sendTimeoutMs, 1500);
});

test("null is the abi's none", () => {
  assert.equal(new nng.SocketOptions({ sendTimeoutMs: null }).sendTimeoutMs, null);
  assert.equal(new nng.SocketOptions({ sendTimeoutMs: 0 }).sendTimeoutMs, 0);
});

test("integers are held to their c type", () => {
  assert.equal(new nng.SocketOptions({ maxTtl: 255 }).maxTtl, 255);
  assert.throws(() => new nng.SocketOptions({ maxTtl: 2n ** 64n }), RangeError);
  assert.throws(() => new nng.SocketOptions({ maxTtl: -1 }), RangeError);
  assert.throws(() => new nng.SocketOptions({ maxTtl: true }), TypeError);
  assert.throws(() => new nng.SocketOptions({ maxTtl: 2 ** 60 }), RangeError, "past a safe integer: a BigInt");
});

test("a null byte is refused, not truncated", async () => {
  assert.throws(
    () => new nng.Tls({ serverName: "local\0host" }),
    (error) => error instanceof RangeError && /serverName/.test(error.message),
  );
  const context = new nng.Context({ workerThreads: 1 });
  await assert.rejects(
    new nng.PullSocket(context).listen("inproc://a\0b"),
    (error) => error instanceof RangeError && /url/.test(error.message),
  );
  context.drop();
});

test("empty bytes are not none", () => {
  // R7: optional bytes are NULL with length 0 for none and a non-NULL
  // pointer with length 0 for an empty value; an empty prefix is a
  // subscription to everything.
  const context = new nng.Context({ workerThreads: 1 });
  const subscriber = new nng.SubSocket(context, new nng.SocketOptions({ subscribe: new Uint8Array(0) }));
  assert.equal(subscriber.subscriptions.length, 1);
  assert.equal(subscriber.subscriptions[0].length, 0);
  context.drop();
});
