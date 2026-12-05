// JavaScript values to the C ABI's argument shapes: refused where they are
// written, with the argument's name. The Python package's
// tests/unit/test_convert.py.
import assert from "node:assert/strict";
import { test } from "node:test";

import * as mqtt from "../../lib/index.js";

const bytes = (s) => new TextEncoder().encode(s);

test("the payload is the Uint8Array given", () => {
  const payload = bytes("hello");
  const message = new mqtt.Message("t", payload);
  assert.equal(message.payload, payload);
  // Another view or a buffer is viewed, not copied.
  const buffer = new ArrayBuffer(4);
  assert.equal(new mqtt.Message("t", buffer).payload.buffer, buffer);
  const view = new DataView(buffer, 1, 2);
  const viewed = new mqtt.Message("t", view).payload;
  assert.equal(viewed.byteOffset, 1);
  assert.equal(viewed.byteLength, 2);
  const buffer2 = Buffer.from("hi");
  assert.equal(new mqtt.Message("t", buffer2).payload, buffer2, "a Buffer is a Uint8Array");
});

test("a string is not bytes", () => {
  assert.throws(() => new mqtt.Message("t", "text"), (error) => error instanceof TypeError && /payload/.test(error.message));
  assert.throws(
    () => new mqtt.Message("t", null, { correlationData: "text" }),
    (error) => error instanceof TypeError && /correlationData/.test(error.message),
  );
});

test("bad milliseconds are exceptions", () => {
  for (const bad of [Infinity, NaN, -1, 1e30]) {
    assert.throws(() => new mqtt.Message("t", null, { messageExpiryMs: bad }), RangeError, String(bad));
  }
  assert.throws(() => new mqtt.ConnectOptions({ clientId: "c", keepAliveMs: -1 }), RangeError);
  assert.throws(() => new mqtt.ConnectOptions({ clientId: "c", sessionExpiryMs: Infinity }), RangeError);
  assert.throws(() => new mqtt.ConnectOptions({ clientId: "c", keepAliveMs: true }), TypeError);
});

test("milliseconds round, not truncate", () => {
  // A Keep Alive goes on the wire in whole seconds, and a non-zero one
  // under a second is refused by the library: 0.4 ms rounds to 0 (off), 0.6
  // ms to 1 ms, which is refused, and 1500 ms stays 1500.
  assert.equal(new mqtt.ConnectOptions({ keepAliveMs: 0.4 }).keepAliveMs, 0.4);
  assert.throws(() => new mqtt.ConnectOptions({ keepAliveMs: 0.6 }), { kind: "Configuration" });
  new mqtt.ConnectOptions({ keepAliveMs: 1500 });
});

test("null is the ABI's none", () => {
  // An absent session expiry and an explicit null are the same option.
  assert.equal(new mqtt.ConnectOptions({ sessionExpiryMs: null }).sessionExpiryMs, null);
  assert.equal(new mqtt.ConnectOptions({ sessionExpiryMs: 0 }).sessionExpiryMs, 0);
});

test("integers are held to their C type", () => {
  assert.equal(new mqtt.ConnectOptions({ receiveMaximum: 65535 }).receiveMaximum, 65535);
  assert.throws(() => new mqtt.ConnectOptions({ receiveMaximum: 65536 }), RangeError);
  assert.throws(() => new mqtt.ConnectOptions({ receiveMaximum: -1 }), RangeError);
  assert.throws(() => new mqtt.ConnectOptions({ receiveMaximum: true }), TypeError);
});

test("a null byte is refused, not truncated", () => {
  assert.throws(
    () => new mqtt.Message("a\0b"),
    (error) => error instanceof RangeError && /topic/.test(error.message),
  );
});
