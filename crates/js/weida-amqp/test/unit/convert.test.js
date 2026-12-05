// JavaScript values to the C ABI's argument shapes: refused where they are
// written, with the argument's name. The Python package's
// tests/unit/test_convert.py, through the package's own API (the
// conversions themselves are crates/js/shared/lib/convert.js).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as amqp from "../../lib/index.js";

const { Message } = amqp;
const bytes = (s) => new TextEncoder().encode(s);
const header = (message) => amqp.decodeMessage(message.encode()).header;

test("a body is the uint8array given", () => {
  const body = bytes("hello");
  const message = new Message(body);
  assert.equal(message.body, body);
  // Another view and an ArrayBuffer are viewed, not copied.
  assert.deepEqual(new Message(new DataView(body.buffer)).body, body);
  assert.deepEqual(new Message(body.buffer).body, body);
});

test("a string is not bytes unless it is text", () => {
  assert.throws(() => new Message("text"), { name: "TypeError", message: /text: true/ });
  assert.throws(() => new Message(bytes(""), { userId: "text" }), { name: "TypeError", message: /userId/ });
  assert.equal(new Message("text", { text: true }).body, "text");
  assert.throws(() => new Message(bytes("bytes"), { text: true }), { name: "TypeError", message: /string/ });
});

test("bad milliseconds are exceptions", () => {
  for (const bad of [Number.POSITIVE_INFINITY, Number.NaN, -1, 1e30]) {
    assert.throws(() => new Message(bytes(""), { ttlMs: bad }), RangeError, String(bad));
  }
  assert.throws(() => new Message(bytes(""), { ttlMs: true }), TypeError);
});

test("milliseconds round, not truncate", () => {
  assert.equal(header(new Message(bytes(""), { ttlMs: 0.4 })).ttlMs, 0);
  assert.equal(header(new Message(bytes(""), { ttlMs: 0.6 })).ttlMs, 1);
  assert.equal(header(new Message(bytes(""), { ttlMs: 1500 })).ttlMs, 1500);
});

test("null is the abi's none", () => {
  // No ttl is no ttl on the wire, not a ttl of zero.
  assert.equal(header(new Message(bytes(""), { durable: true, ttlMs: null })).ttlMs, null);
  assert.equal(header(new Message(bytes(""), { ttlMs: 0 })).ttlMs, 0);
});

test("integers are held to their c type", () => {
  assert.equal(new Message(bytes(""), { priority: 255 }).priority, 255);
  assert.throws(() => new Message(bytes(""), { priority: 256 }), RangeError);
  assert.throws(() => new Message(bytes(""), { priority: -1 }), RangeError);
  assert.throws(() => new Message(bytes(""), { priority: true }), TypeError);
  assert.throws(() => new Message(bytes(""), { groupSequence: 2 ** 32 }), RangeError);
});

test("a null byte is refused, not truncated", () => {
  assert.throws(() => new Message(bytes(""), { subject: "a\0b" }), { name: "RangeError", message: /subject/ });
});

test("empty bytes are not none", () => {
  // R7: optional bytes are NULL with length 0 for none and a non-NULL
  // pointer with length 0 for an empty value.
  const read = amqp.decodeMessage(new Message(new Uint8Array(0), { userId: new Uint8Array(0) }).encode());
  assert.deepEqual(read.body, new Uint8Array(0));
  assert.deepEqual(read.properties.userId, new Uint8Array(0));
});

test("an unknown option is a type error naming it", () => {
  assert.throws(() => new Message(bytes(""), { subjekt: "s" }), { name: "TypeError", message: /subjekt/ });
});
