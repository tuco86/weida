// JavaScript values to the C ABI's argument shapes: refused where they are
// written, with the argument's name. The Python package's
// tests/unit/test_convert.py.
import assert from "node:assert/strict";
import { test } from "node:test";

import * as nats from "../../lib/index.js";
import { MAX_QUEUE, count, ms, subjectOf } from "../../lib/arguments.js";

const bytes = (s) => new TextEncoder().encode(s);

test("a subject is a string or octets", () => {
  assert.equal(subjectOf("subject", "orders.created"), "orders.created");
  assert.equal(subjectOf("subject", "caf\u00e9"), "caf\u00e9");
  const octets = bytes("orders.created");
  assert.equal(subjectOf("subject", octets), octets, "a Uint8Array is passed as it is");
  assert.deepEqual(subjectOf("subject", Buffer.from("a.b")), Buffer.from("a.b"));
  assert.deepEqual(subjectOf("subject", new DataView(bytes("xa.b").buffer, 1)), bytes("a.b"));
  assert.throws(() => subjectOf("subject", 5), (error) => error instanceof TypeError && /subject/.test(error.message));
});

test("a null byte is refused, not truncated", () => {
  assert.throws(() => subjectOf("subject", "a\0b"), (error) => error instanceof RangeError && /subject/.test(error.message));
  assert.throws(
    () => subjectOf("replyTo", bytes("a\0b")),
    (error) => error instanceof RangeError && /replyTo/.test(error.message),
  );
});

test("a bad duration is a configuration error", () => {
  for (const bad of [Infinity, NaN, -1, -0.5, 1e30]) {
    assert.throws(() => ms("timeoutMs", bad), { kind: "Configuration" }, String(bad));
  }
  assert.throws(() => ms("timeoutMs", true), TypeError);
  assert.throws(() => ms("timeoutMs", "1000"), TypeError);
  assert.throws(() => ms("timeoutMs", undefined), (error) => error instanceof TypeError && /timeoutMs/.test(error.message));
});

test("milliseconds round, not truncate", () => {
  assert.equal(ms("x", 0.4), 0);
  assert.equal(ms("x", 0.6), 1);
  assert.equal(ms("x", 1500), 1500);
  assert.equal(ms("x", 3_600_000), 3_600_000);
});

test("integers are held to their C type", () => {
  assert.equal(count("x", 65535, 65535), 65535);
  assert.throws(() => count("x", 65536, 65535), { kind: "Configuration" });
  assert.throws(() => count("x", -1, 65535), { kind: "Configuration" });
  assert.throws(() => count("x", true, 65535), TypeError);
  assert.throws(() => count("x", 1.5, 65535), TypeError);
  assert.equal(count("x", 2n ** 64n - 1n, 2n ** 64n - 1n), 2n ** 64n - 1n, "a BigInt where a number cannot hold it");
});

test("the queue bound is the largest a channel can take", () => {
  assert.equal(count("subscriptionQueue", MAX_QUEUE, MAX_QUEUE), MAX_QUEUE);
  assert.equal(MAX_QUEUE, 2n ** 61n - 1n);
  assert.throws(() => count("subscriptionQueue", 2 ** 62, MAX_QUEUE), { kind: "Configuration" });
});

test("the refusals are NatsErrors of the configuration kind", () => {
  assert.throws(() => ms("x", -1), (error) => error instanceof nats.NatsError && error.code === "WEIDA_NATS_ECONFIGURATION");
});
