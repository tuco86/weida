// What a connect and an attach refuse where they are configured, before any
// socket is opened: every value of the options is checked by the library
// or by this package, and the refusal names it. The Python package's
// tests/unit/test_options.py.
import assert from "node:assert/strict";
import { test } from "node:test";

import * as amqp from "../../lib/index.js";
import native from "../../lib/native.js";
import { linkOptions } from "../../lib/values.js";

const isConfiguration = (pattern) => (error) =>
  error instanceof amqp.AmqpError && error.kind === "Configuration" && pattern.test(error.message);

/** A connect refused before a socket is opened (the port is never dialled). */
function refused(options, pattern) {
  return assert.rejects(amqp.connect("127.0.0.1", 1, options), isConfiguration(pattern));
}

// ---- connect ----

test("a frame size below the minimum names it", async () => {
  // 511 is below the 512 both peers MUST accept.
  await refused({ maxFrameSize: 511 }, /MIN-MAX-FRAME-SIZE/);
});

test("two sasl mechanisms are refused", async () => {
  await refused({ saslAnonymous: true, saslUser: "x" }, /two different mechanisms/);
  await refused({ saslAnonymous: true, saslExternal: true }, /two different mechanisms/);
  await refused({ saslExternal: "a", saslUser: "x", saslPassword: "y" }, /two different mechanisms/);
});

test("plain needs both a user and a password", async () => {
  await refused({ saslUser: "x" }, /PLAIN needs both/);
  await refused({ saslPassword: "y" }, /PLAIN needs both/);
});

test("a duration the clock cannot express is an exception", async () => {
  for (const bad of [-1, Number.NaN, Number.POSITIVE_INFINITY, 1e30]) {
    await assert.rejects(amqp.connect("127.0.0.1", 9, { handshakeTimeoutMs: bad }), RangeError);
  }
  for (const name of ["closeBudgetMs", "writeTimeoutMs", "idleTimeOutMs"]) {
    await assert.rejects(amqp.connect("127.0.0.1", 9, { [name]: -1 }), RangeError);
  }
  await assert.rejects(amqp.connect("127.0.0.1", 9, { handshakeTimeoutMs: true }), TypeError);
});

test("the types are held", async () => {
  await assert.rejects(amqp.connect(new TextEncoder().encode("127.0.0.1"), 1), TypeError);
  await assert.rejects(amqp.connect("127.0.0.1", 70000), RangeError);
  await assert.rejects(amqp.connect("127.0.0.1", 1, { workerThreads: 0 }), RangeError);
  await assert.rejects(amqp.connect("127.0.0.1", 1, { workerThreads: 1.5 }), TypeError);
  await assert.rejects(amqp.connect("127.0.0.1", 1, { channelMax: 70000 }), RangeError);
  await assert.rejects(amqp.connect("127.0.0.1", 1, { tls: "ca.pem" }), { name: "TypeError", message: /TlsClient/ });
  await assert.rejects(amqp.connect("127.0.0.1", 1, { offeredCapabilities: "a" }), {
    name: "TypeError",
    message: /array of strings/,
  });
  await assert.rejects(amqp.connect("127.0.0.1", 1, { containerId: "a\0b" }), {
    name: "RangeError",
    message: /null byte/,
  });
  await assert.rejects(amqp.connect("127.0.0.1", 1, { maxFrameSise: 512 }), {
    name: "TypeError",
    message: /unknown connect option: maxFrameSise/,
  });
});

test("a tls mode outside the set names the set", async () => {
  await refused({ tls: new amqp.TlsClient({ verify: false }), tlsMode: "starttls" }, /layered/);
});

test("terms without a mode cannot be asked for and a mode without terms is refused", async () => {
  await refused({ tlsMode: "direct" }, /TLS/);
});

test("an aborted connect starts nothing", async () => {
  await assert.rejects(amqp.connect("127.0.0.1", 1, { signal: AbortSignal.abort() }), { name: "AbortError" });
});

test("the defaults are the library's", () => {
  assert.equal(amqp.DEFAULT_MAX_FRAME_SIZE, 131072);
  assert.equal(amqp.DEFAULT_MAX_FRAME_SIZE, amqp.CONSTANTS.WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE);
  assert.equal(amqp.DEFAULT_IDLE_TIME_OUT_MS, 60_000);
  assert.equal(amqp.DEFAULT_HANDSHAKE_TIMEOUT_MS, amqp.CONSTANTS.WEIDA_AMQP_DEFAULT_HANDSHAKE_TIMEOUT_MS);
  assert.equal(amqp.DEFAULT_WINDOW, 400);
  assert.equal(amqp.DEFAULT_HANDLE_MAX, 255);
  assert.equal(amqp.DEFAULT_CHANNEL_MAX, 255);
  assert.equal(amqp.PORT, 5672);
  assert.equal(amqp.SECURE_PORT, 5671);
  assert.equal(amqp.UNMAPPED_CHANNEL_CONDITION, "amqp:not-allowed");
  assert.ok(Object.isFrozen(amqp.CONSTANTS));
});

// ---- attach ----

/** The link options of an attach, built and validated without a session,
 * then read back through the builder's getters. */
function built(name, role, address, options = {}) {
  const handle = linkOptions(name, role, address, options);
  try {
    return native.linkOptionsRead(handle);
  } finally {
    native.drop(handle);
  }
}

test("the defaults are valid", () => {
  const sender = built("orders", "sender", "/queues/orders");
  assert.equal(sender.role, amqp.CONSTANTS.WEIDA_AMQP_ROLE_SENDER);
  assert.equal(sender.target.address, "/queues/orders", "a sender names a target");
  const receiver = built("orders", "receiver", "/queues/orders");
  assert.equal(receiver.role, amqp.CONSTANTS.WEIDA_AMQP_ROLE_RECEIVER);
  assert.equal(receiver.source.address, "/queues/orders", "a receiver names a source");
});

test("a role outside the set is refused", () => {
  assert.throws(() => built("orders", "both", "/q"), isConfiguration(/sender, receiver/));
});

test("a settle mode outside the set is refused with the names", () => {
  assert.throws(() => built("orders", "sender", "/q", { sndSettleMode: "sometimes" }), isConfiguration(/unsettled, settled, mixed/));
  assert.throws(() => built("orders", "sender", "/q", { rcvSettleMode: "third" }), isConfiguration(/first, second/));
});

test("every settle mode is accepted", () => {
  for (const [mode, constant] of [
    ["unsettled", "SND_SETTLE_MODE_UNSETTLED"],
    ["settled", "SND_SETTLE_MODE_SETTLED"],
    ["mixed", "SND_SETTLE_MODE_MIXED"],
  ]) {
    assert.equal(built("o", "sender", "/q", { sndSettleMode: mode }).sndSettleMode, amqp.CONSTANTS[`WEIDA_AMQP_${constant}`]);
  }
  for (const [mode, constant] of [
    ["first", "RCV_SETTLE_MODE_FIRST"],
    ["second", "RCV_SETTLE_MODE_SECOND"],
  ]) {
    assert.equal(built("o", "sender", "/q", { rcvSettleMode: mode }).rcvSettleMode, amqp.CONSTANTS[`WEIDA_AMQP_${constant}`]);
  }
});

test("the terminus of this end is not named twice", () => {
  assert.throws(() => built("o", "sender", "/q", { target: new amqp.Target("x") }), RangeError);
  assert.throws(() => built("o", "receiver", null, { dynamic: true, source: new amqp.Source("x") }), RangeError);
});

test("a terminus of the wrong kind is refused", () => {
  assert.throws(() => built("o", "sender", null, { source: "q" }), { name: "TypeError", message: /Source/ });
  assert.throws(() => built("o", "sender", null, { target: "q" }), { name: "TypeError", message: /Target/ });
});

test("a whole terminus and the other end's", () => {
  const sender = built("o", "sender", null, {
    target: new amqp.Target("q", { durable: "configuration" }),
    source: new amqp.Source("other"),
  });
  assert.equal(sender.target.durable, amqp.CONSTANTS.WEIDA_AMQP_DURABILITY_CONFIGURATION);
  assert.equal(sender.source.address, "other");
  const receiver = built("o", "receiver", null, { source: new amqp.Source(null, { dynamic: true }) });
  assert.equal(receiver.source.dynamic, true);
});

test("a dynamic node is asked for without an address", () => {
  const receiver = built("o", "receiver", "/ignored", { dynamic: true });
  assert.equal(receiver.source.dynamic, true);
  assert.equal(receiver.source.address, null);
});

test("the further options of an attach are read back as written", () => {
  const options = built("o", "sender", "/q", {
    maxMessageSize: 1024,
    initialDeliveryCount: 7,
    offeredCapabilities: ["a"],
    desiredCapabilities: ["b", "c"],
  });
  assert.equal(options.maxMessageSize, 1024);
  assert.equal(options.initialDeliveryCount, 7);
  assert.deepEqual(options.offeredCapabilities, ["a"]);
  assert.deepEqual(options.desiredCapabilities, ["b", "c"]);
  assert.throws(() => built("o", "sender", "/q", { maxMessageSize: -1 }), RangeError);
  assert.throws(() => built("o", "sender", "/q", { initialDelivery: 1 }), TypeError);
});
