// The surface, and what every connect refuses before it starts anything.
// The Python package's tests/unit/test_surfaces.py, for the half that has a
// JavaScript counterpart (docs/libraries/nats-js.md section 7: there is one
// surface, and it is asynchronous).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as nats from "../../lib/index.js";

const AsyncFunction = (async () => {}).constructor;

test("every method that waits is asynchronous and the getters are not", () => {
  for (const name of [
    "publish",
    "publishWith",
    "subscribe",
    "subscribeWithQueueGroup",
    "request",
    "requestMany",
    "flush",
    "close",
    "closed",
    "lameDuckNotice",
  ]) {
    assert.ok(nats.Connection.prototype[name] instanceof AsyncFunction, name);
  }
  for (const name of ["info", "maxPayload", "headersSupported", "isLameDuck", "state", "refusals"]) {
    assert.ok(!(nats.Connection.prototype[name] instanceof AsyncFunction), name);
  }
  for (const name of ["next", "unsubscribe", "unsubscribeAfter"]) {
    assert.ok(nats.Subscription.prototype[name] instanceof AsyncFunction, name);
  }
  assert.ok(nats.Refusals.prototype.next instanceof AsyncFunction);
  for (const Class of [nats.Subscription, nats.Refusals]) {
    assert.equal(typeof Class.prototype.tryNext, "function");
    assert.ok(!(Class.prototype.tryNext instanceof AsyncFunction));
    assert.equal(typeof Class.prototype[Symbol.asyncIterator], "function");
  }
  assert.ok(nats.connect instanceof AsyncFunction);
  assert.ok(nats.Connection.connectSharing instanceof AsyncFunction);
  assert.ok(nats.Connection.connectCurrent instanceof AsyncFunction);
});

test("a request has a window and no default for it", async () => {
  // A request API that can hang is a bug, so the window is a required
  // argument: leaving it out is refused before the handle is touched.
  const unconnected = Object.create(nats.Connection.prototype);
  await assert.rejects(unconnected.request("a", new Uint8Array(0)), (error) => {
    assert.ok(error instanceof TypeError);
    assert.match(error.message, /timeoutMs/);
    return true;
  });
  await assert.rejects(unconnected.requestMany("a", new Uint8Array(0), 1000), (error) => {
    assert.ok(error instanceof TypeError);
    assert.match(error.message, /maxReplies/);
    return true;
  });
});

test("the module constants are the library's", () => {
  assert.equal(nats.NO_RESPONDERS, 503);
  assert.equal(nats.DEFAULT_PORT, 4222);
  assert.equal(nats.INBOX_PREFIX, "_INBOX.");
  assert.ok(Object.isFrozen(nats.CONSTANTS));
  assert.equal(nats.CONSTANTS.WEIDA_NATS_DEFAULT_PING_INTERVAL_MS, 120_000);
});

test("the ambient reactor is absent", async () => {
  // libweida_nats owns its reactor and has no constructor that joins an
  // ambient one, so this rejects rather than quietly starting another.
  await assert.rejects(nats.Connection.connectCurrent("127.0.0.1", 4222), (error) => {
    assert.equal(error.kind, "Runtime");
    assert.equal(error.code, "WEIDA_NATS_ERUNTIME");
    assert.match(error.message, /ambient/);
    return true;
  });
});

test("a reactor needs a worker thread", async () => {
  await assert.rejects(nats.connect("127.0.0.1", 1, { workerThreads: 0 }), { kind: "Runtime" });
  await assert.rejects(nats.connect("127.0.0.1", 1, { workerThreads: 1.5 }), TypeError);
});

test("a connect refuses what it cannot send before it starts", async () => {
  await assert.rejects(nats.connect("127.0.0.1", 4222, { tls: "not terms" }), TypeError);
  await assert.rejects(nats.connect("127.0.0.1", 70000), { kind: "Configuration" });
  await assert.rejects(nats.connect("127.0.0.1", 4222, { nkeySigner: "not callable" }), TypeError);
  await assert.rejects(nats.connect(42, 4222), TypeError);
  await assert.rejects(nats.connect("127.0.0.1", 4222, "not options"), TypeError);
  await assert.rejects(nats.Connection.connectSharing("not a connection", "127.0.0.1", 4222), TypeError);
  const aborted = AbortSignal.abort(new Error("stop"));
  await assert.rejects(nats.connect("127.0.0.1", 4222, { signal: aborted }), /stop/);
});
