// The one surface: every call that waits returns a promise, the reads of a
// link and a session too (they may have to wait for an operation of the
// same object), and a dropped handle refuses what is asked of it without
// calling C. The Python package's tests/unit/test_surfaces.py, where the
// asyncio surface is the one this package has (docs/libraries/amqp-js.md
// section 7).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as amqp from "../../lib/index.js";
import native from "../../lib/native.js";

const AsyncFunction = (async () => {}).constructor;
const AsyncGeneratorFunction = (async function* () {}).constructor;

const WAITING = {
  Connection: ["begin", "close", "closed"],
  Session: [
    "attach", "flow", "end", "windows", "state", "maySend", "outgoingChannel", "incomingChannel", "nextEvent",
  ],
  Link: [
    "send", "sendNowait", "sendPayload", "settled", "nextDelivery", "nextEvent", "grantCredit", "drain", "stop",
    "replenishSessionWindow", "accept", "reject", "release", "modify", "settleRange", "detach", "credit",
    "negotiated", "remoteSource", "remoteTarget", "state", "maySend", "unsettled", "name", "role",
    "outputHandle", "inputHandle",
  ],
}; // prettier-ignore

for (const [name, methods] of Object.entries(WAITING)) {
  test(`every method of ${name} that may wait is async`, () => {
    for (const method of methods) {
      assert.ok(amqp[name].prototype[method] instanceof AsyncFunction, `${name}.${method}`);
    }
  });
}

test("connect is async and the streams are async iterators", () => {
  assert.ok(amqp.connect instanceof AsyncFunction);
  assert.ok(amqp.Link.prototype[Symbol.asyncIterator] instanceof AsyncGeneratorFunction);
  assert.ok(amqp.Link.prototype.events instanceof AsyncGeneratorFunction);
  assert.ok(amqp.Session.prototype.events instanceof AsyncGeneratorFunction);
});

test("the reads of a connection answer at once", () => {
  for (const method of ["remote", "state", "isUsable", "options"]) {
    assert.ok(!(amqp.Connection.prototype[method] instanceof AsyncFunction), method);
  }
});

test("the handles have no public constructor and are disposable", () => {
  for (const Class of [amqp.Connection, amqp.Session, amqp.Link]) {
    assert.throws(() => new Class(), TypeError, Class.name);
    assert.equal(typeof Class.prototype.drop, "function");
    assert.equal(typeof Class.prototype[Symbol.dispose ?? Symbol.for("Symbol.dispose")], "function");
  }
});

test("a dropped handle refuses what is asked of it", () => {
  const handle = native.sourceNew();
  native.drop(handle);
  assert.throws(() => native.sourceSetAddress(handle, "q"), (error) => {
    assert.ok(error instanceof amqp.AmqpError);
    assert.equal(error.kind, "HandleClosed");
    assert.equal(error.code, "WEIDA_AMQP_ECLOSED");
    return true;
  });
  native.drop(handle); // twice is not an error
});

test("a handle of another kind is refused", () => {
  const source = native.sourceNew();
  try {
    assert.throws(() => native.targetSetAddress(source, "q"), TypeError);
  } finally {
    native.drop(source);
  }
});
