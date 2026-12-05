// A session before any connection: what it holds, and that it is the
// caller's to drop. The Python package's tests/unit/test_session.py.
import assert from "node:assert/strict";
import { test } from "node:test";

import * as mqtt from "../../lib/index.js";

test("a fresh session is empty", () => {
  const session = new mqtt.Session("c");
  assert.equal(session.clientId, "c");
  assert.equal(session.inFlight, 0);
  assert.equal(session.awaitingPubrel, 0);
  assert.equal(session.isEmpty, true);
  assert.deepEqual(session.subscriptions, []);
  assert.deepEqual(session.matching("a/b"), []);
});

test("the limits come from the options", () => {
  const options = new mqtt.ConnectOptions({ clientId: "c", receiveMaximum: 7 });
  const session = new mqtt.Session("c", options);
  assert.equal(session.receiveMaximum, 7);
  assert.equal(session.sendQuota, 7, "until a CONNACK declares the server's own");
});

test("the defaults are the library's limits", () => {
  const session = new mqtt.Session("c");
  assert.ok(session.receiveMaximum > 0);
  assert.equal(session.sendQuota, session.receiveMaximum, "nothing is in flight");
});

test("a session can be cleared", () => {
  new mqtt.Session("c").clear();
});

test("a dropped session is refused with Closed", () => {
  const session = new mqtt.Session("c");
  session.drop();
  assert.throws(() => session.inFlight, { kind: "Closed", code: "WEIDA_MQTT_ECLOSED" });
  session.drop();
});

test("a session is disposable", () => {
  let held;
  {
    using session = new mqtt.Session("c");
    held = session;
    assert.equal(session.clientId, "c");
  }
  assert.throws(() => held.clientId, { kind: "Closed" });
});

test("the options are a ConnectOptions", () => {
  assert.throws(() => new mqtt.Session("c", { receiveMaximum: 7 }), TypeError);
  assert.throws(() => new mqtt.Session(42), TypeError);
});
