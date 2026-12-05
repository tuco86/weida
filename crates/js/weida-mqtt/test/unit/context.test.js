// The context, and what every surface refuses before it starts anything.
// The Python package's tests/unit/test_surfaces.py, for the half that has a
// JavaScript counterpart (docs/libraries/mqtt-js.md section 2: there is one
// surface, and it is asynchronous).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as mqtt from "../../lib/index.js";

const AsyncFunction = (async () => {}).constructor;

test("every method that waits is asynchronous and the getters are not", () => {
  for (const name of ["publish", "subscribe", "unsubscribe", "disconnect", "ping", "reauthenticate"]) {
    assert.ok(mqtt.Client.prototype[name] instanceof AsyncFunction, name);
  }
  for (const name of ["connect", "connectSession"]) {
    assert.ok(mqtt.Context.prototype[name] instanceof AsyncFunction, name);
  }
  for (const name of ["recv", "nextEvent"]) {
    assert.ok(mqtt.Events.prototype[name] instanceof AsyncFunction, name);
  }
  assert.equal(typeof mqtt.Events.prototype[Symbol.asyncIterator], "function");
});

test("the handle classes have no public constructor", () => {
  for (const Class of [mqtt.Client, mqtt.Events, mqtt.Delivery, mqtt.AuthRequest]) {
    assert.throws(() => new Class(), TypeError, Class.name);
  }
});

test("the ambient reactor is absent", () => {
  // libweida_mqtt owns its reactor and has no constructor that joins an
  // ambient one, so this throws rather than quietly starting another.
  assert.throws(
    () => mqtt.Context.current(),
    (error) => error.kind === "Runtime" && error.code === "WEIDA_MQTT_ERUNTIME" && error.message !== "",
  );
});

test("a context owns a reactor and shares it", async () => {
  const first = new mqtt.Context({ workerThreads: 1 });
  const second = mqtt.Context.sharing(first);
  assert.ok(second instanceof mqtt.Context);
  assert.ok(mqtt.Context.owned(1) instanceof mqtt.Context);
  // One reactor under two names: dropping either drops it.
  second.drop();
  await assert.rejects(first.connect("127.0.0.1:1883"), { kind: "Closed" });
});

test("the worker threads are at least one", () => {
  assert.throws(() => new mqtt.Context({ workerThreads: 0 }), RangeError);
  assert.throws(() => new mqtt.Context({ workerThreads: 1.5 }), TypeError);
  assert.throws(() => new mqtt.Context({ threads: 1 }), TypeError);
});

test("a connect refuses what it cannot send before it starts", async () => {
  const context = new mqtt.Context({ workerThreads: 1 });
  await assert.rejects(context.connect("127.0.0.1:1883", "not options"), TypeError);
  await assert.rejects(context.connectSession("127.0.0.1:1883", "not a session"), TypeError);
  await assert.rejects(
    context.connect("127.0.0.1:1883", null, { authenticator: "not a function" }),
    TypeError,
  );
  await assert.rejects(context.connect(42), TypeError);
  const aborted = AbortSignal.abort(new Error("stop"));
  await assert.rejects(context.connect("127.0.0.1:1883", null, { signal: aborted }), /stop/);
  context.drop();
});

test("a dropped context refuses a connect with Closed", async () => {
  const context = new mqtt.Context({ workerThreads: 1 });
  context.drop();
  await assert.rejects(context.connect("127.0.0.1:1883"), { kind: "Closed" });
});

test("a completion is one of four kinds and says whether it was accepted", () => {
  const complete = new mqtt.Completion("complete", 0);
  assert.equal(complete.accepted, true);
  assert.equal(complete.isError, false);
  const refused = new mqtt.Completion("refused", 0x87);
  assert.equal(refused.accepted, false);
  assert.equal(refused.isError, true);
  assert.equal(new mqtt.Completion("acknowledged", 0x10).isError, false, "no matching subscribers");
  assert.equal(new mqtt.Completion("sent").reasonCode, null);
  assert.throws(() => new mqtt.Completion("published"), RangeError);
});

test("the constants are the header's", () => {
  assert.equal(mqtt.NORMAL_DISCONNECTION, 0x00);
  assert.equal(mqtt.DISCONNECT_WITH_WILL_MESSAGE, 0x04);
  assert.equal(mqtt.DEFAULT_RECEIVE_MAXIMUM, 65535);
  assert.equal(mqtt.DEFAULT_TOPIC_ALIAS_MAXIMUM, 0);
  assert.equal(mqtt.MAX_TOPIC_BYTES, 65535);
  assert.equal(mqtt.SHARE_PREFIX, "$share/");
  assert.ok(Object.isFrozen(mqtt.CONSTANTS));
  assert.equal(mqtt.CONSTANTS.WEIDA_MQTT_PUBACK_NO_MATCHING_SUBSCRIBERS, 0x10);
});
