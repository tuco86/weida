// A publish that is never acknowledged, and arguments refused before
// anything starts. The scripted broker accepts one connection, answers the
// CONNECT with a CONNACK, and then reads and ignores everything: it never
// acknowledges a PUBLISH, which is the state a stalled publish is in. The
// Python package's tests/integration/test_hardening.py (its cancelled
// receive is in interop.test.js, against the broker).
import assert from "node:assert/strict";

import * as mqtt from "../../lib/index.js";
import * as peer from "./peer.js";
import { scenario } from "../../../shared/testing/waits.js";

async function scripted() {
  return peer.Server.start(async (connection) => {
    await connection.read();
    connection.send(peer.connack());
    await connection.drain();
  });
}

scenario("getters and disconnect do not wait for a stalled publish", async () => {
  const server = await scripted();
  const context = new mqtt.Context();
  const { client, events } = await context.connect(server.address, new mqtt.ConnectOptions({ clientId: "blocked-1" }));
  const stalled = client.publish(new mqtt.Message("t", peer.bytes("x"), { qos: 1 }));
  // The disconnect ends the publish, and which of the two reaches this
  // thread first is open: each op has its own descriptor. So the assertion
  // holds the publish from here; awaited only after the disconnect, a
  // rejection that came first had no handler, and node:test fails the
  // running test with an unhandled rejection.
  const ended = assert.rejects(stalled, mqtt.MqttError, "the disconnect ends the publish");
  // If a getter or the disconnect waited for the stalled publish this would
  // hang, and the CI job's budget is the guard.
  assert.equal(client.clientId, "blocked-1");
  assert.equal(client.sessionPresent, false);
  assert.equal(client.isEncrypted, false);
  assert.equal(client.session.clientId, "blocked-1");
  await client.disconnect();
  await ended;
  assert.equal(await events.recv(), null);
  server.close();
  context.drop();
});

scenario("bad durations are refused before anything starts", async () => {
  const server = await scripted();
  const context = new mqtt.Context();
  const { client } = await context.connect(server.address, new mqtt.ConnectOptions({ clientId: "seconds-1" }));
  await assert.rejects(client.disconnect({ sessionExpiryMs: Infinity }), RangeError);
  await assert.rejects(client.disconnect({ sessionExpiryMs: NaN }), RangeError);
  await assert.rejects(client.disconnect({ reasonCode: 0x05 }), (error) => {
    assert.ok(error instanceof RangeError);
    assert.match(error.message, /0x05 is not a DISCONNECT reason code/);
    return true;
  });
  await assert.rejects(client.publish("not a message"), TypeError);
  await assert.rejects(client.subscribe([{ filter: "a" }]), TypeError);
  await assert.rejects(client.unsubscribe("a/b"), TypeError);
  // Still connected: nothing was started.
  await client.disconnect();
  server.close();
  context.drop();
});
