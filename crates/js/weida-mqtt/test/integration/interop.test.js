// The round trip from JavaScript, through a real broker, and back: this
// client on both sides of rumqttd 0.20.0. The Python package's
// tests/integration/test_interop.py, with the cases of test_sync.py,
// test_proactor.py and test_hardening.py that have a JavaScript meaning
// (docs/libraries/mqtt-js.md section 8). Skips with the command that starts
// a broker where none answers (broker.js).
import assert from "node:assert/strict";

import * as mqtt from "../../lib/index.js";
import { BROKER, clientId, needsBroker } from "./broker.js";
import { scenario } from "../../../shared/testing/waits.js";

const bytes = (s) => new TextEncoder().encode(s);
const text = (b) => new TextDecoder().decode(b);

function connected(context, id, options = {}) {
  return context.connect(BROKER, new mqtt.ConnectOptions({ clientId: id, keepAliveMs: 30_000, ...options }));
}

/** Whether `promise` settles within `ms`: a negative window, nothing
 * arriving in it. */
async function nothingWithin(events, ms) {
  await assert.rejects(events.recv({ signal: AbortSignal.timeout(ms) }), { name: "TimeoutError" });
}

scenario("a qos 2 publish is awaited to its pubcomp", needsBroker, async () => {
  // `kind === "complete"` means the PUBCOMP arrived, the fourth packet of
  // the four-packet handshake. A binding that resolved on the write would
  // say "sent", one that resolved on the PUBREC "acknowledged", so the
  // string is what separates the three.
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const { client } = await connected(context, id);

  const done = await client.publish(new mqtt.Message(`w3js/${id}/two`, bytes("exactly once"), { qos: 2 }));
  assert.equal(done.kind, "complete");
  assert.equal(done.accepted, true);
  // The PUBCOMP's own reason code: 0x00 on success, 0x92 where the server
  // had already released the identifier.
  assert.ok([0x00, 0x92].includes(done.reasonCode), String(done.reasonCode));
  assert.ok(done instanceof mqtt.Completion);

  // The three levels side by side, so the three completions are
  // distinguishable rather than asserted one at a time.
  const zero = await client.publish(new mqtt.Message(`w3js/${id}/zero`, bytes("at most once")));
  assert.equal(zero.kind, "sent");
  assert.equal(zero.reasonCode, null, "QoS 0 has no acknowledgement at all");
  const one = await client.publish(new mqtt.Message(`w3js/${id}/one`, bytes("at least once"), { qos: 1 }));
  assert.equal(one.kind, "acknowledged");
  assert.notEqual(one.reasonCode, null);

  await client.disconnect();
  context.drop();
});

scenario("the whole round trip from javascript", needsBroker, async () => {
  // Subscribe, publish, receive: this client on both sides of the broker,
  // every PUBLISH property read back off the delivery.
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const topic = `w3js/${id}/room/12`;
  const { client: subscriber, events } = await connected(context, `${id}-sub`);
  const granted = await subscriber.subscribe([new mqtt.Subscription(`w3js/${id}/room/+`, { qos: 2 })]);
  assert.deepEqual(granted, [2], "one code per filter, and 2 was granted");

  const { client: publisher } = await connected(context, `${id}-pub`);
  await publisher.publish(
    new mqtt.Message(topic, bytes("21.5"), {
      qos: 1,
      contentType: "text/plain",
      responseTopic: `w3js/${id}/ack`,
      correlationData: bytes("req-7"),
      userProperties: [["unit", "celsius"]],
    }),
  );

  const delivery = await events.recv();
  assert.ok(delivery instanceof mqtt.Delivery);
  assert.equal(delivery.topic, topic);
  assert.equal(text(delivery.payload), "21.5");
  assert.ok([1, 2].includes(delivery.qos), "delivered at or below the publish's QoS");
  assert.equal(delivery.retain, false, "a live delivery, not one from the cache");
  assert.equal(delivery.origin(), "live");
  assert.notEqual(delivery.packetId, null, "QoS > 0 carries an identifier");
  const { properties } = delivery;
  assert.equal(properties.contentType, "text/plain");
  assert.equal(properties.responseTopic, `w3js/${id}/ack`);
  assert.equal(text(properties.correlationData), "req-7");
  assert.deepEqual(properties.userProperties, [["unit", "celsius"]]);
  assert.equal(properties.truncated, false);

  await publisher.disconnect();
  await subscriber.disconnect();
  context.drop();
});

scenario("empty bytes arrive as empty bytes and not as none", needsBroker, async () => {
  // R7: an empty value is a non-NULL pointer with length 0, none is NULL;
  // an empty Uint8Array is an empty value all the way to the subscriber.
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const { client, events } = await connected(context, id);
  await client.subscribe([new mqtt.Subscription(`w3js/${id}/empty`, { qos: 1 })]);
  await client.publish(
    new mqtt.Message(`w3js/${id}/empty`, new Uint8Array(0), { qos: 1, correlationData: new Uint8Array(0) }),
  );
  const delivery = await events.recv();
  assert.equal(delivery.payload.length, 0);
  assert.deepEqual(delivery.properties.correlationData, new Uint8Array(0));
  await client.disconnect();
  context.drop();
});

scenario("the async iterator yields deliveries", needsBroker, async () => {
  // `for await (const delivery of events)`, the shape a consumer writes;
  // leaving the loop leaves the stream usable.
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const prefix = `w3js/${id}/stream`;
  const { client: subscriber, events } = await connected(context, `${id}-stream-sub`);
  await subscriber.subscribe([new mqtt.Subscription(`${prefix}/+`, { qos: 1 })]);
  const { client: publisher } = await connected(context, `${id}-stream-pub`);
  for (const index of [0, 1, 2, 3]) {
    await publisher.publish(new mqtt.Message(`${prefix}/${index}`, bytes(String(index)), { qos: 1 }));
  }

  const seen = [];
  for await (const delivery of events) {
    seen.push([delivery.topic, text(delivery.payload)]);
    if (seen.length === 3) {
      break;
    }
  }
  seen.push([(await events.recv()).topic, "after the loop"]);
  assert.deepEqual(seen.map(([topic]) => topic).sort(), [0, 1, 2, 3].map((i) => `${prefix}/${i}`));

  await publisher.disconnect();
  await subscriber.disconnect();
  context.drop();
});

scenario("a subscription identifier names the filter that matched", needsBroker, async () => {
  // The identifier comes back on every delivery it caused ([MQTT-3.3.4-4]),
  // which is how a client with several filters tells which one selected a
  // message.
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const prefix = `w3js/${id}/ident`;
  const { client: subscriber, events } = await connected(context, `${id}-ident-sub`);
  await subscriber.subscribe([new mqtt.Subscription(`${prefix}/+`, { qos: 1 })], { subscriptionId: 42 });
  const { client: publisher } = await connected(context, `${id}-ident-pub`);
  await publisher.publish(new mqtt.Message(`${prefix}/one`, bytes("x"), { qos: 1 }));

  const delivery = await events.recv();
  // rumqttd 0.20.0 does report it; a broker declaring `Subscription
  // Identifiers Available` 0 would not, and the fallback below is what a
  // client uses then: MQTT's matcher over its own filters.
  assert.deepEqual(delivery.subscriptionIds, [42]);
  assert.ok(mqtt.matches(`${prefix}/+`, delivery.topic));
  // The client's mirror knows the identifier too.
  const [mirrored] = subscriber.subscriptions;
  assert.equal(mirrored.filter, `${prefix}/+`);
  assert.equal(mirrored.subscriptionId, 42);

  await publisher.disconnect();
  await subscriber.disconnect();
  context.drop();
});

scenario("a retained value is stored and then deleted", needsBroker, async () => {
  // The three states of a retained topic, and the delete that is itself
  // not stored ([MQTT-3.3.1-6]).
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const topic = `w3js/${id}/state`;
  const { client: publisher } = await connected(context, `${id}-ret-pub`);
  await publisher.publish(new mqtt.Message(topic, bytes("on"), { qos: 1, retain: true }));

  // A subscriber arriving afterwards gets it from the cache, with RETAIN 1
  // ([MQTT-3.3.1-8]).
  const { client: late, events: lateEvents } = await connected(context, `${id}-ret-late`);
  await late.subscribe([new mqtt.Subscription(topic, { qos: 1 })]);
  const cached = await lateEvents.recv();
  assert.equal(text(cached.payload), "on");
  assert.equal(cached.retain, true);
  assert.equal(cached.origin(), "retained", "RETAIN 1 under Retain As Published 0 is the cache");
  assert.equal(cached.origin(true), "unknowable");

  // The delete is a message: the live subscriber sees an empty payload.
  await publisher.publish(mqtt.Message.deleteRetained(topic, { qos: 1 }));
  const deleted = await lateEvents.recv();
  assert.equal(deleted.payload.length, 0);

  // And a subscriber arriving after it receives nothing.
  const { client: after, events: afterEvents } = await connected(context, `${id}-ret-after`);
  await after.subscribe([new mqtt.Subscription(topic, { qos: 1 })]);
  await nothingWithin(afterEvents, 700);

  for (const handle of [publisher, late, after]) {
    await handle.disconnect();
  }
  context.drop();
});

scenario("the session of a plain connect resumes", needsBroker, async () => {
  // A connection made with `connect` runs on a session of its own, and
  // `client.session` hands it out (C weida_mqtt_client_session): given to
  // `connectSession`, the reconnect is a resumption.
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const options = new mqtt.ConnectOptions({
    clientId: id,
    cleanStart: false,
    keepAliveMs: 30_000,
    sessionExpiryMs: 300_000,
  });
  const { client: first } = await context.connect(BROKER, options);
  await first.subscribe([new mqtt.Subscription(`w3js/${id}/own/+`, { qos: 1 })]);
  const { session } = first;
  assert.equal(session.subscriptions.length, 1, "the mirror is the connection's");
  await first.disconnect();
  const { client: second } = await context.connectSession(BROKER, session, options);
  assert.equal(second.sessionPresent, true);
  assert.equal(second.resumption, "resumed");
  await second.disconnect({ sessionExpiryMs: 0 });
  context.drop();
});

scenario("a session survives a reconnect", needsBroker, async () => {
  // Session is what makes a reconnect a resumption: the session is the
  // caller's object and outlives every connection made on it.
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const options = new mqtt.ConnectOptions({
    clientId: id,
    cleanStart: false,
    keepAliveMs: 30_000,
    sessionExpiryMs: 300_000,
  });
  const session = new mqtt.Session(id, options);
  assert.equal(session.clientId, id);
  assert.equal(session.inFlight, 0);

  const { client: first } = await context.connectSession(BROKER, session, options);
  assert.equal(first.sessionPresent, false, "a Client Identifier no run has used");
  assert.equal(first.resumption, "fresh");
  await first.subscribe([new mqtt.Subscription(`w3js/${id}/resume/+`, { qos: 1 })]);
  // The mirror of what the server holds, keyed by filter.
  assert.equal(session.subscriptions.length, 1);
  assert.deepEqual(session.matching(`w3js/${id}/resume/a`), [`w3js/${id}/resume/+`]);
  await first.disconnect();

  const { client: second } = await context.connectSession(BROKER, session, options);
  assert.equal(second.sessionPresent, true, "the broker kept it across the reconnect");
  assert.equal(second.resumption, "resumed");
  // The session the connection runs on is reachable from the client.
  assert.equal(second.session, session);
  await second.disconnect({ sessionExpiryMs: 0 });
  context.drop();
});

scenario("the send quota is the server's receive maximum", needsBroker, async () => {
  // Two different numbers that one shared field would collapse: the
  // server's `Receive Maximum` bounds this client's publishes, and this
  // client's own bounds what the server may send it.
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const options = new mqtt.ConnectOptions({ clientId: id, cleanStart: false, keepAliveMs: 30_000, receiveMaximum: 7 });
  const session = new mqtt.Session(id, options);
  const { client } = await context.connectSession(BROKER, session, options);
  // `maxInflight`'s default: the library holds the quota to its own ceiling
  // whatever the server declares (65,535 when it declares nothing).
  const ceiling = 1024;
  assert.equal(session.receiveMaximum, 7, "this client's own declaration");
  assert.equal(session.sendQuota, Math.min(client.server.receiveMaximum, ceiling));
  await client.disconnect({ sessionExpiryMs: 0 });
  context.drop();
});

scenario("the connack reaches javascript", needsBroker, async () => {
  // What the server declared, with section 11's defaults applied to what
  // it left out, which is what makes an absent property safe to read.
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const { client } = await connected(context, id);
  const { server } = client;
  assert.ok([0, 1, 2].includes(server.maximumQos));
  assert.equal(typeof server.retainAvailable, "boolean");
  assert.ok(server.receiveMaximum >= 1);
  assert.ok(server.topicAliasMaximum >= 0);
  assert.equal(Object.keys(server).length, 15);
  assert.ok(Object.isFrozen(server));
  assert.equal(client.clientId, id);
  // The keep-alive in force: ours, or the server's where it sent one.
  assert.ok([30_000, server.serverKeepAliveMs].includes(client.keepAliveMs));
  assert.equal(client.isEncrypted, false);
  // The connection's own session, the same object on every read.
  assert.equal(client.session.clientId, id);
  assert.equal(client.session, client.session);
  // No Response Information was asked for, so there is no namespace to
  // answer on, and null is the answer rather than an invented topic.
  assert.equal(client.responseInformation, null);
  assert.equal(client.responseTopic("x"), null);
  await client.ping();
  await client.disconnect();
  context.drop();
});

scenario("a refusal carries the code the server would have sent", needsBroker, async () => {
  // A declared capability refused locally, with the reason code on the
  // error, which is the whole reason the kinds exist.
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const { client } = await connected(context, id);

  // A filter the grammar forbids: refused before the wire, and the kind
  // names which rule.
  await assert.rejects(client.subscribe([new mqtt.Subscription("a/#/b", { qos: 1 })]), (error) => {
    assert.equal(error.kind, "InvalidTopic");
    assert.equal(error.reasonCode, null, "the grammar has no code");
    assert.match(error.message, /#/);
    return true;
  });
  // A Subscription Identifier of 0 is a Protocol Error ([MQTT-3.8.3-4]).
  await assert.rejects(client.subscribe([new mqtt.Subscription("a/b", { qos: 1 })], { subscriptionId: 0 }), (error) => {
    assert.ok(error instanceof mqtt.MqttError);
    assert.ok(error.message);
    return true;
  });
  // An empty SUBSCRIBE ([MQTT-3.8.3-2]).
  await assert.rejects(client.subscribe([]), mqtt.MqttError);

  await client.disconnect();
  context.drop();
});

scenario("an unsubscribe length mismatch is reported and not guessed", needsBroker, async () => {
  // A measured disagreement: [MQTT-3.11.3-1] requires one UNSUBACK reason
  // code per Topic Filter, in order, and rumqttd 0.20.0 answers a
  // two-filter UNSUBSCRIBE with one. Position is the only thing binding a
  // code to a filter, so a count that disagrees is unreadable, and this
  // client rejects with AcknowledgementLengthMismatch rather than zipping
  // short. One filter at a time is what interoperates, and the second half
  // shows it.
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const { client } = await connected(context, id);
  const first = `w3js/${id}/a`;
  const second = `w3js/${id}/b`;
  await client.subscribe([new mqtt.Subscription(first, { qos: 1 }), new mqtt.Subscription(second, { qos: 1 })]);
  await assert.rejects(client.unsubscribe([first, second]), (error) => {
    assert.equal(error.kind, "AcknowledgementLengthMismatch");
    assert.match(error.message, /1 reason codes for 2 filters/);
    return true;
  });
  const third = `w3js/${id}/c`;
  await client.subscribe([new mqtt.Subscription(third, { qos: 1 })]);
  const codes = await client.unsubscribe([third]);
  assert.equal(codes.length, 1);
  assert.ok(codes[0] < 0x80, `0x${codes[0].toString(16)} should not be a failure`);
  await client.disconnect();
  context.drop();
});

scenario("a use after disconnect is not connected", needsBroker, async () => {
  // The kind a caller branches on when the connection is gone, and the
  // orderly end of the stream.
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const { client, events } = await connected(context, id);
  await client.disconnect();
  await assert.rejects(client.publish(new mqtt.Message("a/b", bytes("x"), { qos: 1 })), (error) => {
    assert.equal(error.kind, "NotConnected");
    assert.equal(error.reasonCode, null);
    return true;
  });
  assert.equal(await events.recv(), null, "the stream ends in order");
  assert.equal(await events.recv(), null);
  context.drop();
});

scenario("next event reports the end as an error", needsBroker, async () => {
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const { client, events } = await connected(context, id);
  await client.subscribe([new mqtt.Subscription(`w3js/${id}/e`, { qos: 1 })]);
  await client.publish(new mqtt.Message(`w3js/${id}/e`, bytes("x"), { qos: 1 }));
  const event = await events.nextEvent();
  assert.equal(event.kind, "delivered");
  assert.equal(text(event.delivery.payload), "x");
  await client.disconnect();
  await assert.rejects(events.nextEvent(), { kind: "NotConnected" });
  assert.equal(await events.nextEvent(), null);
  context.drop();
});

scenario("an aborted publish leaves the client usable", needsBroker, async () => {
  // Aborting a publish drops its operation underneath. The caller stops
  // waiting; the exchange, which is session state, survives to be
  // retransmitted on the next connection, or is withdrawn when it was not
  // on the wire yet. What this asserts is the half the package owes: the
  // client is still usable afterwards.
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const { client } = await connected(context, id);
  const controller = new AbortController();
  const pending = client.publish(new mqtt.Message(`w3js/${id}/cancel`, bytes("x"), { qos: 2 }), {
    signal: controller.signal,
  });
  controller.abort(new Error("stop waiting"));
  await assert.rejects(pending, /stop waiting/);
  const done = await client.publish(new mqtt.Message(`w3js/${id}/after`, bytes("y"), { qos: 1 }));
  assert.equal(done.kind, "acknowledged");
  await client.disconnect();
  context.drop();
});

scenario("an aborted receive gives the delivery back", needsBroker, async () => {
  // A receive aborted while the delivery is on its way loses nothing: the
  // take stays in flight in the library and the next receive gets it.
  const id = clientId();
  const topic = `w3js/restore/${id}`;
  const context = new mqtt.Context();
  const { client, events } = await context.connect(BROKER, new mqtt.ConnectOptions({ clientId: `${id}-sub` }));
  await client.subscribe([new mqtt.Subscription(topic, { qos: 1 })]);
  const controller = new AbortController();
  const waiting = events.recv({ signal: controller.signal });
  const { client: publisher } = await context.connect(BROKER, new mqtt.ConnectOptions({ clientId: `${id}-pub` }));
  await publisher.publish(new mqtt.Message(topic, bytes("kept-for-the-next-receive")));
  await publisher.disconnect();
  controller.abort(new Error("aborted"));
  const raced = await waiting.then(
    (delivery) => delivery,
    () => null,
  );
  const delivery = raced ?? (await events.recv());
  assert.equal(text(delivery.payload), "kept-for-the-next-receive");
  await client.disconnect();
  context.drop();
});

scenario("a receive that times out loses nothing", needsBroker, async () => {
  // The deadline is the caller's (AbortSignal.timeout), and its expiry
  // leaves the connection alone: the message published afterwards arrives.
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const topic = `w3js/${id}/late`;
  const { client, events } = await connected(context, id);
  await client.subscribe([new mqtt.Subscription(topic, { qos: 1 })]);
  for (let i = 0; i < 3; i++) {
    await nothingWithin(events, 150);
  }
  await client.publish(new mqtt.Message(topic, bytes("after the timeouts"), { qos: 1 }));
  assert.equal(text((await events.recv()).payload), "after the timeouts");
  await client.disconnect();
  context.drop();
});

scenario("one task publishes while another consumes", needsBroker, async () => {
  // The program shape an MQTT client has: a consumer awaiting deliveries
  // while publishes run on the same thread.
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 2 });
  const topic = `w3js/${id}/pair`;
  const { client: subscriber, events } = await connected(context, `${id}-pair-sub`);
  await subscriber.subscribe([new mqtt.Subscription(topic, { qos: 1 })]);
  const consumed = (async () => {
    const received = [];
    for await (const delivery of events) {
      received.push(text(delivery.payload));
      if (received.length === 3) {
        return received;
      }
    }
    return received;
  })();
  const { client: publisher } = await connected(context, `${id}-pair-pub`);
  await Promise.all(
    ["0", "1", "2"].map((payload) => publisher.publish(new mqtt.Message(topic, bytes(payload), { qos: 1 }))),
  );
  assert.deepEqual((await consumed).sort(), ["0", "1", "2"]);
  await publisher.disconnect();
  await subscriber.disconnect();
  context.drop();
});

scenario("dropping a client ends its pending waits with Closed", needsBroker, async () => {
  const id = clientId();
  const context = new mqtt.Context({ workerThreads: 1 });
  const { client, events } = await connected(context, id);
  const pending = events.recv();
  events.drop();
  await assert.rejects(pending, { kind: "Closed" });
  client.drop();
  await assert.rejects(client.ping(), { kind: "Closed" });
  context.drop();
});
