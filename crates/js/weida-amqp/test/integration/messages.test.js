// What a send puts on the wire and what a delivery makes of what arrives,
// against the scripted peer: the sections of a message written by this
// package and read by the library's decoder, and the sections a peer wrote
// by hand read by this package (the Python package's
// tests/integration/test_messages.py).
import assert from "node:assert/strict";
import { after } from "node:test";

import * as amqp from "../../lib/index.js";
import * as peer from "./peer.js";
import { scenario, within } from "../../../shared/testing/waits.js";

after(peer.closeAll);

const bytes = (s) => new TextEncoder().encode(s);
const text = (b) => new TextDecoder().decode(b);

async function attachedSender(server, options = {}) {
  const connection = await within("the connection", amqp.connect("127.0.0.1", server.port, { containerId: "test" }));
  const session = await connection.begin();
  return { connection, sender: await session.attach("orders", "sender", "/queues/orders", options) };
}

/** A peer that grants two credits, hands over the first transfer's payload
 * and accepts it. */
function aReceiverThatHandsOverTheTransfer(received) {
  return peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(false);
    p.grantCredit(2);
    received.push(await p.readTransfer());
    p.settle(peer.ACCEPTED);
    await p.expectClose();
  });
}

scenario("every field of a send reaches the wire", async () => {
  const received = [];
  const server = await aReceiverThatHandsOverTheTransfer(received);
  const { connection, sender } = await attachedSender(server);
  const outcome = await within(
    "the outcome",
    sender.send(bytes("payload"), {
      durable: true,
      priority: 6,
      subject: "order",
      messageId: "m-1",
      correlationId: 5,
      replyTo: "/queues/replies",
      to: "/queues/orders",
      contentType: "application/octet-stream",
      groupId: "g",
      groupSequence: 1,
      applicationProperties: { tenant: "a", retries: 2 },
      messageAnnotations: { "x-opt-route": "eu" },
    }),
  );
  assert.equal(outcome.name, "accepted");
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
  const read = amqp.decodeMessage(received[0]);
  assert.equal(text(read.body), "payload");
  assert.equal(read.header.durable, true);
  assert.equal(read.header.priority, 6);
  assert.equal(read.properties.subject, "order");
  assert.equal(read.properties.messageId, "m-1");
  assert.equal(read.properties.correlationId, 5);
  assert.equal(read.properties.replyTo, "/queues/replies");
  assert.equal(read.properties.to, "/queues/orders");
  assert.equal(read.properties.groupId, "g");
  assert.equal(read.properties.groupSequence, 1);
  assert.deepEqual(read.applicationProperties, { tenant: "a", retries: 2 });
  assert.deepEqual(read.messageAnnotations, { "x-opt-route": "eu" });
});

scenario("a message built once is sent as it is", async () => {
  const received = [];
  const server = await aReceiverThatHandsOverTheTransfer(received);
  const { connection, sender } = await attachedSender(server);
  const message = new amqp.Message("text", { text: true, subject: "s" });
  assert.equal((await within("the outcome", sender.send(message))).name, "accepted");
  await connection.close();
  server.close();
  const read = amqp.decodeMessage(received[0]);
  assert.equal(read.body, "text");
  assert.equal(read.properties.subject, "s");
  assert.deepEqual(received[0], Buffer.from(message.encode()), "the octets the message encodes to");
});

scenario("a message and its fields are not both given", async () => {
  const server = await aReceiverThatHandsOverTheTransfer([]);
  const { connection, sender } = await attachedSender(server);
  await assert.rejects(sender.send(new amqp.Message(bytes("x")), { subject: "late" }), TypeError);
  await assert.rejects(sender.send("a str"), { name: "TypeError", message: /text: true/ });
  // The refused sends left the link as it was.
  assert.equal((await within("the outcome", sender.send(bytes("fine")))).name, "accepted");
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("send nowait returns the delivery and settled waits for its outcome", async () => {
  const server = await aReceiverThatHandsOverTheTransfer([]);
  const { connection, sender } = await attachedSender(server);
  const { deliveryId, deliveryTag, frames } = await sender.sendNowait(bytes("x"));
  assert.equal(deliveryId, 0);
  assert.ok(deliveryTag instanceof Uint8Array);
  assert.equal(frames, 1);
  const outcome = await within("the outcome", sender.settled(deliveryId));
  assert.equal(outcome.name, "accepted");
  assert.deepEqual(await sender.unsettled(), []);
  // A delivery this end no longer holds has no outcome to wait for.
  await assert.rejects(sender.settled(deliveryId), { kind: "Configuration" });
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("an encoded message is sent as its octets", async () => {
  const received = [];
  const server = await aReceiverThatHandsOverTheTransfer(received);
  const { connection, sender } = await attachedSender(server);
  const octets = new amqp.Message(bytes("forwarded"), { subject: "as it was" }).encode();
  assert.equal((await within("the outcome", sender.sendPayload(octets))).name, "accepted");
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
  assert.deepEqual(received[0], Buffer.from(octets));
});

scenario("a sender in settled mode has no outcome to wait for", async () => {
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(false);
    p.grantCredit(1);
    await p.readTransfer();
    await p.expectClose();
  });
  // The scripted peer answers "mixed", under which a sender may settle on
  // send; asking for "settled" is what makes this send settle as it goes.
  const { connection, sender } = await attachedSender(server, { sndSettleMode: "settled" });
  assert.equal(await within("the send", sender.send(bytes("fire and forget"))), null);
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});

const headerSection = (durable) => peer.described(0x70, [peer.encodeBool(durable)]);

const propertiesSection = (messageId, subject) =>
  peer.described(0x73, [peer.encodeString(messageId), peer.NULL, peer.NULL, peer.encodeString(subject)]);

function applicationPropertiesSection() {
  const entries = Buffer.concat([
    peer.encodeString("tenant"),
    peer.encodeString("a"),
    peer.encodeString("retries"),
    peer.encodeUint(3),
  ]);
  return Buffer.concat([Buffer.from([0x00, 0x53, 0x74, 0xc1, entries.length + 1, 4]), entries]);
}

function annotationsSection(code, symbol, value) {
  const entries = Buffer.concat([peer.encodeSymbol(symbol), peer.encodeString(value)]);
  return Buffer.concat([Buffer.from([0x00, 0x53, code, 0xc1, entries.length + 1, 2]), entries]);
}

scenario("the sections a peer wrote are read once and kept", async () => {
  const bare = Buffer.concat([
    propertiesSection("id-7", "greeting"),
    applicationPropertiesSection(),
    peer.dataSection(Buffer.from("first ")),
    peer.dataSection(Buffer.from("second")),
  ]);
  const payload = Buffer.concat([
    headerSection(true),
    annotationsSection(0x71, "x-opt-hop", "one"),
    annotationsSection(0x72, "x-opt-msg", "two"),
    bare,
  ]);
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(true);
    await p.expect(peer.FLOW);
    p.sendTransfer(payload, { settled: true });
    await p.expectClose();
  });
  const connection = await within("the connection", amqp.connect("127.0.0.1", server.port, { containerId: "test" }));
  const session = await connection.begin();
  const receiver = await session.attach("invoices", "receiver", "/queues/invoices");
  await receiver.grantCredit(1);
  const delivery = await within("a delivery", receiver.nextDelivery());
  assert.deepEqual(delivery.payload, new Uint8Array(payload));
  assert.equal(text(delivery.body()), "first second", "data sections are joined");
  assert.equal(delivery.header().durable, true);
  assert.deepEqual(delivery.properties(), { messageId: "id-7", subject: "greeting" });
  assert.deepEqual(delivery.applicationProperties(), { tenant: "a", retries: 3 });
  assert.deepEqual(delivery.deliveryAnnotations(), { "x-opt-hop": "one" });
  assert.deepEqual(delivery.messageAnnotations(), { "x-opt-msg": "two" });
  assert.equal(delivery.footer(), null);
  for (const method of ["body", "header", "properties", "applicationProperties", "messageAnnotations"]) {
    assert.equal(delivery[method](), delivery[method](), method);
  }
  // The bare message starts at the properties section.
  assert.deepEqual(Buffer.from(delivery.bareMessage()), bare, "what a signature covers");
  assert.deepEqual(Buffer.from(delivery.deliveryTag), Buffer.from("t-0"));
  assert.equal(delivery.settled, true);
  assert.equal(delivery.messageFormat, 0);
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("a message that does not decode is a decode failure and stays settleable", async () => {
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(true);
    await p.expect(peer.FLOW);
    p.sendTransfer(Buffer.from([0x00, 0x53, 0x75, 0xa0, 0xff])); // a data section cut short
    await p.expect(peer.DISPOSITION);
    await p.expectClose();
  });
  const connection = await within("the connection", amqp.connect("127.0.0.1", server.port, { containerId: "test" }));
  const session = await connection.begin();
  const receiver = await session.attach("invoices", "receiver", "/queues/invoices");
  await receiver.grantCredit(1);
  const delivery = await within("a delivery", receiver.nextDelivery());
  assert.throws(() => delivery.body(), { kind: "Decode" });
  assert.throws(() => delivery.properties(), { kind: "Decode" });
  await receiver.accept(delivery.deliveryId);
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("the connection reports what the peer opened with", async () => {
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.expectClose();
  });
  const connection = await within("the connection", amqp.connect("127.0.0.1", server.port, { containerId: "test" }));
  const remote = connection.remote();
  assert.equal(remote.containerId, "scripted-peer");
  assert.equal(remote.maxFrameSize, 65536);
  assert.equal(remote.channelMax, 15);
  assert.equal(remote.idleTimeOutMs, null);
  assert.ok(Object.isFrozen(remote));
  assert.equal(connection.state(), "open");
  assert.equal(connection.isUsable(), true);
  await connection.close();
  assert.equal(await within("the end", connection.closed()), "closed");
  assert.equal(connection.state(), "closed");
  assert.equal(connection.isUsable(), false);
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("the connection reads back the options it was made with", async () => {
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.expectClose();
  });
  const connection = await within(
    "the connection",
    amqp.connect("127.0.0.1", server.port, {
      hostname: "broker.example",
      maxFrameSize: 4096,
      channelMax: 7,
      idleTimeOutMs: 30_000,
      offeredCapabilities: ["a"],
      desiredCapabilities: ["b"],
      handshakeTimeoutMs: 5000,
      closeBudgetMs: 2000,
      writeTimeoutMs: 3000,
      maxResolvedAddresses: 2,
    }),
  );
  const options = connection.options();
  assert.equal(options.containerId, "weida-amqp-js", "this package's default");
  assert.equal(options.hostname, "broker.example");
  assert.equal(options.maxFrameSize, 4096);
  assert.equal(options.channelMax, 7);
  assert.equal(options.idleTimeOutMs, 30_000);
  assert.deepEqual(options.offeredCapabilities, ["a"]);
  assert.deepEqual(options.desiredCapabilities, ["b"]);
  assert.equal(options.handshakeTimeoutMs, 5000);
  assert.equal(options.closeBudgetMs, 2000);
  assert.equal(options.writeTimeoutMs, 3000);
  assert.equal(options.maxResolvedAddresses, 2);
  assert.equal(options.tlsMode, null);
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});
