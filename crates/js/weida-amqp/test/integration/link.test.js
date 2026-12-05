// What an await means, and who grants credit, against the scripted peer of
// peer.js (the Python package's tests/integration/test_asyncio.py, with the
// cases of test_sync.py and test_proactor.py that have a JavaScript
// meaning, docs/libraries/amqp-js.md section 8). Each test asserts a claim
// rather than the plumbing:
//
// 1. `await send` resolves when the peer has said what happened, with the
//    outcome: not a boolean, not "the octets left".
// 2. Nothing arrives before `grantCredit`: link credit is the receiver's
//    instrument and this package never grants any by itself.
// 3. AMQP's error conditions are kinds of AmqpError, so a caller branches on
//    `error.kind === "LinkStolen"` instead of matching text.
import assert from "node:assert/strict";
import { after } from "node:test";

import * as amqp from "../../lib/index.js";
import * as peer from "./peer.js";
import { scenario, within } from "../../../shared/testing/waits.js";

after(peer.closeAll);

const bytes = (s) => new TextEncoder().encode(s);
const text = (b) => new TextDecoder().decode(b);

/** A connection to the scripted peer `server`. */
function connected(server, options = {}) {
  return within("the connection", amqp.connect("127.0.0.1", server.port, { containerId: "test", ...options }));
}

async function attached(server, role, name, address) {
  const connection = await connected(server);
  const session = await connection.begin();
  return { connection, session, link: await session.attach(name, role, address) };
}

/** A promise and the function that resolves it. */
function signal() {
  let set;
  const promise = new Promise((resolve) => {
    set = resolve;
  });
  return { promise, set };
}

scenario("await send returns the outcome the peer committed to", async () => {
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(false);
    p.grantCredit(1);
    const payload = await p.readTransfer();
    assert.ok(payload.includes(Buffer.from("an order")));
    p.settle(peer.ACCEPTED);
    await p.expectClose();
  });
  const { connection, link: sender } = await attached(server, "sender", "orders", "/queues/orders");
  const outcome = await within("the outcome of the send", sender.send(bytes("an order")));
  // The whole point: an outcome, not a boolean.
  assert.ok(outcome instanceof amqp.Outcome);
  assert.equal(outcome.name, "accepted");
  assert.equal(String(outcome), "accepted");
  assert.equal(outcome.mayBeRedelivered, false);
  assert.equal(outcome.incrementsDeliveryCount, false);
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("a rejection arrives as an outcome with its reason", async () => {
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(false);
    p.grantCredit(1);
    await p.readTransfer();
    p.settle(peer.described(peer.REJECTED, [peer.error("amqp:not-allowed", "no orders today")]));
    await p.expectClose();
  });
  const { connection, link: sender } = await attached(server, "sender", "orders", "/queues/orders");
  const outcome = await within("the outcome of the send", sender.send(bytes("bad")));
  assert.equal(outcome.name, "rejected");
  // What it proves: the message will not come back, and this attempt
  // counts against a redelivery limit.
  assert.equal(outcome.mayBeRedelivered, false);
  assert.equal(outcome.incrementsDeliveryCount, true);
  assert.deepEqual(outcome.error, { condition: "amqp:not-allowed", description: "no orders today" });
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("nothing arrives before credit is granted", async () => {
  let granted = false;
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(true);
    // The client's flow granting credit. Until it arrives this peer has no
    // permission to send anything at all.
    const flow = await p.expect(peer.FLOW);
    granted = true;
    assert.equal(flow[6], 5, "link-credit");
    p.sendTransfer(peer.dataSection(Buffer.from("an invoice")));
    await p.expectClose();
  });
  const { connection, link: receiver } = await attached(server, "receiver", "invoices", "/queues/invoices");
  const credit = await receiver.credit();
  assert.equal(credit.linkCredit, 0, "a fresh link carries no permission");
  assert.equal(credit.role, "receiver");
  assert.equal(granted, false, "and this package granted none by itself");

  await receiver.grantCredit(5);
  const delivery = await within("a delivery", receiver.nextDelivery());
  assert.ok(delivery instanceof amqp.Delivery);
  assert.equal(text(delivery.body()), "an invoice");
  assert.equal(delivery.deliveryId, 0);
  assert.equal(delivery.settled, false);
  assert.equal((await receiver.credit()).linkCredit, 4, "one message, one unit of credit");

  await receiver.accept(delivery.deliveryId);
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("the delivery stream is an async iterator", async () => {
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(true);
    await p.expect(peer.FLOW);
    for (let n = 0; n < 3; n++) {
      p.sendTransfer(peer.valueSection(`invoice-${n}`), { settled: true });
    }
    await p.expectClose();
  });
  const { connection, link: receiver } = await attached(server, "receiver", "invoices", "/queues/invoices");
  await receiver.grantCredit(3);
  const seen = [];
  for await (const delivery of receiver) {
    seen.push(delivery.body());
    // A settled delivery needs no answer: the sender has already forgotten
    // it.
    assert.equal(delivery.settled, true);
    if (seen.length === 3) {
      break;
    }
  }
  assert.deepEqual(seen, ["invoice-0", "invoice-1", "invoice-2"]);
  // Leaving the loop early leaves the link usable.
  assert.equal(await receiver.state(), "attached");
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("the answering attach is data and is readable", async () => {
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(false, "orders");
    await p.expectClose();
  });
  const connection = await connected(server);
  const session = await connection.begin();
  const sender = await session.attach("orders", "sender", "/queues/orders", { rcvSettleMode: "second" });
  const negotiated = await sender.negotiated();
  assert.ok(negotiated instanceof amqp.Negotiated);
  // The peer answered "first", so "second" is not in force however it was
  // asked for. A caller that did not look would believe it had a guarantee
  // it does not have.
  assert.equal(negotiated.rcvSettleMode, "first");
  assert.equal(negotiated.sndSettleMode, "mixed");
  assert.equal(negotiated.targetAddress, "q");
  assert.equal(negotiated.remoteTarget.address, "q");
  assert.equal((await sender.remoteSource()).address, "q");
  // The two handle spaces are independent, and the numbers differ.
  assert.equal(await sender.outputHandle(), 0);
  assert.equal(await sender.inputHandle(), 11);
  assert.equal(await sender.name(), "orders");
  assert.equal(await sender.role(), "sender");
  assert.equal(await sender.maySend(), false, "no credit yet");
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("the session windows are readable", async () => {
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin(1);
    await p.expectClose();
  });
  const connection = await connected(server);
  const session = await connection.begin();
  const windows = await session.windows();
  assert.ok(windows instanceof amqp.Windows);
  // One frame of room, which is what remoteIncomingWindow says. A sender
  // that stalls with credit in hand is diagnosed here.
  assert.equal(windows.remoteIncomingWindow, 1);
  assert.equal(windows.incomingWindow, 400);
  assert.equal(windows.seenRemoteBegin, true);
  assert.equal(await session.state(), "begun");
  assert.equal(await session.maySend(), true);
  assert.equal(await session.outgoingChannel(), 0);
  assert.equal(await session.incomingChannel(), 4);
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("a condition is its own kind", async () => {
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    // A close carrying a condition, before any session exists.
    p.write(
      peer.frame(0, peer.described(peer.CLOSE, [peer.error("amqp:resource-limit-exceeded", "too many connections")])),
    );
    await p.closed();
  });
  const connection = await connected(server);
  await assert.rejects(within("the answer to begin", connection.begin()), (error) => {
    assert.ok(error instanceof amqp.AmqpError);
    assert.equal(error.kind, "ResourceLimitExceeded");
    assert.equal(error.condition, "amqp:resource-limit-exceeded");
    assert.match(error.message, /too many connections/);
    return true;
  });
  assert.equal(amqp.CONDITIONS.ResourceLimitExceeded, "amqp:resource-limit-exceeded");
  assert.match(await within("the end", connection.closed()), /^closed: amqp:resource-limit-exceeded/);
  server.close();
});

scenario("a receive aborted while waiting loses no delivery", async () => {
  const aborted = signal();
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(true);
    await p.expect(peer.FLOW);
    // Sent only after the first receive was aborted: the next receive must
    // still get it.
    await aborted.promise;
    p.sendTransfer(peer.dataSection(Buffer.from("kept")), { settled: true });
    await p.expectClose();
  });
  const { connection, link: receiver } = await attached(server, "receiver", "invoices", "/queues/invoices");
  await receiver.grantCredit(1);
  const controller = new AbortController();
  const pending = receiver.nextDelivery({ signal: controller.signal });
  controller.abort();
  await assert.rejects(pending, { name: "AbortError" });
  aborted.set();
  const delivery = await within("a delivery", receiver.nextDelivery());
  assert.equal(text(delivery.body()), "kept");
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("a receive that times out loses nothing and leaves the link usable", async () => {
  // The Python package's blocking `next_delivery(timeout=)` and its
  // executor fallback: here the timeout is an AbortSignal, three of them
  // expire, and the delivery sent afterwards is the next receive's.
  const released = signal();
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(true);
    await p.expect(peer.FLOW);
    await released.promise;
    p.sendTransfer(peer.dataSection(Buffer.from("after the timeouts")), { settled: true });
    await p.expectClose();
  });
  const { connection, link: receiver } = await attached(server, "receiver", "invoices", "/queues/invoices");
  await receiver.grantCredit(1);
  for (let i = 0; i < 3; i++) {
    await assert.rejects(receiver.nextDelivery({ signal: AbortSignal.timeout(150) }), { name: "TimeoutError" });
  }
  // A timeout is not a failure: the credit is still there.
  assert.equal((await receiver.credit()).linkCredit, 1);
  released.set();
  const delivery = await within("a delivery", receiver.nextDelivery());
  assert.equal(text(delivery.body()), "after the timeouts");
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("an aborted connect leaves nothing behind", async () => {
  // The peer never answers: the connect is still waiting when it is
  // aborted, and aborting it closes the socket, which is what ends this.
  const gone = signal();
  const server = await peer.Server.start(async (p) => {
    await p.closed();
    gone.set();
  });
  const controller = new AbortController();
  const connecting = amqp.connect("127.0.0.1", server.port, { containerId: "test", signal: controller.signal });
  await within("the peer's accept", (async () => {
    while (server.connections === 0) {
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
  })());
  controller.abort();
  await assert.rejects(connecting, { name: "AbortError" });
  await within("the socket to close", gone.promise);
  server.close();
});

scenario("a delivery hands back the same objects on every access", async () => {
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(true);
    await p.expect(peer.FLOW);
    p.sendTransfer(peer.dataSection(Buffer.from("once")), { settled: true });
    await p.expectClose();
  });
  const { connection, link: receiver } = await attached(server, "receiver", "invoices", "/queues/invoices");
  await receiver.grantCredit(1);
  const delivery = await within("a delivery", receiver.nextDelivery());
  assert.equal(delivery.payload, delivery.payload);
  assert.equal(delivery.body(), delivery.body());
  assert.equal(delivery.deliveryTag, delivery.deliveryTag);
  assert.equal(text(delivery.body()), "once");
  assert.ok(Object.isFrozen(delivery));
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("the link events report the flow, the outcome and the detach", async () => {
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(false);
    p.grantCredit(2);
    await p.readTransfer();
    p.settle(peer.ACCEPTED);
    p.sendDetach(peer.error("amqp:link:stolen", "attached elsewhere"));
    await p.expectClose();
  });
  const { connection, link: sender } = await attached(server, "sender", "orders", "/queues/orders");
  const flow = await within("the flow", sender.nextEvent());
  assert.equal(flow.kind, "flow");
  assert.ok(flow.credit instanceof amqp.Credit);
  assert.equal(flow.credit.linkCredit, 2);
  const sent = await sender.sendNowait(bytes("x"));
  const answer = await within("the outcome", sender.nextEvent());
  assert.equal(answer.kind, "outcome");
  assert.equal(answer.deliveryId, sent.deliveryId);
  assert.equal(answer.outcome.name, "accepted");
  assert.equal(answer.settled, true);
  const detached = await within("the detach", sender.nextEvent());
  assert.deepEqual(detached, { kind: "detached", error: { condition: "amqp:link:stolen", description: "attached elsewhere" } });
  assert.equal(await within("the end of the events", sender.nextEvent()), null);
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("a session reports how it ended", async () => {
  const answered = [];
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    p.sendEnd(peer.error("amqp:session:window-violation", "too much"));
    // Part 2 section 2.5.4: an end is answered with an end.
    for (;;) {
      const { code } = await p.readPerformative();
      answered.push(code);
      if (code === peer.CLOSE) {
        break;
      }
    }
    p.write(peer.frame(0, peer.described(peer.CLOSE, [peer.NULL])));
  });
  const connection = await connected(server);
  const session = await connection.begin();
  const events = [];
  for await (const event of session.events()) {
    events.push(event);
  }
  assert.deepEqual(events, [
    { kind: "ended", error: { condition: "amqp:session:window-violation", description: "too much" } },
  ]);
  assert.equal(await session.state(), "ended");
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
  assert.deepEqual(answered, [peer.END, peer.CLOSE]);
});

scenario("the settling calls reach the peer as their dispositions", async () => {
  const seen = [];
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(true);
    await p.expect(peer.FLOW);
    for (let n = 0; n < 5; n++) {
      p.sendTransfer(peer.dataSection(Buffer.from(`m-${n}`)));
    }
    for (let n = 0; n < 4; n++) {
      seen.push(await p.expect(peer.DISPOSITION));
    }
    await p.expectClose();
  });
  const { connection, link: receiver } = await attached(server, "receiver", "invoices", "/queues/invoices");
  await receiver.grantCredit(5);
  const ids = [];
  for (let n = 0; n < 5; n++) {
    ids.push((await within("a delivery", receiver.nextDelivery())).deliveryId);
  }
  await receiver.modify(ids[0], { deliveryFailed: true });
  await receiver.reject(ids[1], { condition: "amqp:decode-error", description: "not json" });
  await receiver.release(ids[2]);
  await receiver.settleRange(ids[3], ids[4], "accepted");
  assert.deepEqual(await receiver.unsettled(), [], "every delivery settled here");
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
  // role, first, last, settled, state
  const states = seen.map(([role, first, last, settled, state]) => ({ role, first, last, settled, state }));
  assert.deepEqual(
    states.map((s) => [s.role, s.first, s.last ?? s.first, s.settled, s.state.descriptor]),
    [
      [true, 0, 0, true, peer.MODIFIED],
      [true, 1, 1, true, peer.REJECTED],
      [true, 2, 2, true, peer.RELEASED],
      [true, 3, 4, true, peer.ACCEPTED],
    ],
  );
  assert.equal(states[0].state.fields[0], true, "delivery-failed");
  assert.deepEqual(states[1].state.fields[0].fields, ["amqp:decode-error", "not json"]);
});

scenario("a drain and a stop go out as flows", async () => {
  const flows = [];
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(true);
    for (let n = 0; n < 3; n++) {
      flows.push(await p.expect(peer.FLOW));
    }
    await p.expectClose();
  });
  const { connection, link: receiver } = await attached(server, "receiver", "invoices", "/queues/invoices");
  await receiver.grantCredit(3);
  await receiver.drain();
  assert.equal((await receiver.credit()).drain, true);
  await receiver.stop();
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
  // link-credit, drain, echo
  assert.deepEqual(
    flows.map((f) => [f[6], f[8] ?? false, f[9] ?? false]),
    [
      [3, false, false],
      [3, true, false],
      [0, false, true],
    ],
  );
});

scenario("detaching, ending and closing say why", async () => {
  const seen = {};
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(false);
    seen.detach = await p.expect(peer.DETACH);
    seen.end = await p.expect(peer.END);
    seen.close = await p.expect(peer.CLOSE);
    p.write(peer.frame(0, peer.described(peer.CLOSE, [peer.NULL])));
  });
  const { connection, session, link } = await attached(server, "sender", "orders", "/queues/orders");
  await link.detach({ condition: "amqp:link:detach-forced", description: "moving" });
  await session.end({ condition: "amqp:internal-error" });
  await connection.close({ condition: "amqp:connection:forced", description: "maintenance" });
  // The state keeps the peer's condition, and the peer closed without one;
  // the condition this end closed with is on the wire (below).
  assert.equal(await within("the end", connection.closed()), "closed");
  assert.equal(connection.state(), "closed");
  assert.equal(connection.isUsable(), false);
  server.close();
  assert.deepEqual(server.failures, []);
  assert.equal(seen.detach[1], true, "closed");
  assert.deepEqual(seen.detach[2].fields, ["amqp:link:detach-forced", "moving"]);
  assert.equal(seen.end[0].fields[0], "amqp:internal-error");
  assert.deepEqual(seen.close[0].fields, ["amqp:connection:forced", "maintenance"]);
});

scenario("dropping a link ends its pending receive with HandleClosed", async () => {
  const server = await peer.Server.start(async (p) => {
    await p.handshake();
    await p.answerBegin();
    await p.answerAttach(true);
    await p.expectClose();
  });
  const { connection, link: receiver } = await attached(server, "receiver", "invoices", "/queues/invoices");
  const pending = receiver.nextDelivery();
  receiver.drop();
  await assert.rejects(pending, { kind: "HandleClosed" });
  await assert.rejects(receiver.credit(), { kind: "HandleClosed" });
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
});
