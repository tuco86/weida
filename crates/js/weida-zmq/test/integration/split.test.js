// `socket.split()`: a sending and a receiving half onto the same
// connections, each with a lock of its own. The Python package's
// tests/integration/test_split.py.
import assert from "node:assert/strict";

import * as zmq from "../../lib/index.js";
import { scenario, within } from "../../../shared/testing/waits.js";
import { sleep, track } from "./settle.js";

const bytes = (s) => new TextEncoder().encode(s);

scenario("dealer sends while recv is parked", async () => {
  // A parked receive does not hold up the other direction.
  const context = new zmq.Context();
  const server = new zmq.RouterSocket(context);
  await server.bind("inproc://split-dealer");
  const client = new zmq.DealerSocket(context);
  await client.connect("inproc://split-dealer");
  const [send, recv] = await client.split();
  assert.ok(send instanceof zmq.DealerSend && recv instanceof zmq.DealerRecv);

  // Park the receive first: nothing has been sent, so it waits.
  const parked = track(recv.recv());
  await sleep(0);
  assert.equal(parked.settled, false);

  await send.send([bytes("ask")]);
  const asked = await server.recv();
  assert.deepEqual(asked.frames.slice(1), [bytes("ask")]);
  await server.send([asked.at(0), bytes("answer")]);
  assert.ok((await within("the parked receive", parked.promise)).equals([bytes("answer")]));
  context.drop();
});

scenario("pair halves cross at once", async () => {
  // Two PAIR sockets, each split, both directions in flight together.
  const context = new zmq.Context();
  const left = new zmq.PairSocket(context);
  await left.bind("inproc://split-pair");
  const right = new zmq.PairSocket(context);
  await right.connect("inproc://split-pair");
  const [leftSend, leftRecv] = await left.split();
  const [rightSend, rightRecv] = await right.split();

  const waitingLeft = leftRecv.recv();
  const waitingRight = rightRecv.recv();
  await Promise.all([leftSend.send([bytes("to-right")]), rightSend.send([bytes("to-left")])]);
  const [atRight, atLeft] = await Promise.all([waitingRight, waitingLeft]);
  assert.ok(atRight.equals([bytes("to-right")]));
  assert.ok(atLeft.equals([bytes("to-left")]));
  context.drop();
});

scenario("xpub publishes while subscriptions arrive", async () => {
  // XPUB's halves: a subscription is read while a publish goes out.
  const context = new zmq.Context();
  const publisher = new zmq.XPubSocket(context);
  const bound = await publisher.bind("inproc://split-xpub");
  const subscriber = new zmq.SubSocket(context);
  await subscriber.subscribe(bytes("topic"));
  await subscriber.connect(bound);
  const [publish, events] = await publisher.split();
  assert.ok(publish instanceof zmq.XPubPublish && events instanceof zmq.XPubRecv);

  assert.ok((await events.recv()).equals([bytes("\x01topic")]));
  const published = await publish.send([bytes("topic"), bytes("body")]);
  assert.equal(published.delivered, 1);
  assert.equal(await publish.subscriberCount(), 1);
  assert.equal(await publish.anybodyWants(bytes("topic/x")), true);
  assert.equal(await publish.anybodyWants(bytes("other")), false);
  assert.ok((await subscriber.recv()).equals([bytes("topic"), bytes("body")]));
  context.drop();
});

scenario("split retires the socket", async () => {
  // The object that was split is no longer a socket.
  const context = new zmq.Context();
  const peer = new zmq.PairSocket(context);
  const bound = await peer.bind("inproc://split-retired");
  const socket = new zmq.DealerSocket(context);
  await socket.connect(bound);
  const [send] = await socket.split();

  await assert.rejects(socket.send([bytes("through the old object")]), (error) => {
    assert.equal(error.kind, "ENOTSOCK");
    assert.match(error.message, /split/);
    return true;
  });
  // The halves still work: retirement is about the old handle only.
  assert.equal(send.sendNowait([bytes("through the half")]), undefined);
  context.drop();
});

scenario("splitting twice is refused", async () => {
  // A second split() is the same refusal, not a second pair.
  const context = new zmq.Context();
  const peer = new zmq.PairSocket(context);
  const bound = await peer.bind("inproc://split-twice");
  const socket = new zmq.PairSocket(context);
  await socket.connect(bound);
  await socket.split();
  await assert.rejects(socket.split(), { kind: "ENOTSOCK" });
  context.drop();
});

scenario("a split waits for a send in flight to end", async () => {
  // The split waits for an op that holds the socket, off the JavaScript
  // thread: the event loop that must let the send finish keeps running.
  const context = new zmq.Context();
  const source = new zmq.PairSocket(context);
  await source.bind("inproc://split-after-send");
  const sending = source.send(bytes("first")); // no peer yet: it waits for one
  await sleep(20);
  const splitting = track(source.split());
  await sleep(20);
  assert.equal(splitting.settled, false, "the send holds the socket");
  const sink = new zmq.PairSocket(context);
  await sink.connect("inproc://split-after-send");
  await within("the send", sending);
  const [send] = await within("the split", splitting.promise);
  assert.ok((await sink.recv()).equals([bytes("first")]));
  await send.send(bytes("second"));
  assert.ok((await sink.recv()).equals([bytes("second")]));
  context.drop();
});
