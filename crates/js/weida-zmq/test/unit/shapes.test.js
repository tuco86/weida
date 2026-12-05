// Which operations each socket type has: zmq_socket(3)'s table as a missing
// method instead of ENOTSUP at the first send, and each send's shape as it
// answers without a peer. The Python package's tests/unit/test_shapes.py
// (its synchronous surface has no counterpart here, docs/libraries/zmq-js.md
// section 7).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as zmq from "../../lib/index.js";

// name: [receives, sends, how it sends, subscribes, splits into]
const SHAPES = {
  ReqSocket: [true, true, "transmit", false, null],
  RepSocket: [true, true, "report", false, null],
  DealerSocket: [true, true, "transmit", false, ["DealerSend", "DealerRecv"]],
  RouterSocket: [true, true, "report", false, ["RouterSend", "RouterRecv"]],
  PubSocket: [false, true, "publish", false, null],
  SubSocket: [true, false, null, true, null],
  XPubSocket: [true, true, "publish", true, ["XPubPublish", "XPubRecv"]],
  XSubSocket: [true, true, "publish", true, ["XSubSend", "XSubRecv"]],
  PushSocket: [false, true, "transmit", false, null],
  PullSocket: [true, false, null, false, null],
  PairSocket: [true, true, "transmit", false, ["PairSend", "PairRecv"]],
};

const HALVES = {
  DealerSend: [false, true, "transmit", false],
  DealerRecv: [true, false, null, false],
  RouterSend: [false, true, "report", false],
  RouterRecv: [true, false, null, false],
  PairSend: [false, true, "transmit", false],
  PairRecv: [true, false, null, false],
  XPubPublish: [false, true, "publish", false],
  XPubRecv: [true, false, null, true],
  XSubSend: [false, true, "publish", true],
  XSubRecv: [true, false, null, false],
};

const has = (Class, name) => typeof Class.prototype[name] === "function";

function check(name, Class, receives, sends, subscribes) {
  assert.equal(has(Class, "recv"), receives, name);
  assert.equal(has(Class, "recvNowait"), receives, name);
  assert.equal(has(Class, Symbol.asyncIterator), receives, name);
  assert.equal(has(Class, "send"), sends, name);
  // A REP's reply never waits for room, so it has no Nowait form.
  assert.equal(has(Class, "sendNowait"), sends && name !== "RepSocket", name);
  assert.equal(has(Class, "subscribe"), subscribes, name);
  assert.equal(has(Class, "unsubscribe"), subscribes, name);
}

test("a socket type has what its pattern has", () => {
  for (const [name, [receives, sends, , subscribes, halves]] of Object.entries(SHAPES)) {
    const Class = zmq[name];
    check(name, Class, receives, sends, subscribes);
    assert.equal(has(Class, "split"), halves !== null, name);
    for (const half of halves ?? []) {
      assert.equal(typeof zmq[half], "function", half);
    }
    for (const call of ["bind", "connect", "unbind", "disconnect", "close", "monitor", "peers"]) {
      assert.ok(has(Class, call), `${name}.${call}`);
    }
  }
});

test("a half has the operations of its direction only", () => {
  for (const [name, [receives, sends, , subscribes]] of Object.entries(HALVES)) {
    const Class = zmq[name];
    check(name, Class, receives, sends, subscribes);
    for (const call of ["bind", "connect", "close", "monitor", "split"]) {
      assert.ok(!has(Class, call), `${name} has no endpoint surface: ${call}`);
    }
    assert.throws(() => new Class(), TypeError, `${name} is made by split()`);
  }
});

test("each send answers as its shape does where there is no peer", () => {
  // Without a peer: a blocking send has nowhere to go (EAGAIN under
  // ZMQ_DONTWAIT), a reporting one drops and says so, a publish reaches
  // nobody and never waits.
  const context = new zmq.Context();
  const message = [new Uint8Array([1]), new Uint8Array([2])];
  for (const [name, [, sends, how]] of Object.entries(SHAPES)) {
    if (!sends || name === "RepSocket") {
      continue;
    }
    const socket = new zmq[name](context);
    if (how === "transmit") {
      assert.throws(() => socket.sendNowait(message), { kind: "EAGAIN", expired: false }, name);
    } else if (how === "report") {
      const sent = socket.sendNowait(message);
      assert.ok(sent instanceof zmq.Sent, name);
      assert.equal(sent.dropped, true, `${name}: an unknown routing id is a drop`);
    } else {
      const published = socket.sendNowait(message);
      assert.ok(published instanceof zmq.Published, name);
      assert.deepEqual([published.delivered, published.dropped], [0, 0], name);
    }
    socket.drop();
  }
  context.drop();
});

test("a socket says what it is", () => {
  const context = new zmq.Context();
  for (const name of Object.keys(SHAPES)) {
    const socket = new zmq[name](context);
    assert.equal(socket.socketType, name.replace("Socket", "").toUpperCase(), name);
    socket.drop();
  }
  context.drop();
});

test("a dropped object is refused without calling the library", () => {
  const context = new zmq.Context();
  const socket = new zmq.PairSocket(context);
  assert.equal(context.socketCount, 1);
  socket.drop();
  socket.drop(); // twice is nothing
  assert.throws(() => socket.recvNowait(), { kind: "Closed" });
  assert.throws(() => socket.sendNowait(new Uint8Array(1)), { kind: "Closed" });
  assert.equal(context.socketCount, 0);
  context.drop();
  assert.throws(() => context.socketCount, { kind: "Closed" });
});

test("a socket and a context are disposable", () => {
  let socket;
  {
    using context = new zmq.Context();
    using pair = new zmq.PairSocket(context);
    socket = pair;
  }
  assert.throws(() => socket.recvNowait(), { kind: "Closed" });
});

test("a socket is made on a context and options are options", async () => {
  const context = new zmq.Context();
  assert.throws(() => new zmq.PairSocket({}), TypeError);
  assert.throws(() => new zmq.PairSocket(context, { ZMQ_SNDHWM: 1 }), TypeError);
  const request = new zmq.ReqSocket(context);
  await assert.rejects(zmq.proxy(request, {}), TypeError);
  await assert.rejects(zmq.proxy(request, new zmq.RepSocket(context)), TypeError);
  request.drop();
  context.drop();
});

test("current and sharing are the constructors the abi has", () => {
  assert.throws(() => zmq.Context.current(), { kind: "EMTHREAD" });
  const owned = new zmq.Context({ workerThreads: 2 });
  const shared = zmq.Context.sharing(owned, { maxSockets: 3 });
  assert.equal(shared.workerThreads, 2);
  assert.equal(shared.maxSockets, 3);
  assert.equal(zmq.Context.owned({ maxSockets: 5 }).maxSockets, 5);
  assert.throws(() => zmq.Context.sharing({}), TypeError);
  assert.throws(() => new zmq.Context({ ioThreads: 2 }), TypeError, "an unknown option is named");
  owned.drop();
  shared.drop();
});
