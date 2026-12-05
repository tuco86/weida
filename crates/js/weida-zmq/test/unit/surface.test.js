// The module, the context and the eleven socket types: what they promise
// before any message crosses. The Python package's
// tests/unit/test_surface.py.
import assert from "node:assert/strict";
import { test } from "node:test";

import * as zmq from "../../lib/index.js";

const ALL_SOCKET_TYPES = [
  ["ReqSocket", "REQ"],
  ["RepSocket", "REP"],
  ["DealerSocket", "DEALER"],
  ["RouterSocket", "ROUTER"],
  ["PubSocket", "PUB"],
  ["SubSocket", "SUB"],
  ["XPubSocket", "XPUB"],
  ["XSubSocket", "XSUB"],
  ["PushSocket", "PUSH"],
  ["PullSocket", "PULL"],
  ["PairSocket", "PAIR"],
];

test("the close budget is finite by default", () => {
  // One of the two defaults that deliberately differ from libzmq.
  const context = new zmq.Context();
  assert.equal(context.closeBudgetMs, 1000);
  assert.equal(zmq.DEFAULT_CLOSE_BUDGET_MS, 1000);
  context.drop();
});

test("a refused option is refused where it is configured", () => {
  const refused = (() => {
    try {
      new zmq.Context({ maxSockets: 0 });
    } catch (error) {
      return error;
    }
    return null;
  })();
  assert.ok(refused instanceof zmq.ZmqError);
  assert.equal(refused.kind, "EINVAL");
  assert.match(refused.message, /ZMQ_MAX_SOCKETS/);
  // A value no context can hold is refused before the library sees it.
  assert.throws(() => new zmq.Context({ closeBudgetMs: -1 }), RangeError);
});

test("the socket ceiling is the context's", () => {
  const context = new zmq.Context({ maxSockets: 1 });
  const first = new zmq.PairSocket(context);
  assert.throws(() => new zmq.PairSocket(context), (error) => {
    assert.ok(error instanceof zmq.ZmqError);
    assert.equal(error.kind, "EMFILE");
    assert.equal(error.zmqErrno, "EMFILE");
    return true;
  });
  assert.equal(first.socketType, "PAIR");
  first.drop();
  context.drop();
});

test("every failure is its own kind under one class", async () => {
  const context = new zmq.Context();
  const socket = new zmq.DealerSocket(context);
  // A transport this library does not implement is named, not called a
  // typo.
  await assert.rejects(socket.connect("udp://127.0.0.1:5555"), { kind: "EPROTONOSUPPORT" });
  // An endpoint that was never bound.
  await assert.rejects(socket.unbind("inproc://never-bound"), { kind: "ENOENT" });
  // A malformed endpoint.
  await assert.rejects(socket.connect("tcp://"), { kind: "EINVAL" });
  socket.drop();
  context.drop();
});

test("a string is not a payload", async () => {
  const context = new zmq.Context();
  const socket = new zmq.ReqSocket(context);
  await assert.rejects(socket.send("a string is not bytes"), TypeError);
  assert.throws(() => socket.sendNowait("a string is not bytes"), TypeError);
  socket.drop();
  context.drop();
});

test("the module names what it exports", () => {
  for (const [name, kind] of ALL_SOCKET_TYPES) {
    assert.equal(typeof zmq[name], "function", name);
    assert.equal(zmq[name].prototype.constructor.name, name);
    assert.ok(kind);
  }
  for (const name of [
    "Context",
    "ContextOptions",
    "SocketOptions",
    "ZmqError",
    "Multipart",
    "Monitor",
    "MonitorEvent",
    "CurveKey",
    "RoutingId",
    "ZapUserId",
    "Peer",
    "Sent",
    "Published",
    "Discarded",
    "ProxyStatistics",
    "ZmqOption",
    "proxy",
    "proxySteerable",
    "curveKeypair",
    "option",
    "version",
    "libraryPath",
    "strerror",
  ]) {
    assert.equal(typeof zmq[name], "function", name);
  }
  assert.equal(zmq.ZAP_ENDPOINT, "inproc://zeromq.zap.01");
  assert.equal(zmq.DEFAULT_MAX_SOCKETS, 1023);
  assert.equal(zmq.DEFAULT_MAX_MESSAGE_SIZE, 1024 * 1024);
  const text = (b) => new TextDecoder().decode(b);
  assert.deepEqual(
    [zmq.CONTROL_PAUSE, zmq.CONTROL_RESUME, zmq.CONTROL_TERMINATE, zmq.CONTROL_STATISTICS].map(text),
    ["PAUSE", "RESUME", "TERMINATE", "STATISTICS"],
  );
  assert.ok(Object.isFrozen(zmq.CONSTANTS));
});
