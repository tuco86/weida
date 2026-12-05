// ZAP's two messages read and written by the library (27/ZAP): a handler
// may read the request's frames itself, as the Python package's do, or have
// the library read and write them. Not in the Python package; additions
// from the C ABI (docs/libraries/zmq-js.md section 2).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as zmq from "../../lib/index.js";

const bytes = (s) => new TextEncoder().encode(s);
const text = (b) => new TextDecoder().decode(b);
const STATUS = {
  allowed: zmq.CONSTANTS.WEIDA_ZMQ_ZAP_STATUS_ALLOWED,
  temporary: zmq.CONSTANTS.WEIDA_ZMQ_ZAP_STATUS_TEMPORARY_ERROR,
  failure: zmq.CONSTANTS.WEIDA_ZMQ_ZAP_STATUS_AUTHENTICATION_FAILURE,
};

test("a plain request is read with its credentials", () => {
  // The frames a handler's REP socket receives: version, request id,
  // domain, address, identity, mechanism, then the credentials.
  const request = zmq.ZapRequest.decode([
    bytes("1.0"),
    bytes("7"),
    bytes("test"),
    bytes("127.0.0.1"),
    new Uint8Array(0),
    bytes("PLAIN"),
    bytes("admin"),
    bytes("secret"),
  ]);
  assert.ok(request instanceof zmq.ZapRequest);
  assert.equal(text(request.requestId), "7");
  assert.equal(request.domain, "test");
  assert.equal(request.address, "127.0.0.1");
  assert.equal(request.mechanism, "PLAIN");
  assert.deepEqual(request.credentials.map(text), ["admin", "secret"]);
  assert.deepEqual([text(request.plain.username), text(request.plain.password)], ["admin", "secret"]);
  assert.equal(request.localPrincipal, null);
  assert.ok(Object.isFrozen(request));
});

test("a message that is not a zap request is the library's refusal", () => {
  assert.throws(() => zmq.ZapRequest.decode([bytes("hello")]), { kind: "ENOCOMPATPROTO" });
  assert.throws(() => new zmq.ZapRequest(), TypeError);
});

test("a 200 carries the user id and is written as 27/zap's frames", () => {
  const reply = zmq.ZapReply.allowed(bytes("7"), { userId: "admin" });
  assert.ok(reply.isAllowed);
  assert.equal(reply.status, STATUS.allowed);
  assert.equal(reply.userId, "admin");
  assert.ok(reply.frames instanceof zmq.Multipart);
  assert.deepEqual(reply.frames.frames.slice(0, 5).map(text), ["1.0", "7", "200", "", "admin"]);
  // And the frames read back as the same reply.
  const again = zmq.ZapReply.decode(reply.frames);
  assert.equal(again.userId, "admin");
  assert.equal(text(again.requestId), "7");
});

test("a refusal says why, and only 300, 400 and 500 refuse", () => {
  for (const status of [STATUS.temporary, STATUS.failure, zmq.CONSTANTS.WEIDA_ZMQ_ZAP_STATUS_INTERNAL_ERROR]) {
    const reply = zmq.ZapReply.refused(bytes("9"), status, "no");
    assert.equal(reply.isAllowed, false);
    assert.equal(reply.status, status);
    assert.equal(reply.text, "no");
    assert.equal(text(reply.frames.at(2)), String(status));
  }
  assert.throws(() => zmq.ZapReply.refused(bytes("9"), 201, "no"), zmq.ZmqError);
  assert.throws(() => zmq.ZapReply.decode([bytes("x")]), { kind: "ENOCOMPATPROTO" });
});

test("the library's own options are set by their own names", () => {
  // Ceilings libzmq does not have, so they have no ZMQ_ name.
  const options = new zmq.SocketOptions();
  for (const name of [
    "maxMessageFrames",
    "maxSubscriptions",
    "maxSubscriptionBytes",
    "maxPeers",
    "maxResolvedAddresses",
    "outgoingMaxBytes",
    "incomingMaxBytes",
  ]) {
    options.set(name, 8);
    assert.throws(() => options.set(name, -1), { kind: "EINVAL" }, name);
  }
  options.set("subscriptionForm", "legacyMessage");
  options.set("subscriptionForm", "commands");
  assert.throws(() => options.set("subscriptionForm", 1), { kind: "EINVAL" });
  options.set("routerBindIdentityToUser", true);
  assert.throws(() => options.set("routerBindIdentityToUser", 1), { kind: "EINVAL" });
  assert.throws(() => options.set("maxSockets", 1), { kind: "EINVAL" }, "a name neither libzmq's nor the library's");
  const context = new zmq.Context();
  // Binding routing ids to the ZAP user needs a socket that asks a handler:
  // the library refuses the combination where the socket is made otherwise.
  assert.throws(() => new zmq.RouterSocket(context, options), { kind: "EINVAL" });
  options.set("ZMQ_ZAP_DOMAIN", "global");
  new zmq.RouterSocket(context, options).drop();
  context.drop();
});
