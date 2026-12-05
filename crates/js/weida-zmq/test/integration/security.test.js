// PLAIN, CURVE, and a ZAP handler written in JavaScript. The Python
// package's tests/integration/test_security.py.
//
// The handler is the interesting part: 27/ZAP is an in-process request-reply
// dialog over `inproc://zeromq.zap.01`, so a handler written in JavaScript
// is a RepSocket of this package bound to that endpoint and nothing else: no
// callback registration, and the library's handshake waits for an answer
// from a socket rather than calling into JavaScript. The refusal test
// asserts that a refusal stops the connection before any message flows,
// proved by the absence of the message rather than by the status code.
import assert from "node:assert/strict";

import * as zmq from "../../lib/index.js";
import { scenario } from "../../../shared/testing/waits.js";

const bytes = (s) => new TextEncoder().encode(s);
const text = (b) => new TextDecoder().decode(b);

// The frames of a ZAP request once the REP socket stripped the envelope
// (27/ZAP): version, request id, domain, address, identity, mechanism, then
// the mechanism's credentials.
const [VERSION, REQUEST_ID, DOMAIN, , , MECHANISM] = [0, 1, 2, 3, 4, 5];

/** A ZAP handler answering whatever `decide(request)` says: `[status,
 * text, userId]` as strings. */
class ZapHandler {
  constructor(context, decide) {
    this.socket = new zmq.RepSocket(context);
    this.decide = decide;
    this.requests = [];
    this.stop = new AbortController();
  }

  async start() {
    await this.socket.bind(zmq.ZAP_ENDPOINT);
    this.serving = this.serve().catch((error) => {
      if (error.name !== "AbortError") {
        throw error;
      }
    });
  }

  async serve() {
    for (;;) {
      const request = await this.socket.recv({ signal: this.stop.signal });
      this.requests.push(request);
      const [status, words, userId] = this.decide(request);
      await this.socket.send(
        [bytes("1.0"), request.at(REQUEST_ID), bytes(status), bytes(words), bytes(userId), new Uint8Array(0)],
        { signal: this.stop.signal },
      );
    }
  }

  async close() {
    this.stop.abort();
    await this.serving;
    this.socket.drop();
  }
}

function plainServerOptions(domain = "test") {
  const options = new zmq.SocketOptions();
  options.set("ZMQ_PLAIN_SERVER", true);
  options.set("ZMQ_ZAP_DOMAIN", domain);
  return options;
}

function plainClientOptions(username = "admin", password = "secret") {
  const options = new zmq.SocketOptions();
  options.set("ZMQ_PLAIN_USERNAME", username);
  options.set("ZMQ_PLAIN_PASSWORD", password);
  return options;
}

scenario("a javascript zap handler answers 200 and the message flows", async () => {
  const context = new zmq.Context({ workerThreads: 2 });
  const handler = new ZapHandler(context, (request) => {
    assert.equal(text(request.at(VERSION)), "1.0");
    assert.equal(text(request.at(DOMAIN)), "test");
    assert.equal(text(request.at(MECHANISM)), "PLAIN");
    // PLAIN's credentials are two frames: username and password.
    assert.equal(text(request.at(6)), "admin");
    assert.equal(text(request.at(7)), "secret");
    return ["200", "welcome", "admin"];
  });
  await handler.start();

  const sink = new zmq.PullSocket(context, plainServerOptions());
  const endpoint = await sink.bind("tcp://127.0.0.1:0");
  const source = new zmq.PushSocket(context, plainClientOptions());
  await source.connect(endpoint);

  await source.send(bytes("authorized"));
  assert.ok((await sink.recv()).equals([bytes("authorized")]));
  assert.ok(handler.requests.length > 0, "the handler was asked");

  // The user id the handler issued is readable on the peer, as its own type,
  // and it is not the routing id.
  const authorized = (await sink.peers()).filter((peer) => peer.userId !== null);
  assert.ok(authorized.length > 0, "a 200 carries a user id");
  assert.ok(authorized[0].userId instanceof zmq.ZapUserId);
  assert.ok(authorized[0].userId.equals(new zmq.ZapUserId("admin")));
  assert.ok(authorized[0].userId.equals("admin"));
  assert.ok(!authorized[0].userId.equals(authorized[0].routingId));

  await handler.close();
  context.drop();
});

for (const [status, words] of [
  ["400", "no"],
  ["300", "try again later"],
  ["500", "broken handler"],
]) {
  scenario(`a refusal ${status} stops the connection before any message flows`, async () => {
    // The assertion is the absence of the message, not the status code.
    const context = new zmq.Context({ workerThreads: 2 });
    const handler = new ZapHandler(context, () => [status, words, ""]);
    await handler.start();

    const sink = new zmq.PullSocket(context, plainServerOptions());
    const endpoint = await sink.bind("tcp://127.0.0.1:0");
    const source = new zmq.PushSocket(context, plainClientOptions());
    await source.connect(endpoint);

    // The send is a local queue operation; what must not happen is the
    // message arriving at a socket whose handler said no.
    await source.send(bytes("unauthorized"), { timeoutMs: 500 }).catch((error) => {
      assert.equal(error.kind, "EAGAIN", "nowhere to send it, which is also a refused connection");
    });
    await assert.rejects(sink.recv({ timeoutMs: 1000 }), { kind: "EAGAIN" });
    assert.ok(handler.requests.length > 0, "the handler was asked before anything flowed");
    // And no peer of the server was ever authorized.
    assert.ok((await sink.peers()).every((peer) => peer.userId === null));

    await handler.close();
    context.drop();
  });
}

scenario("curve authenticates both ends and zap sees the client's key", async () => {
  const server = zmq.curveKeypair();
  const client = zmq.curveKeypair();
  let seen = null;
  const context = new zmq.Context({ workerThreads: 2 });
  const handler = new ZapHandler(context, (request) => {
    assert.equal(text(request.at(MECHANISM)), "CURVE");
    // CURVE's credential is the peer's long-term public key, 32 octets.
    seen = request.at(6);
    return ["200", "", "curve-client"];
  });
  await handler.start();

  const serverOptions = new zmq.SocketOptions();
  serverOptions.set("ZMQ_CURVE_SERVER", true);
  serverOptions.set("ZMQ_CURVE_SECRETKEY", server.secretKey);
  serverOptions.set("ZMQ_ZAP_DOMAIN", "test");
  const sink = new zmq.PullSocket(context, serverOptions);
  const endpoint = await sink.bind("tcp://127.0.0.1:0");

  const clientOptions = new zmq.SocketOptions();
  clientOptions.set("ZMQ_CURVE_SERVERKEY", server.publicKey);
  clientOptions.set("ZMQ_CURVE_PUBLICKEY", client.publicKey.z85);
  clientOptions.set("ZMQ_CURVE_SECRETKEY", client.secretKey.bytes);
  const source = new zmq.PushSocket(context, clientOptions);
  await source.connect(endpoint);

  await source.send(bytes("encrypted"));
  assert.ok((await sink.recv()).equals([bytes("encrypted")]));
  assert.deepEqual(seen, client.publicKey.bytes);
  const [peer] = await sink.peers();
  assert.ok(peer.userId.equals("curve-client"));

  await handler.close();
  context.drop();
});

scenario("a routing id set as an option is what the peer announces", async () => {
  const context = new zmq.Context();
  const router = new zmq.RouterSocket(context);
  const endpoint = await router.bind("inproc://routing-id");

  const options = new zmq.SocketOptions();
  options.set("ZMQ_ROUTING_ID", new zmq.RoutingId(bytes("worker-3")));
  const dealer = new zmq.DealerSocket(context, options);
  await dealer.connect(endpoint);

  await dealer.send(bytes("hello"));
  const request = await router.recv();
  assert.deepEqual(request.at(0), bytes("worker-3"), "ROUTER addresses the id the peer chose");
  const ids = (await router.peers()).map((peer) => peer.routingId).filter((id) => id !== null);
  assert.ok(ids.some((id) => id.equals(new zmq.RoutingId(bytes("worker-3")))));
  context.drop();
});

scenario("plain without a handler refuses rather than admits", async () => {
  // "The handler SHALL start before any server starts", and if it did not.
  const context = new zmq.Context({ workerThreads: 2 });
  const sink = new zmq.PullSocket(context, plainServerOptions());
  const endpoint = await sink.bind("tcp://127.0.0.1:0");
  const source = new zmq.PushSocket(context, plainClientOptions());
  await source.connect(endpoint);
  await source.send(bytes("never arrives"), { timeoutMs: 500 }).catch((error) => {
    assert.equal(error.kind, "EAGAIN");
  });
  await assert.rejects(sink.recv({ timeoutMs: 1000 }), { kind: "EAGAIN" });
  context.drop();
});

scenario("a handler that has the library read and write zap authorizes by credentials", async () => {
  // ZapRequest and ZapReply in place of the frames: the decision is the
  // handler's, the wire form the library's.
  const context = new zmq.Context({ workerThreads: 2 });
  const handler = new zmq.RepSocket(context);
  await handler.bind(zmq.ZAP_ENDPOINT);
  const stop = new AbortController();
  const decided = [];
  const serving = (async () => {
    for (;;) {
      const request = zmq.ZapRequest.decode(await handler.recv({ signal: stop.signal }));
      const allowed = request.mechanism === "PLAIN" && text(request.plain.password) === "secret";
      decided.push([text(request.plain.username), allowed]);
      const reply = allowed
        ? zmq.ZapReply.allowed(request.requestId, { userId: text(request.plain.username) })
        : zmq.ZapReply.refused(request.requestId, zmq.CONSTANTS.WEIDA_ZMQ_ZAP_STATUS_AUTHENTICATION_FAILURE, "no");
      await handler.send(reply.frames, { signal: stop.signal });
    }
  })().catch((error) => {
    if (error.name !== "AbortError") {
      throw error;
    }
  });

  const sink = new zmq.PullSocket(context, plainServerOptions());
  const endpoint = await sink.bind("tcp://127.0.0.1:0");
  const wrong = new zmq.PushSocket(context, plainClientOptions("mallory", "guess"));
  await wrong.connect(endpoint);
  await wrong.send(bytes("refused"), { timeoutMs: 500 }).catch((error) => assert.equal(error.kind, "EAGAIN"));
  const right = new zmq.PushSocket(context, plainClientOptions());
  await right.connect(endpoint);
  await right.send(bytes("admitted"));
  assert.ok((await sink.recv()).equals([bytes("admitted")]));
  await assert.rejects(sink.recv({ timeoutMs: 500 }), { kind: "EAGAIN" }, "the refused one never arrives");
  assert.ok(decided.some(([user, allowed]) => user === "admin" && allowed));
  assert.ok(decided.some(([user, allowed]) => user === "mallory" && !allowed));
  const users = (await sink.peers()).map((peer) => peer.userId).filter((id) => id !== null);
  assert.ok(users.some((id) => id.equals("admin")));
  stop.abort();
  await serving;
  context.drop();
});
