// Interop: this package against libzmq through pyzmq (pyzmq.js), in both
// roles. The Python package's tests/integration/test_interop.py: every
// pairing both implementations support, each with this package as the bound
// and as the connecting side and in either role of the pattern (four runs
// per pattern), plus PLAIN and CURVE with the security server on each side
// in turn. Skips, naming what to install, where pyzmq is absent.
import assert from "node:assert/strict";

import * as zmq from "../../lib/index.js";
import { Pyzmq, needsCurve, needsPyzmq } from "./pyzmq.js";
import { scenario } from "../../../shared/testing/waits.js";
import { sleep } from "./settle.js";

const bytes = (s) => new TextEncoder().encode(s);
const text = (b) => new TextDecoder().decode(b);

const CLASSES = {
  REQ: zmq.ReqSocket,
  REP: zmq.RepSocket,
  DEALER: zmq.DealerSocket,
  ROUTER: zmq.RouterSocket,
  PUB: zmq.PubSocket,
  SUB: zmq.SubSocket,
  XPUB: zmq.XPubSocket,
  XSUB: zmq.XSubSocket,
  PUSH: zmq.PushSocket,
  PULL: zmq.PullSocket,
  PAIR: zmq.PairSocket,
};

// Every pairing both implementations support, as [initiator, responder].
const PAIRINGS = [
  ["REQ", "REP"],
  ["DEALER", "ROUTER"],
  ["DEALER", "REP"],
  ["REQ", "ROUTER"],
  ["PUSH", "PULL"],
  ["PUB", "SUB"],
  ["XPUB", "XSUB"],
  ["PAIR", "PAIR"],
];

/** One end of an exchange, spoken by this package. */
class Native {
  constructor(context, kind, options = null) {
    this.kind = kind;
    this.socket = new CLASSES[kind](context, options);
  }

  bind() {
    return this.socket.bind("tcp://127.0.0.1:0");
  }

  connect(endpoint) {
    return this.socket.connect(endpoint);
  }

  subscribe(prefix) {
    return this.socket.subscribe(prefix);
  }

  async send(frames) {
    await this.socket.send(frames);
  }

  async recv() {
    return [...(await this.socket.recv())];
  }

  async tryRecv() {
    try {
      return [...(await this.socket.recv({ timeoutMs: 50 }))];
    } catch (error) {
      if (error.kind === "EAGAIN") {
        return null;
      }
      throw error;
    }
  }
}

/** One message each way, in whatever shape the pattern requires. */
async function exchange(initiator, responder) {
  const pattern = `${initiator.kind}/${responder.kind}`;

  if (pattern === "PUB/SUB" || pattern === "XPUB/XSUB") {
    const [publisher, subscriber] = [initiator, responder];
    if (subscriber.kind === "SUB") {
      // A SUB's subscription travels with its session, so it is set once;
      // subscriptions are additive and not idempotent.
      await subscriber.subscribe(bytes("topic"));
    }
    // The slow joiner, which applies to the subscription too: an XSUB's
    // subscription is a message sent upstream, and a publisher with no peer
    // yet drops what it is given rather than blocking. So both the
    // subscription and the payload are retried until something crosses.
    for (;;) {
      if (subscriber.kind === "XSUB") {
        await subscriber.send([bytes("\x01topic")]);
      }
      await publisher.send([bytes("topic"), bytes("payload")]);
      const received = await subscriber.tryRecv();
      if (received !== null) {
        assert.deepEqual(received.map(text), ["topic", "payload"]);
        return;
      }
      await sleep(10);
    }
  }

  if (pattern === "PUSH/PULL") {
    await initiator.send([bytes("task")]);
    assert.deepEqual((await responder.recv()).map(text), ["task"]);
    return;
  }

  if (pattern === "PAIR/PAIR") {
    await initiator.send([bytes("ping")]);
    assert.deepEqual((await responder.recv()).map(text), ["ping"]);
    await responder.send([bytes("pong")]);
    assert.deepEqual((await initiator.recv()).map(text), ["pong"]);
    return;
  }

  // The request-reply family: the envelope is the pattern, so what a ROUTER
  // sees and what a REQ sends differ by exactly the frames the RFC names.
  await initiator.send(initiator.kind === "DEALER" ? [new Uint8Array(0), bytes("question")] : [bytes("question")]);
  const request = await responder.recv();
  if (responder.kind === "ROUTER") {
    const [routingId, ...body] = request;
    assert.equal(text(body.at(-1)), "question", String(request.map(text)));
    await responder.send([routingId, ...body.slice(0, -1), bytes("answer")]);
  } else {
    assert.equal(text(request.at(-1)), "question", String(request.map(text)));
    await responder.send([bytes("answer")]);
  }
  const reply = await initiator.recv();
  assert.equal(text(reply.at(-1)), "answer", String(reply.map(text)));
}

for (const [initiator, responder] of PAIRINGS) {
  for (const nativeSide of ["initiator", "responder"]) {
    for (const nativeBinds of [true, false]) {
      const name = `${initiator}/${responder}: this package the ${nativeSide}, ${nativeBinds ? "binding" : "connecting"}`;
      scenario(name, needsPyzmq, async () => {
        const context = new zmq.Context({ workerThreads: 2 });
        const peer = new Pyzmq();
        try {
          const nativeFirst = nativeSide === "initiator";
          const first = nativeFirst ? new Native(context, initiator) : await peer.socket(initiator);
          const second = nativeFirst ? await peer.socket(responder) : new Native(context, responder);
          const binder = nativeBinds === nativeFirst ? first : second;
          const dialler = binder === first ? second : first;
          await dialler.connect(await binder.bind());
          await exchange(first, second);
        } finally {
          await peer.close();
          context.drop();
        }
      });
    }
  }
}

/** A ZAP handler in JavaScript, bound once this resolves, answering one
 * request with a 200 for `userId` after `check(request)`: `{ answered }`,
 * the promise of that answer. */
async function zapOnce(context, check, userId) {
  const handler = new zmq.RepSocket(context);
  await handler.bind(zmq.ZAP_ENDPOINT);
  const answered = (async () => {
    const request = await handler.recv();
    check(request);
    await handler.send([bytes("1.0"), request.at(1), bytes("200"), new Uint8Array(0), bytes(userId), new Uint8Array(0)]);
  })();
  return { answered };
}

scenario("plain with this package as the server", needsPyzmq, async () => {
  // A ZAP handler written in JavaScript authorizes a libzmq client.
  const context = new zmq.Context({ workerThreads: 2 });
  const peer = new Pyzmq();
  try {
    const { answered } = await zapOnce(
      context,
      (request) => {
        assert.equal(text(request.at(5)), "PLAIN");
        assert.equal(text(request.at(6)), "admin");
        assert.equal(text(request.at(7)), "secret");
      },
      "admin",
    );
    const options = new zmq.SocketOptions();
    options.set("ZMQ_PLAIN_SERVER", true);
    options.set("ZMQ_ZAP_DOMAIN", "interop");
    const server = new zmq.PullSocket(context, options);
    const endpoint = await server.bind("tcp://127.0.0.1:0");

    const client = await peer.socket("PUSH");
    await client.set("plain_username", bytes("admin"));
    await client.set("plain_password", bytes("secret"));
    await client.connect(endpoint);
    await client.send([bytes("plain from libzmq")]);

    assert.ok((await server.recv()).equals([bytes("plain from libzmq")]));
    await answered;
  } finally {
    await peer.close();
    context.drop();
  }
});

scenario("plain with libzmq as the server", needsPyzmq, async () => {
  // libzmq's own authenticator, and this package as the PLAIN client.
  const context = new zmq.Context({ workerThreads: 2 });
  const peer = new Pyzmq();
  try {
    await peer.request({ op: "auth_plain", passwords: { admin: "secret" } });
    const server = await peer.socket("PULL");
    await server.set("plain_server", true);
    const endpoint = await server.bind();

    const options = new zmq.SocketOptions();
    options.set("ZMQ_PLAIN_USERNAME", "admin");
    options.set("ZMQ_PLAIN_PASSWORD", "secret");
    const client = new zmq.PushSocket(context, options);
    await client.connect(endpoint);
    await client.send(bytes("plain from weida"));

    assert.deepEqual((await server.recv()).map(text), ["plain from weida"]);
  } finally {
    await peer.close();
    context.drop();
  }
});

scenario("curve with this package as the server", needsCurve, async () => {
  // CURVE, with the boxes opened by libsodium on the other side.
  const server = zmq.curveKeypair();
  const client = zmq.curveKeypair();
  const context = new zmq.Context({ workerThreads: 2 });
  const peer = new Pyzmq();
  try {
    const { answered } = await zapOnce(
      context,
      (request) => {
        assert.equal(text(request.at(5)), "CURVE");
        assert.deepEqual(request.at(6), client.publicKey.bytes);
      },
      "curve-client",
    );
    const options = new zmq.SocketOptions();
    options.set("ZMQ_CURVE_SERVER", true);
    options.set("ZMQ_CURVE_SECRETKEY", server.secretKey);
    options.set("ZMQ_ZAP_DOMAIN", "interop");
    const sink = new zmq.PullSocket(context, options);
    const endpoint = await sink.bind("tcp://127.0.0.1:0");

    const source = await peer.socket("PUSH");
    await source.set("curve_serverkey", bytes(server.publicKey.z85));
    await source.set("curve_publickey", bytes(client.publicKey.z85));
    await source.set("curve_secretkey", bytes(client.secretKey.z85));
    await source.connect(endpoint);
    await source.send([bytes("curve from libzmq")]);

    assert.ok((await sink.recv()).equals([bytes("curve from libzmq")]));
    await answered;
  } finally {
    await peer.close();
    context.drop();
  }
});

scenario("curve with libzmq as the server", needsCurve, async () => {
  const server = zmq.curveKeypair();
  const client = zmq.curveKeypair();
  const context = new zmq.Context({ workerThreads: 2 });
  const peer = new Pyzmq();
  try {
    await peer.request({ op: "auth_curve_any" });
    const sink = await peer.socket("PULL");
    await sink.set("curve_server", true);
    await sink.set("curve_secretkey", bytes(server.secretKey.z85));
    await sink.set("curve_publickey", bytes(server.publicKey.z85));
    const endpoint = await sink.bind();

    const options = new zmq.SocketOptions();
    options.set("ZMQ_CURVE_SERVERKEY", server.publicKey);
    options.set("ZMQ_CURVE_PUBLICKEY", client.publicKey);
    options.set("ZMQ_CURVE_SECRETKEY", client.secretKey);
    const source = new zmq.PushSocket(context, options);
    await source.connect(endpoint);
    await source.send(bytes("curve from weida"));

    assert.deepEqual((await sink.recv()).map(text), ["curve from weida"]);
  } finally {
    await peer.close();
    context.drop();
  }
});

scenario("a rep of this package answers a libzmq req", needsPyzmq, async () => {
  // The Python package's "the asyncio surface also speaks to libzmq": here
  // the one surface, a REP of this package awaiting a libzmq REQ.
  const context = new zmq.Context({ workerThreads: 2 });
  const peer = new Pyzmq();
  try {
    const server = new zmq.RepSocket(context);
    const endpoint = await server.bind("tcp://127.0.0.1:0");
    const client = await peer.socket("REQ");
    await client.connect(endpoint);
    await client.send([bytes("from libzmq")]);
    assert.ok((await server.recv()).equals([bytes("from libzmq")]));
    await server.send(bytes("from weida"));
    assert.deepEqual((await client.recv()).map(text), ["from weida"]);
  } finally {
    await peer.close();
    context.drop();
  }
});
