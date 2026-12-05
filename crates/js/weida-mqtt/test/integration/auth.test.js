// Enhanced authentication (4.12): the server's AUTH rounds, answered by
// the caller's authenticator. The peer is scripted: it asks for the method
// the client named, sends one challenge, and accepts the client's answer
// with a CONNACK that carries its own final data. What the client sent
// back, and what the authenticator saw, are the assertions. The Python
// package's tests/integration/test_auth.py, where its two surfaces are one
// here: an authenticator may return its answer or a promise of it.
import assert from "node:assert/strict";

import * as mqtt from "../../lib/index.js";
import * as peer from "./peer.js";
import { scenario } from "../../../shared/testing/waits.js";

const METHOD = "X-TEST";
const { bytes } = peer;
const text = (b) => (b === null ? null : new TextDecoder().decode(b));

/** A peer script for one connection: CONNECT, challenge, answer, CONNACK
 * with final data, then a re-authentication on request. */
function authenticating(log) {
  return async (connection) => {
    let { kind, body } = await connection.read();
    assert.equal(kind, peer.CONNECT);
    log.set("connect", peer.parseConnect(body).properties);
    connection.send(peer.auth(0x18, METHOD, bytes("challenge-1")));

    ({ kind, body } = await connection.read());
    assert.equal(kind, peer.AUTH);
    log.set("answer", peer.parseAuth(body));
    connection.send(
      peer.connack({
        props: peer.properties([0x15, peer.string(METHOD)], [0x16, peer.binary(bytes("proof"))]),
      }),
    );

    // A re-authentication, if the client asks for one.
    let next;
    try {
      next = await connection.read();
    } catch {
      return;
    }
    if (next.kind !== peer.AUTH) {
      return;
    }
    log.set("reauthenticate", peer.parseAuth(next.body));
    connection.send(peer.auth(0x18, METHOD, bytes("challenge-2")));
    ({ body } = await connection.read());
    log.set("answer-2", peer.parseAuth(body));
    connection.send(peer.auth(0x00, METHOD, bytes("proof-2")));
    await connection.drain();
  };
}

async function authenticatingServer() {
  const log = new Map();
  const server = await peer.Server.start(authenticating(log));
  server.log = log;
  return server;
}

function options() {
  return new mqtt.ConnectOptions({
    clientId: "auth-1",
    authenticationMethod: METHOD,
    authenticationData: bytes("hello"),
    connectTimeoutMs: 5000,
  });
}

/** An authenticator that answers like a mechanism would: it proves itself
 * to the server's challenge and checks the server's final data. */
function answers(seen) {
  return (request) => {
    seen.push([request.kind, text(request.data)]);
    if (request.kind === "challenge") {
      return bytes(`answer:${text(request.data)}`);
    }
    assert.equal(text(request.data), "proof", "the server's final data is what the client verifies");
    return new Uint8Array(0);
  };
}

const answerOf = (log, key) => text(log.get(key).properties.get(0x16)[0]);

scenario("the rounds are answered by the authenticator", async () => {
  const server = await authenticatingServer();
  const seen = [];
  const context = new mqtt.Context({ workerThreads: 1 });
  const { client } = await context.connect(server.address, options(), { authenticator: answers(seen) });
  assert.deepEqual(seen, [
    ["challenge", "challenge-1"],
    ["finish", "proof"],
  ]);
  const connect = server.log.get("connect");
  assert.deepEqual(connect.get(0x15), [METHOD]);
  assert.equal(text(connect.get(0x16)[0]), "hello");
  assert.equal(server.log.get("answer").reason, 0x18, "Continue authentication");
  assert.equal(answerOf(server.log, "answer"), "answer:challenge-1");
  assert.deepEqual(server.failures, []);
  await client.disconnect();
  server.close();
});

scenario("an asynchronous authenticator is awaited", async () => {
  const server = await authenticatingServer();
  const seen = [];
  const handler = answers(seen);
  const authenticator = async (request) => {
    await new Promise((resolve) => setImmediate(resolve));
    return handler(request);
  };
  const context = new mqtt.Context({ workerThreads: 1 });
  const { client } = await context.connect(server.address, options(), { authenticator });
  assert.deepEqual(seen, [
    ["challenge", "challenge-1"],
    ["finish", "proof"],
  ]);
  await client.disconnect();
  assert.equal(answerOf(server.log, "answer"), "answer:challenge-1");
  server.close();
});

scenario("an authenticator may answer the request itself", async () => {
  const server = await authenticatingServer();
  const authenticator = (request) => {
    request.respond(request.kind === "challenge" ? bytes(`direct:${text(request.data)}`) : new Uint8Array(0));
  };
  const context = new mqtt.Context({ workerThreads: 1 });
  const { client } = await context.connect(server.address, options(), { authenticator });
  assert.equal(answerOf(server.log, "answer"), "direct:challenge-1");
  await client.disconnect();
  server.close();
});

scenario("a refused challenge fails the connect", async () => {
  const server = await authenticatingServer();
  const context = new mqtt.Context({ workerThreads: 1 });
  await assert.rejects(
    context.connect(server.address, options(), { authenticator: (request) => request.refuse() }),
    { kind: "AuthenticationFailed" },
  );
  server.close();
});

scenario("returning nothing is a refusal", async () => {
  const server = await authenticatingServer();
  const context = new mqtt.Context({ workerThreads: 1 });
  await assert.rejects(context.connect(server.address, options(), { authenticator: () => null }), {
    kind: "AuthenticationFailed",
  });
  server.close();
});

scenario("a server that does not prove itself is refused", async () => {
  const server = await authenticatingServer();
  const authenticator = (request) => {
    if (request.kind === "challenge") {
      return bytes("answer");
    }
    request.refuse();
  };
  const context = new mqtt.Context({ workerThreads: 1 });
  await assert.rejects(context.connect(server.address, options(), { authenticator }), {
    kind: "AuthenticationFailed",
  });
  server.close();
});

scenario("an authenticator that throws fails the connect with what it threw as the cause", async () => {
  const server = await authenticatingServer();
  class Broken extends Error {}
  const authenticator = () => {
    throw new Broken("the keyring is locked");
  };
  const context = new mqtt.Context({ workerThreads: 1 });
  await assert.rejects(context.connect(server.address, options(), { authenticator }), (error) => {
    assert.equal(error.kind, "AuthenticationFailed");
    assert.ok(error.cause instanceof Broken);
    return true;
  });
  server.close();
});

scenario("a rejected authenticator is the cause the same way", async () => {
  const server = await authenticatingServer();
  const authenticator = async () => {
    throw new RangeError("no such key");
  };
  const context = new mqtt.Context({ workerThreads: 1 });
  await assert.rejects(context.connect(server.address, options(), { authenticator }), (error) => {
    assert.equal(error.kind, "AuthenticationFailed");
    assert.ok(error.cause instanceof RangeError);
    return true;
  });
  server.close();
});

scenario("without an authenticator the server's challenge is unexpected", async () => {
  const server = await authenticatingServer();
  const context = new mqtt.Context({ workerThreads: 1 });
  await assert.rejects(context.connect(server.address, options()), mqtt.MqttError);
  server.close();
});

/** An authenticator for a re-authentication: the first request has no
 * data of the server's, because the client speaks first, and asks for the
 * client's initial Authentication Data. */
function reauthenticating(seen) {
  return (request) => {
    seen.push([request.kind, text(request.data)]);
    if (request.kind === "challenge") {
      return bytes(`answer:${request.data === null ? "first" : text(request.data)}`);
    }
    return new Uint8Array(0);
  };
}

scenario("a re-authentication asks the same authenticator again", async () => {
  const server = await authenticatingServer();
  const seen = [];
  const context = new mqtt.Context({ workerThreads: 1 });
  const { client } = await context.connect(server.address, options(), {
    authenticator: reauthenticating(seen),
  });
  seen.length = 0;
  await client.reauthenticate();
  assert.deepEqual(seen, [
    ["challenge", null],
    ["challenge", "challenge-2"],
    ["finish", "proof-2"],
  ]);
  assert.equal(server.log.get("reauthenticate").reason, 0x19, "Re-authenticate");
  assert.equal(answerOf(server.log, "reauthenticate"), "answer:first");
  assert.equal(answerOf(server.log, "answer-2"), "answer:challenge-2");
  await client.disconnect();
  server.close();
});

scenario("a re-authentication with an asynchronous authenticator", async () => {
  const server = await authenticatingServer();
  const seen = [];
  const handler = reauthenticating(seen);
  const context = new mqtt.Context({ workerThreads: 1 });
  const { client } = await context.connect(server.address, options(), {
    authenticator: async (request) => handler(request),
  });
  seen.length = 0;
  await client.reauthenticate();
  await client.disconnect();
  assert.deepEqual(seen, [
    ["challenge", null],
    ["challenge", "challenge-2"],
    ["finish", "proof-2"],
  ]);
  assert.equal(answerOf(server.log, "answer-2"), "answer:challenge-2");
  server.close();
});

scenario("re-authenticating without a method is a configuration error", async () => {
  const server = await peer.Server.start(async (connection) => {
    await connection.read();
    connection.send(peer.connack());
    await connection.drain();
  });
  const context = new mqtt.Context({ workerThreads: 1 });
  const { client } = await context.connect(
    server.address,
    new mqtt.ConnectOptions({ clientId: "plain", connectTimeoutMs: 5000 }),
  );
  await assert.rejects(client.reauthenticate(), { kind: "Configuration" });
  await client.disconnect();
  server.close();
});
