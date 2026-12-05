// The SASL layer (Part 5 section 5.3) against a scripted peer that offers
// one mechanism and reports what the client sent (the Python package's
// tests/integration/test_sasl.py). EXTERNAL, which needs TLS to mean
// anything, is in tls.test.js.
import assert from "node:assert/strict";
import { after } from "node:test";

import * as amqp from "../../lib/index.js";
import * as peer from "./peer.js";
import { scenario, within } from "../../../shared/testing/waits.js";

after(peer.closeAll);

function serving(mechanism, seen) {
  return peer.Server.start(async (p) => {
    seen.push(await p.sasl(mechanism));
    await p.handshake();
    await p.expectClose();
  });
}

scenario("plain sends the user and the password", async () => {
  const seen = [];
  const server = await serving("PLAIN", seen);
  const connection = await within(
    "the connection",
    amqp.connect("127.0.0.1", server.port, { containerId: "test", saslUser: "guest", saslPassword: "s3cret" }),
  );
  assert.equal(connection.options().saslMechanism, "PLAIN");
  assert.equal(connection.options().saslUser, "guest");
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
  assert.deepEqual(seen, [["PLAIN", Buffer.from("\0guest\0s3cret")]]);
});

scenario("anonymous sends no credentials", async () => {
  const seen = [];
  const server = await serving("ANONYMOUS", seen);
  const connection = await within(
    "the connection",
    amqp.connect("127.0.0.1", server.port, { containerId: "test", saslAnonymous: true }),
  );
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
  assert.equal(seen[0][0], "ANONYMOUS");
});

scenario("a peer that offers another mechanism is a named failure", async () => {
  const server = await serving("SCRAM-SHA-256", []);
  await assert.rejects(
    within(
      "the refusal",
      amqp.connect("127.0.0.1", server.port, { containerId: "test", saslUser: "guest", saslPassword: "x" }),
    ),
    { kind: "NoSharedSaslMechanism" },
  );
  server.close();
});
