// TLS (`mqtts`) against a scripted peer that speaks TLS with node:tls and
// the throwaway certificates of crates/js/shared/testing/tls-material.js:
// what is trusted, what is refused, and what the client says about it. The
// peer answers a CONNECT with a CONNACK and reads until the client goes; no
// broker is involved, because the claim is the handshake. The Python
// package's tests/integration/test_tls.py.
import assert from "node:assert/strict";
import { X509Certificate, createPrivateKey } from "node:crypto";
import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

import * as mqtt from "../../lib/index.js";
import * as peer from "./peer.js";
import { CLIENT_SUBJECT, certificates } from "../../../shared/testing/tls-material.js";
import { scenario } from "../../../shared/testing/waits.js";

const files = certificates();
const needsOpenssl = files === null ? { skip: "the TLS tests make their certificates with the openssl command line" } : {};
const pem = (name) => new Uint8Array(readFileSync(files[name]));

/** Starts a TLS peer; `requireClientCertificate` makes it ask for one. */
async function tlsServer(requireClientCertificate = false) {
  const seen = [];
  const server = await peer.Server.start(
    async (connection) => {
      const { kind } = await connection.read();
      assert.equal(kind, peer.CONNECT);
      seen.push({
        version: connection.socket.getProtocol(),
        clientCertificate: connection.socket.getPeerCertificate(),
      });
      connection.send(peer.connack());
      await connection.drain();
    },
    {
      key: pem("server.key"),
      cert: pem("server.pem"),
      requestCert: requireClientCertificate,
      rejectUnauthorized: requireClientCertificate,
      ca: requireClientCertificate ? pem("ca.pem") : undefined,
    },
  );
  server.seen = seen;
  return server;
}

async function connected(address, tls, clientId = "tls-1") {
  const context = new mqtt.Context({ workerThreads: 1 });
  const options = new mqtt.ConnectOptions({ clientId, tls, connectTimeoutMs: 5000 });
  const { client } = await context.connect(address, options);
  return client;
}

scenario("a server the client trusts is an encrypted connection", needsOpenssl, async () => {
  const server = await tlsServer();
  const client = await connected(server.address, new mqtt.Tls({ ca: pem("ca.pem"), serverName: "localhost" }));
  assert.equal(client.isEncrypted, true);
  assert.ok(["TLSv1.2", "TLSv1.3"].includes(server.seen[0].version));
  assert.deepEqual(server.failures, []);
  await client.disconnect();
  server.close();
});

scenario("an authority is a path, a file URL, an X509Certificate or an array", needsOpenssl, async () => {
  const server = await tlsServer();
  const path = files["ca.pem"];
  for (const ca of [
    path,
    pathToFileURL(path),
    new X509Certificate(pem("ca.pem")),
    [pem("other.pem"), path],
  ]) {
    const client = await connected(server.address, new mqtt.Tls({ ca, serverName: "localhost" }));
    assert.equal(client.isEncrypted, true);
    await client.disconnect();
  }
  server.close();
});

scenario("the host of the address is the default server name", needsOpenssl, async () => {
  // The certificate names 127.0.0.1, the host of the address.
  const server = await tlsServer();
  const client = await connected(server.address, new mqtt.Tls({ ca: pem("ca.pem") }));
  assert.equal(client.isEncrypted, true);
  await client.disconnect();
  server.close();
});

scenario("a missing authority file is refused at construction", needsOpenssl, () => {
  assert.throws(
    () => new mqtt.ConnectOptions({ clientId: "c", tls: new mqtt.Tls({ ca: `${files["ca.pem"]}.missing` }) }),
    mqtt.MqttError,
  );
  return Promise.resolve();
});

scenario("a server of another authority is not trusted", needsOpenssl, async () => {
  const server = await tlsServer();
  await assert.rejects(connected(server.address, new mqtt.Tls({ ca: pem("other.pem"), serverName: "localhost" })), (error) => {
    assert.equal(error.kind, "Io");
    assert.match(error.message, /UnknownIssuer/);
    return true;
  });
  server.close();
});

scenario("a certificate for another name is not accepted", needsOpenssl, async () => {
  const server = await tlsServer();
  await assert.rejects(
    connected(server.address, new mqtt.Tls({ ca: pem("ca.pem"), serverName: "other.example" })),
    (error) => {
      assert.equal(error.kind, "Io");
      assert.match(error.message, /not valid for name/);
      return true;
    },
  );
  server.close();
});

scenario("not verifying accepts any certificate", needsOpenssl, async () => {
  const server = await tlsServer();
  const client = await connected(server.address, new mqtt.Tls({ verify: false }));
  assert.equal(client.isEncrypted, true);
  await client.disconnect();
  server.close();
});

scenario("a client identity is presented when the server asks for one", needsOpenssl, async () => {
  const server = await tlsServer(true);
  for (const identity of [
    { cert: pem("client.pem"), key: pem("client.key") },
    { cert: new X509Certificate(pem("client.pem")), key: createPrivateKey(pem("client.key")) },
  ]) {
    const tls = new mqtt.Tls({ ca: pem("ca.pem"), identity, serverName: "localhost" });
    const client = await connected(server.address, tls, "tls-identity");
    assert.equal(client.isEncrypted, true);
    await client.disconnect();
  }
  assert.equal(server.seen[0].clientCertificate.subject.CN, CLIENT_SUBJECT);
  assert.equal(server.seen[1].clientCertificate.subject.CN, CLIENT_SUBJECT);
  server.close();
});

scenario("without the identity a server that asks for one refuses", needsOpenssl, async () => {
  const server = await tlsServer(true);
  await assert.rejects(
    connected(server.address, new mqtt.Tls({ ca: pem("ca.pem"), serverName: "localhost" }), "tls-no-identity"),
    mqtt.MqttError,
  );
  server.close();
});

scenario("a private key that is not a key is refused", needsOpenssl, () => {
  const tls = new mqtt.Tls({
    ca: pem("ca.pem"),
    identity: {
      cert: pem("client.pem"),
      key: peer.bytes("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"),
    },
  });
  assert.throws(() => new mqtt.ConnectOptions({ clientId: "c", tls }), mqtt.MqttError);
  return Promise.resolve();
});
