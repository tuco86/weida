// TLS (`amqps`) against a scripted peer that speaks TLS with node:tls and
// the throwaway certificates of crates/js/shared/testing/tls-material.js,
// and the SASL mechanism that goes with it: what is trusted, what is
// refused, and what the client says about itself (the Python package's
// tests/integration/test_tls.py).
// The peer answers the handshake and a begin and reads until the client
// goes; no broker is involved, because the claim is the handshake. TLS
// reaches the connection in the two ways of Part 5 section 5.2: "direct" (a
// TLS listener, what `amqps` means) and "layered" (the TLS protocol header
// in the clear, then TLS on the same socket, then the AMQP header inside).
import assert from "node:assert/strict";
import { X509Certificate, createPrivateKey } from "node:crypto";
import { readFileSync } from "node:fs";
import { after } from "node:test";
import { pathToFileURL } from "node:url";

import * as amqp from "../../lib/index.js";
import * as peer from "./peer.js";
import { CLIENT_SUBJECT, certificates } from "../../../shared/testing/tls-material.js";
import { scenario, within } from "../../../shared/testing/waits.js";

after(peer.closeAll);

const files = certificates();
const needsOpenssl =
  files === null ? { skip: "the TLS tests make their certificates with the openssl command line" } : {};
const pem = (name) => new Uint8Array(readFileSync(files[name]));

/** A TLS peer: `mode` "direct" or "layered", a client certificate asked
 * for with `requireClientCertificate`, a SASL layer of `sasl` when given.
 * `seen` records the TLS version, the client's certificate and what SASL
 * received. */
async function tlsPeer({ mode = "direct", requireClientCertificate = false, sasl = null } = {}) {
  const seen = [];
  const server = await peer.Server.start(
    async (p) => {
      const entry = {
        version: p.socket.getProtocol(),
        clientCertificate: p.socket.getPeerCertificate(),
      };
      seen.push(entry);
      if (sasl !== null) {
        entry.sasl = await p.sasl(sasl);
      }
      await p.handshake();
      await p.answerBegin();
      await p.expectClose();
    },
    {
      layered: mode === "layered",
      tls: {
        key: pem("server.key"),
        cert: pem("server.pem"),
        requestCert: requireClientCertificate,
        rejectUnauthorized: requireClientCertificate,
        ca: requireClientCertificate ? pem("ca.pem") : undefined,
      },
    },
  );
  server.seen = seen;
  return server;
}

function connect(port, tls, options = {}) {
  return within(
    "the connection",
    amqp.connect("127.0.0.1", port, { containerId: "tls", handshakeTimeoutMs: 5000, tls, ...options }),
  );
}

/** A connection, a session on it, and the close. */
async function session(port, tls, options = {}) {
  const connection = await connect(port, tls, options);
  await connection.begin();
  await connection.close();
  return connection;
}

scenario("a server the client trusts is an encrypted connection", needsOpenssl, async () => {
  const server = await tlsPeer();
  const connection = await session(server.port, new amqp.TlsClient({ ca: pem("ca.pem"), serverName: "localhost" }));
  assert.equal(connection.options().tlsMode, "direct", "the default with tls");
  server.close();
  assert.ok(["TLSv1.2", "TLSv1.3"].includes(server.seen[0].version));
  assert.deepEqual(server.failures, []);
});

scenario("layered tls is negotiated in band", needsOpenssl, async () => {
  const server = await tlsPeer({ mode: "layered" });
  const tls = new amqp.TlsClient({ ca: pem("ca.pem"), serverName: "localhost" });
  const connection = await session(server.port, tls, { tlsMode: "layered" });
  assert.equal(connection.options().tlsMode, "layered");
  server.close();
  assert.ok(["TLSv1.2", "TLSv1.3"].includes(server.seen[0].version));
  assert.deepEqual(server.failures, []);
});

scenario("an authority is a path, a file url, an x509 certificate or a list", needsOpenssl, async () => {
  const server = await tlsPeer();
  const path = files["ca.pem"];
  for (const ca of [path, pathToFileURL(path), new X509Certificate(pem("ca.pem")), [pem("other.pem"), path]]) {
    await session(server.port, new amqp.TlsClient({ ca, serverName: "localhost" }));
  }
  server.close();
  assert.equal(server.seen.length, 4);
  assert.deepEqual(server.failures, []);
});

scenario("the host of the connection is the default server name", needsOpenssl, async () => {
  // The certificate names 127.0.0.1, the host of the connection.
  const server = await tlsPeer();
  await session(server.port, new amqp.TlsClient({ ca: pem("ca.pem") }));
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("a server of another authority is not trusted", needsOpenssl, async () => {
  const server = await tlsPeer();
  await assert.rejects(
    connect(server.port, new amqp.TlsClient({ ca: pem("other.pem"), serverName: "localhost" })),
    (error) => {
      assert.ok(error instanceof amqp.AmqpError);
      assert.match(error.message, /UnknownIssuer/);
      return true;
    },
  );
  server.close();
});

scenario("a certificate for another name is not accepted", needsOpenssl, async () => {
  const server = await tlsPeer();
  await assert.rejects(
    connect(server.port, new amqp.TlsClient({ ca: pem("ca.pem"), serverName: "other.example" })),
    (error) => {
      assert.ok(error instanceof amqp.AmqpError);
      assert.match(error.message, /not valid for name/);
      return true;
    },
  );
  server.close();
});

scenario("the server name can be set on the connection instead", needsOpenssl, async () => {
  const server = await tlsPeer();
  const connection = await session(server.port, new amqp.TlsClient({ ca: pem("ca.pem") }), {
    tlsServerName: "localhost",
  });
  assert.equal(connection.options().tlsServerName, "localhost");
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("not verifying accepts any certificate", needsOpenssl, async () => {
  const server = await tlsPeer();
  await session(server.port, new amqp.TlsClient({ verify: false }));
  server.close();
  assert.deepEqual(server.failures, []);
});

scenario("verifying with no authority is refused before a socket is opened", needsOpenssl, async () => {
  await assert.rejects(connect(1, new amqp.TlsClient()), { kind: "Configuration" });
});

scenario("a missing authority file is refused", needsOpenssl, async () => {
  await assert.rejects(connect(1, new amqp.TlsClient({ ca: `${files["ca.pem"]}.missing` })), amqp.AmqpError);
});

scenario("a private key that is not a key is refused", needsOpenssl, async () => {
  const tls = new amqp.TlsClient({
    ca: pem("ca.pem"),
    identity: {
      cert: pem("client.pem"),
      key: new TextEncoder().encode("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"),
    },
  });
  await assert.rejects(connect(1, tls), { kind: "Configuration" });
});

scenario("a mode without terms is refused", needsOpenssl, async () => {
  await assert.rejects(within("the refusal", amqp.connect("127.0.0.1", 1, { tlsMode: "direct" })), {
    kind: "Configuration",
  });
});

scenario("a tls mode outside the set is refused", needsOpenssl, async () => {
  await assert.rejects(
    amqp.connect("127.0.0.1", 1, { tls: new amqp.TlsClient({ verify: false }), tlsMode: "starttls" }),
    (error) => error.kind === "Configuration" && /layered/.test(error.message),
  );
});

scenario("a client identity is presented and external authenticates with it", needsOpenssl, async () => {
  const server = await tlsPeer({ requireClientCertificate: true, sasl: "EXTERNAL" });
  for (const identity of [
    { cert: pem("client.pem"), key: pem("client.key") },
    { cert: new X509Certificate(pem("client.pem")), key: createPrivateKey(pem("client.key")) },
  ]) {
    const tls = new amqp.TlsClient({ ca: pem("ca.pem"), identity, serverName: "localhost" });
    const connection = await session(server.port, tls, { saslExternal: true });
    assert.equal(connection.options().saslMechanism, "EXTERNAL");
  }
  server.close();
  assert.deepEqual(server.failures, []);
  for (const seen of server.seen) {
    assert.equal(seen.clientCertificate.subject.CN, CLIENT_SUBJECT);
    // EXTERNAL says "the identity is in the certificate", so it sends none.
    const [mechanism, response] = seen.sasl;
    assert.equal(mechanism, "EXTERNAL");
    assert.ok(response === null || response.length === 0);
  }
});

scenario("an external authorization identity is the initial response", needsOpenssl, async () => {
  const server = await tlsPeer({ sasl: "EXTERNAL" });
  const tls = new amqp.TlsClient({ ca: pem("ca.pem"), serverName: "localhost" });
  const connection = await connect(server.port, tls, { saslExternal: "alice" });
  assert.equal(connection.options().saslAuthzid, "alice");
  await connection.begin();
  await connection.close();
  server.close();
  assert.deepEqual(server.failures, []);
  assert.deepEqual(server.seen[0].sasl, ["EXTERNAL", Buffer.from("alice")]);
});

scenario("without the identity a server that asks for one refuses", needsOpenssl, async () => {
  const server = await tlsPeer({ requireClientCertificate: true });
  await assert.rejects(
    connect(server.port, new amqp.TlsClient({ ca: pem("ca.pem"), serverName: "localhost" })),
    amqp.AmqpError,
  );
  server.close();
});
