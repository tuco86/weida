// TLS against a scripted peer that speaks TLS with node:tls and the
// throwaway certificates of crates/js/shared/testing/tls-material.js: what
// is trusted, what is refused, and what the client says about it. The Python
// package's tests/integration/test_tls.py.
//
// The peer sends an INFO that says `tls_required`, upgrades the connection in
// place when the client starts the handshake, answers a CONNECT and a PING
// and delivers a publication to an exact subscription. No nats-server is
// involved, because the claim is the handshake.
import assert from "node:assert/strict";
import { X509Certificate, createPrivateKey } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import * as nats from "../../lib/index.js";
import { buildTls } from "../../lib/arguments.js";
import { CLIENT_SUBJECT, certificates } from "../../../shared/testing/tls-material.js";
import { bytes, textOf } from "./scripted.js";
import { Server } from "./tls-peer.js";
import { scenario } from "../../../shared/testing/waits.js";

const files = certificates();
const needsOpenssl =
  files === null ? { skip: "the TLS tests make their certificates with the openssl command line" } : {};
const pem = (name) => new Uint8Array(readFileSync(files[name]));

/** Runs `body(server)` against a TLS peer; `requireClientCertificate` makes
 * it ask for one. */
async function withTlsServer(requireClientCertificate, body) {
  const server = await Server.start({
    key: pem("server.key"),
    cert: pem("server.pem"),
    requestCert: requireClientCertificate,
    rejectUnauthorized: requireClientCertificate,
    ca: requireClientCertificate ? pem("ca.pem") : undefined,
  });
  try {
    return await body(server);
  } finally {
    server.close();
  }
}

const connected = (server, tls, options = {}) => nats.connect("127.0.0.1", server.port, { tls, ...options });

scenario("a server the client trusts is an encrypted connection", needsOpenssl, () =>
  withTlsServer(false, async (server) => {
    const conn = await connected(server, new nats.TlsConfig({ ca: pem("ca.pem"), serverName: "localhost" }));
    assert.equal(conn.state().name, "connected");
    assert.equal(conn.info().tlsRequired, true);
    assert.ok(["TLSv1.2", "TLSv1.3"].includes(server.seen[0].version));
    assert.deepEqual(server.failures, []);
    await conn.close();
  }),
);

scenario("traffic crosses the encrypted connection", needsOpenssl, () =>
  withTlsServer(false, async (server) => {
    const conn = await connected(server, new nats.TlsConfig({ ca: pem("ca.pem"), serverName: "localhost" }));
    const orders = await conn.subscribe("orders.created");
    await conn.publish("orders.created", bytes("sealed"));
    await conn.flush();
    assert.equal(textOf((await orders.next()).payload), "sealed");
    await conn.close();
    assert.equal(server.seen[0].connect.protocol, 1);
    assert.deepEqual(server.failures, []);
  }),
);

scenario("an authority is a path, a file URL, a certificate or a list", needsOpenssl, () =>
  withTlsServer(false, async (server) => {
    const path = files["ca.pem"];
    for (const ca of [path, pathToFileURL(path), new X509Certificate(pem("ca.pem")), [pem("other.pem"), path]]) {
      const conn = await connected(server, new nats.TlsConfig({ ca, serverName: "localhost" }));
      assert.equal(conn.state().isUsable, true);
      await conn.close();
    }
  }),
);

scenario("the host of the address is the default server name", needsOpenssl, () =>
  // The certificate names 127.0.0.1, the host of the address.
  withTlsServer(false, async (server) => {
    const conn = await connected(server, new nats.TlsConfig({ ca: pem("ca.pem") }));
    assert.equal(conn.state().isUsable, true);
    await conn.close();
  }),
);

scenario("the options' server name is the name when the terms have none", needsOpenssl, () =>
  withTlsServer(false, async (server) => {
    const conn = await connected(server, new nats.TlsConfig({ ca: pem("ca.pem") }), { tlsServerName: "localhost" });
    assert.equal(conn.state().isUsable, true);
    await conn.close();
  }),
);

scenario("a missing authority file is refused", needsOpenssl, () =>
  withTlsServer(false, async (server) => {
    const missing = new nats.TlsConfig({ ca: join(files["ca.pem"], "..", "no-such-ca.pem") });
    // When the terms are built, which a connect does before it dials.
    assert.throws(() => buildTls(missing), nats.NatsError);
    await assert.rejects(connected(server, missing), nats.NatsError);
  }),
);

scenario("verifying with no authority is a configuration error", needsOpenssl, () =>
  withTlsServer(false, async (server) => {
    await assert.rejects(connected(server, new nats.TlsConfig()), { kind: "Configuration" });
  }),
);

scenario("a server of another authority is not trusted", needsOpenssl, () =>
  withTlsServer(false, async (server) => {
    await assert.rejects(
      connected(server, new nats.TlsConfig({ ca: pem("other.pem"), serverName: "localhost" })),
      (error) => {
        assert.ok(error instanceof nats.NatsError);
        assert.match(error.message, /UnknownIssuer/);
        return true;
      },
    );
  }),
);

scenario("a certificate for another name is not accepted", needsOpenssl, () =>
  withTlsServer(false, async (server) => {
    await assert.rejects(
      connected(server, new nats.TlsConfig({ ca: pem("ca.pem"), serverName: "other.example" })),
      (error) => {
        assert.ok(error instanceof nats.NatsError);
        assert.match(error.message, /not valid for name/);
        return true;
      },
    );
  }),
);

scenario("not verifying accepts any certificate", needsOpenssl, () =>
  withTlsServer(false, async (server) => {
    const conn = await connected(server, new nats.TlsConfig({ verify: false }));
    assert.equal(conn.state().isUsable, true);
    await conn.close();
  }),
);

scenario("a client identity is presented when the server asks for one", needsOpenssl, () =>
  withTlsServer(true, async (server) => {
    for (const identity of [
      { cert: pem("client.pem"), key: pem("client.key") },
      { cert: new X509Certificate(pem("client.pem")), key: createPrivateKey(pem("client.key")) },
    ]) {
      const conn = await connected(server, new nats.TlsConfig({ ca: pem("ca.pem"), identity, serverName: "localhost" }));
      assert.equal(conn.state().isUsable, true);
      await conn.close();
    }
    assert.equal(server.seen[0].clientCertificate.subject.CN, CLIENT_SUBJECT);
    assert.equal(server.seen[1].clientCertificate.subject.CN, CLIENT_SUBJECT);
  }),
);

scenario("without the identity a server that asks for one refuses", needsOpenssl, () =>
  withTlsServer(true, async (server) => {
    await assert.rejects(
      connected(server, new nats.TlsConfig({ ca: pem("ca.pem"), serverName: "localhost" })),
      nats.NatsError,
    );
  }),
);

scenario("a private key that is not a key is refused", needsOpenssl, () =>
  withTlsServer(false, async (server) => {
    const tls = new nats.TlsConfig({
      ca: pem("ca.pem"),
      identity: {
        cert: pem("client.pem"),
        key: bytes("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"),
      },
      serverName: "localhost",
    });
    await assert.rejects(connected(server, tls), { kind: "Configuration" });
  }),
);

scenario("a server that demands tls is a named failure for a client that gave none", needsOpenssl, () =>
  withTlsServer(false, async (server) => {
    await assert.rejects(nats.connect("127.0.0.1", server.port), { kind: "TlsRequired" });
  }),
);
