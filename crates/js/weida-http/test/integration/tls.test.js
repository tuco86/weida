// TLS: HTTPS speaking HTTP/1.1 or negotiating HTTP/2 by ALPN, HTTP/3 over
// QUIC, a client certificate, and the refusals, against the package's own
// server with the throwaway certificates of
// crates/js/shared/testing/tls-material.js. The Python package's
// tests/integration/test_tls.py.
import assert from "node:assert/strict";
import { X509Certificate, createPrivateKey } from "node:crypto";
import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

import * as http from "../../lib/index.js";
import { certificates } from "../../../shared/testing/tls-material.js";
import * as apps from "./apps.js";
import { scenario } from "../../../shared/testing/waits.js";

const { ClientAuth, ClientOptions, ClientTls, Protocol, ServerTls, Version } = http;
const files = certificates();
const needsOpenssl = files === null ? { skip: "the TLS tests make their certificates with the openssl command line" } : {};
const pem = (name) => new Uint8Array(readFileSync(files[name]));
const encoder = new TextEncoder();
const decoder = new TextDecoder();
const utf8 = (data) => decoder.decode(data);

function serverTls(options = {}, name = "server") {
  return new ServerTls({ cert: pem(`${name}.pem`), key: pem(`${name}.key`) }, options);
}

function client(tls, protocol = null) {
  return new http.Client(new ClientOptions({ tls, protocol }));
}

/** A server bound to TLS (or QUIC) with the application running. */
async function secured({ quic = false, tls = serverTls() } = {}) {
  const server = new http.Server();
  const address = quic ? await server.bindQuic("127.0.0.1:0", tls) : await server.bindTls("127.0.0.1:0", tls);
  return { server, app: new apps.App(server), address, base: `https://127.0.0.1:${address.port}` };
}

async function stopped({ server, app }, ...handles) {
  await app.stop();
  for (const handle of [server, ...handles]) {
    handle.drop();
  }
  assert.deepEqual(app.errors, []);
}

for (const [id, protocol, quic, version] of [
  ["https-http1", Protocol.HTTP1, false, Version.HTTP11],
  ["https-alpn-http2", Protocol.AUTO, false, Version.HTTP2],
  ["https-http2", Protocol.HTTP2, false, Version.HTTP2],
  ["quic-http3", Protocol.HTTP3, true, Version.HTTP3],
]) {
  scenario(`a request runs over each protocol with the same calls: ${id}`, needsOpenssl, async () => {
    const running = await secured({ quic });
    const { base } = running;
    const c = client(new ClientTls({ ca: pem("ca.pem") }), protocol);

    const response = await c.request("GET", `${base}/three`);
    assert.deepEqual([response.status, response.version], [200, version]);
    assert.equal(response.headers.get("x-version"), version);
    assert.equal(response.headers.get("x-scheme"), "https");
    assert.equal(utf8(await response.read(1024)), "abc");

    const sent = apps.pattern(256 << 10);
    const echoed = await c.request("POST", `${base}/echo`, { body: sent });
    assert.deepEqual([echoed.status, echoed.version], [200, version]);
    assert.deepEqual(await echoed.read(1 << 20), sent);

    const streamed = await c.request("GET", `${base}/stream`);
    const chunks = [];
    for await (const chunk of streamed) {
      chunks.push(chunk);
    }
    assert.ok(chunks.length > 0);
    assert.equal(streamed.trailers.get("x-end"), "done");

    const request = await c.open("PUT", `${base}/trailers`);
    await request.write(encoder.encode("upload"));
    const uploaded = await request.finish({ trailers: { "x-in": "carried" } });
    assert.equal(utf8(await uploaded.read(100)), "carried");

    await stopped(running, c);
  });
}

scenario("fifty requests share one http 2 connection", needsOpenssl, async () => {
  const running = await secured();
  const { base } = running;
  const c = client(new ClientTls({ ca: pem("ca.pem") }));
  // One request first: requests that dial the origin at the same moment each
  // make an HTTP/2 connection, and the library closes all but the first of
  // them after its request, which the peer sees as a reset (B-394 in
  // docs/BACKLOG.md, found with the Python package).
  assert.equal((await c.request("GET", `${base}/three`)).version, Version.HTTP2);
  const sent = Array.from({ length: 50 }, (_, n) => apps.pattern(2000 + n));
  const results = await Promise.all(
    sent.map(async (data) => {
      const response = await c.request("POST", `${base}/echo`, { body: data });
      assert.equal(response.version, Version.HTTP2);
      return response.read(1 << 20);
    }),
  );
  assert.deepEqual(results, sent);
  await stopped(running, c);
});

scenario("a certificate of another authority is refused", needsOpenssl, async () => {
  const running = await secured();
  const c = client(new ClientTls({ ca: pem("other.pem") }));
  await assert.rejects(c.request("GET", `${running.base}/three`), { kind: "Tls" });
  await stopped(running, c);
});

scenario("no verification accepts any certificate", needsOpenssl, async () => {
  const running = await secured();
  const c = client(new ClientTls({ ca: pem("other.pem"), verify: false }));
  assert.equal((await c.request("GET", `${running.base}/three`)).status, 200);
  await stopped(running, c);
});

scenario("the name checked is the host of the url", needsOpenssl, async () => {
  // The server certificate carries `localhost` and 127.0.0.1; `elsewhere`'s
  // carries only elsewhere.test, so the same URL host is refused there.
  // (Python's test reaches 127.0.0.2 instead, which loopback answers on
  // Linux only.)
  const running = await secured();
  const c = client(new ClientTls({ ca: pem("ca.pem") }));
  for (const host of ["127.0.0.1", "localhost"]) {
    assert.equal((await c.request("GET", `https://${host}:${running.address.port}/three`)).status, 200, host);
  }
  const elsewhere = await secured({ tls: serverTls({}, "elsewhere") });
  await assert.rejects(c.request("GET", `${elsewhere.base}/three`), { kind: "Tls" });
  await stopped(elsewhere);
  await stopped(running, c);
});

scenario("a client certificate is required when the server requires one", needsOpenssl, async () => {
  const running = await secured({ tls: serverTls({ clientCa: pem("ca.pem"), clientAuth: ClientAuth.REQUIRED }) });
  const { base } = running;
  const withOne = client(
    new ClientTls({ ca: pem("ca.pem"), identity: { cert: pem("client.pem"), key: pem("client.key") } }),
  );
  assert.equal((await withOne.request("GET", `${base}/three`)).status, 200);

  const without = client(new ClientTls({ ca: pem("ca.pem") }));
  await assert.rejects(
    (async () => {
      const response = await without.request("GET", `${base}/three`);
      // TLS 1.3 reports a refused certificate after the handshake.
      await response.read(10);
    })(),
    http.HttpError,
  );
  await stopped(running, withOne, without);
});

scenario("an anchor is a path, a file url, an x509certificate or an array", needsOpenssl, async () => {
  const running = await secured();
  const path = files["ca.pem"];
  for (const ca of [path, pathToFileURL(path), new X509Certificate(pem("ca.pem")), [pem("other.pem"), path]]) {
    const c = client(new ClientTls({ ca }));
    assert.equal((await c.request("GET", `${running.base}/three`)).status, 200);
    c.drop();
  }
  await stopped(running);
});

scenario("an identity is pem bytes or node's own certificate and key objects", needsOpenssl, async () => {
  const tls = new ServerTls(
    { cert: new X509Certificate(pem("server.pem")), key: createPrivateKey(pem("server.key")) },
    { clientCa: files["ca.pem"], clientAuth: ClientAuth.OPTIONAL },
  );
  const running = await secured({ tls });
  const c = client(
    new ClientTls({
      ca: pem("ca.pem"),
      identity: { cert: new X509Certificate(pem("client.pem")), key: createPrivateKey(pem("client.key")) },
    }),
  );
  assert.equal((await c.request("GET", `${running.base}/three`)).status, 200);
  await stopped(running, c);
});

scenario("a server needs an identity it can use", async () => {
  const server = new http.Server();
  const junk = new ServerTls({ cert: encoder.encode("not a chain"), key: encoder.encode("not a key") });
  await assert.rejects(server.bindTls("127.0.0.1:0", junk), { kind: "Tls" });
  await assert.rejects(server.bindQuic("127.0.0.1:0", junk), { kind: "Tls" });
  server.drop();
});

scenario("https without tls terms is refused at the request", async () => {
  const c = new http.Client();
  await assert.rejects(c.request("GET", "https://127.0.0.1:1/"), { kind: "Configuration" });
  c.drop();
});
