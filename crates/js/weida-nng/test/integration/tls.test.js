// `tls+tcp://` between two sockets of this package, with the throwaway
// certificates of crates/js/shared/testing/tls-material.js: what is
// trusted, what is refused, and what the pipe says about its peer. The
// library has both sides of TLS, so no scripted peer is needed: a listener
// is given a certificate and a key, a dialler the authority it trusts. The
// Python package's tests/integration/test_tls.py, and test_values.py's path
// read at construction (it touches the filesystem).
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import * as nng from "../../lib/index.js";
import { CLIENT_SUBJECT, certificates } from "../../../shared/testing/tls-material.js";
import { scenario } from "../../../shared/testing/waits.js";
import { bytes, textOf } from "./helpers.js";

const files = certificates();
const skip = files === null && "the TLS tests make their certificates with the openssl command line";
const pem = (name) => new Uint8Array(readFileSync(files[name]));

/** A listener that asks for no client certificate (AuthMode.NONE): the
 * default, REQUIRED, needs an authority to validate clients against. */
function serverTls(options = {}) {
  return new nng.Tls({ authMode: nng.AuthMode.NONE, cert: pem("server.pem"), key: pem("server.key"), ...options });
}

function clientTls(authority = "ca.pem", options = {}) {
  return new nng.Tls({ ca: pem(authority), serverName: "localhost", ...options });
}

/** A REP listening and a REQ dialling over TLS. */
async function pair(ctx, listening, dialling) {
  const server = new nng.RepSocket(ctx, new nng.SocketOptions({ tls: listening }));
  const client = new nng.ReqSocket(ctx, new nng.SocketOptions({ tls: dialling }));
  const url = await server.listen("tls+tcp://127.0.0.1:0");
  assert.ok(url.startsWith("tls+tcp://127.0.0.1:"), url);
  return { server, client, url };
}

scenario("a request crosses a tls pipe the dialler verified", { skip }, async () => {
  const ctx = new nng.Context();
  const { server, client, url } = await pair(ctx, serverTls(), clientTls());
  await client.dial(url);

  await client.send(bytes("over tls"));
  assert.equal(textOf(await server.recv()), "over tls");
  await server.send(bytes("sealed"));
  assert.equal(textOf(await client.recv()), "sealed");

  const [pipe] = client.pipes();
  assert.equal(pipe.role, "dial");
  assert.equal(pipe.tlsVerified, true);
  assert.ok(pipe.url.startsWith("tls+tcp://"), pipe.url);
  assert.equal(pipe.peer, "rep");
  // An ordinary TCP pipe says nothing about TLS.
  const plain = new nng.PullSocket(ctx);
  const pusher = new nng.PushSocket(ctx);
  await pusher.dial(await plain.listen("tcp://127.0.0.1:0"));
  assert.equal(pusher.pipes()[0].tlsVerified, null);
  await ctx.shutdown();
});

scenario("a server the dialler does not trust is a peer authentication failure", { skip }, async () => {
  const ctx = new nng.Context();
  const { client, url } = await pair(ctx, serverTls(), clientTls("other.pem"));
  await assert.rejects(client.dial(url), { kind: "EPEERAUTH" });
  assert.equal(client.pipeCount, 0);
  await ctx.shutdown();
});

scenario("a certificate for another name is refused", { skip }, async () => {
  const ctx = new nng.Context();
  const wrong = new nng.Tls({ ca: pem("ca.pem"), serverName: "elsewhere.example" });
  const { client, url } = await pair(ctx, serverTls(), wrong);
  await assert.rejects(client.dial(url), { kind: "EPEERAUTH" });
  await ctx.shutdown();
});

scenario("a listener that asks for a client certificate sees it", { skip }, async () => {
  const ctx = new nng.Context();
  const listening = new nng.Tls({
    ca: pem("ca.pem"),
    cert: pem("server.pem"),
    key: pem("server.key"),
    authMode: nng.AuthMode.REQUIRED,
  });
  const dialling = clientTls("ca.pem", { cert: pem("client.pem"), key: pem("client.key") });
  const { server, client, url } = await pair(ctx, listening, dialling);
  await client.dial(url);
  await client.send(bytes("who am I"));
  assert.equal(textOf(await server.recv()), "who am I");

  const [pipe] = server.pipes();
  assert.equal(pipe.role, "listen");
  assert.equal(pipe.tlsVerified, true);
  assert.equal(pipe.tlsCommonName, CLIENT_SUBJECT);
  await ctx.shutdown();
});

scenario("a dialler with no certificate is refused where one is required", { skip }, async () => {
  const ctx = new nng.Context();
  const listening = new nng.Tls({
    ca: pem("ca.pem"),
    cert: pem("server.pem"),
    key: pem("server.key"),
    authMode: nng.AuthMode.REQUIRED,
  });
  const { server, client, url } = await pair(ctx, listening, clientTls());
  await assert.rejects(client.dial(url), (refused) => {
    assert.ok(refused instanceof nng.NngError);
    assert.match(refused.message, /CertificateRequired/);
    return true;
  });
  assert.equal(server.pipeCount, 0);
  assert.equal(client.pipeCount, 0);
  await ctx.shutdown();
});

scenario("a listener with no certificate is refused when it listens", { skip }, async () => {
  const ctx = new nng.Context();
  const bare = new nng.RepSocket(ctx, new nng.SocketOptions({ tls: new nng.Tls({ authMode: nng.AuthMode.NONE }) }));
  await assert.rejects(bare.listen("tls+tcp://127.0.0.1:0"), { kind: "EINVAL" });
  await ctx.shutdown();
});

scenario("the terms are read from paths, keys and certificates as objects", { skip }, async () => {
  // Paths (a string or a file: URL) are read when the Tls is built, so a
  // missing file fails at the line that named it; certificate and key
  // objects of node:crypto are PEM by another name.
  const { X509Certificate, createPrivateKey } = await import("node:crypto");
  assert.deepEqual(new nng.Tls({ ca: files["ca.pem"] }).ca, pem("ca.pem"));
  assert.deepEqual(new nng.Tls({ ca: pathToFileURL(files["ca.pem"]) }).ca, pem("ca.pem"));
  assert.throws(() => new nng.Tls({ ca: join(mkdtempSync(join(tmpdir(), "weida-nng-")), "missing.pem") }), {
    code: "ENOENT",
  });
  const dir = mkdtempSync(join(tmpdir(), "weida-nng-"));
  writeFileSync(join(dir, "both.pem"), Buffer.concat([pem("ca.pem"), pem("other.pem")]));
  assert.equal(new TextDecoder().decode(new nng.Tls({ ca: join(dir, "both.pem") }).ca).split("BEGIN CERTIFICATE").length - 1, 2);

  const ctx = new nng.Context();
  const listening = new nng.Tls({
    authMode: nng.AuthMode.NONE,
    cert: new X509Certificate(pem("server.pem")),
    key: createPrivateKey(pem("server.key")),
  });
  const dialling = new nng.Tls({ ca: files["ca.pem"], serverName: "localhost" });
  const { server, client, url } = await pair(ctx, listening, dialling);
  await client.dial(url);
  await client.send(bytes("from objects"));
  assert.equal(textOf(await server.recv()), "from objects");
  await ctx.shutdown();
});
