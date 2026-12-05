// What the package must do under each runtime: load the addon and its
// libweida, and make one round trip, in process without an argument and over
// QUIC with `full` (a generated identity, pinned, and a client key from
// Node's own key types, which a binding requiring any key admits); and, with
// no protocol package installed, fail each protocol subpath (`weida/mqtt`,
// ...) at import, naming the package it re-exports. The two arguments are
// the package contract's (crates/js/shared/README.md).
//
// Usage: node smoke.mjs [full]
//        bun smoke.mjs [full]
//        deno run --allow-read --allow-env --allow-ffi smoke.mjs [full]
//
// It imports the package by its name, weida: in this directory that
// is the package itself, in package.mjs's fresh project the installed
// tarball.
import { X509Certificate, createPrivateKey } from "node:crypto";
import * as weida from "weida";

const runtimeName = globalThis.Deno ? "deno" : globalThis.Bun ? "bun" : "node";
const mode = (globalThis.Deno ? Deno.args : process.argv.slice(2))[0];
if (mode !== undefined && mode !== "full") {
  throw new Error("usage: smoke.mjs [full]");
}
const transport = mode === "full" ? "quic" : "inproc";

const runtime = weida.Runtime.owned();
const listener = runtime.listener();
let binding;
let trust = new weida.Trust();
let url;
let client;
if (transport === "quic") {
  const identity = weida.Identity.generate();
  binding = await listener.bindQuic(
    "127.0.0.1:0",
    new weida.ServerTls(identity, { requireClient: "any-key" }),
  );
  trust = trust.addPin(identity.fingerprint());
  url = `weida://${identity.fingerprint()}@${binding.localAddr()}/echo`;
  const gen = weida.Identity.generate();
  const pem = new TextDecoder().decode(gen.toPem());
  const key = createPrivateKey(pem.match(/-----BEGIN PRIVATE KEY-----[\s\S]+?-----END PRIVATE KEY-----/)[0]);
  client = weida.Identity.from({ cert: gen.certificates(), key });
} else {
  const bus = `smoke-${crypto.randomUUID()}`;
  binding = listener.bindInproc(bus);
  url = `weida+inproc://${bus}/echo`;
}
const replier = listener.replier("/echo");
const requester = runtime.requester(new weida.ClientTls(trust, { identity: client }));
await requester.connect(url);

const served = (async () => {
  const request = await replier.accept();
  if (client) {
    const meta = request.meta();
    if (meta.peerFingerprint !== client.fingerprint() || !(meta.peerChain[0] instanceof X509Certificate)) {
      throw new Error(`the server did not see the client key: ${meta.peerFingerprint}`);
    }
  }
  const body = await request.takeBody().collect(1024);
  const reply = await request.reply({ contentType: "text/plain" });
  await reply.writeAll(body.payload.toReversed());
  await reply.finish().delivered();
})();

const reply = await requester.request("ping");
const message = await reply.collect(1024);
await served;
const text = new TextDecoder().decode(message.payload);
if (text !== "gnip" || message.meta.contentType !== "text/plain") {
  throw new Error(`unexpected reply ${JSON.stringify(text)} (${message.meta.contentType})`);
}
for (const handle of [requester, replier, binding, listener]) {
  handle.drop();
}
await runtime.shutdown();

for (const p of ["mqtt", "amqp", "nats", "nng", "zmq", "http"]) {
  const failure = await import(`weida/${p}`).then(
    () => new Error(`weida/${p} imported without weida-${p} installed`),
    (error) => (String(error?.message).includes(`weida-${p}`) ? null : error),
  );
  if (failure) {
    throw failure;
  }
}
console.log(`js smoke: ok (${runtimeName} ${transport}) libweida ${weida.version()}`);
