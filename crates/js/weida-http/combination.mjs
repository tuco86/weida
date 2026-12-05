// weida, weida-http and weida-native-full in the project that holds every
// package of crates/js (crates/js/shared/combine.mjs): both addons open the
// one libweida_full of weida-native-full (the loader rule,
// plans/protocol-libraries/README.md section 1), `weida/http` is this
// package, and both work over the library at once: weida's round trip over
// an in-process bus while an HTTP request of this package's client waits on
// its own server, each package's waiter thread running.
//
// That the two share one instance of the library is proven by what the
// process maps: exactly one weida library, libweida_full, under node on
// every platform (process.report's shared objects) and under bun on Linux
// (/proc/self/maps). Deno reads neither without --allow-sys or --allow-all,
// more than the packages need, so its run checks the rest.
//
// Usage: WEIDA_WORKSPACE_VERSION=<version> node|bun <name>.combination.mjs
//        deno run --allow-read --allow-env --allow-ffi <name>.combination.mjs
// in the project combine.mjs installed.
import { readFileSync, realpathSync } from "node:fs";
import { basename } from "node:path";
import process from "node:process";
import * as weida from "weida";
import * as viaWeida from "weida/http";
import * as http from "weida-http";
import * as full from "weida-native-full";

const runtimeName = globalThis.Deno ? "deno" : globalThis.Bun ? "bun" : "node";
const expected = process.env.WEIDA_WORKSPACE_VERSION;
if (!expected || full.version !== expected) {
  throw new Error(`weida-native-full is ${full.version}, the workspace ${expected}`);
}
const path = full.libraryPath();
for (const [name, pkg] of [
  ["weida", weida],
  ["weida-http", http],
]) {
  if (pkg.libraryPath() !== path || pkg.version() !== expected) {
    throw new Error(`${name} opened ${pkg.libraryPath()} at ${pkg.version()}, not ${path} at ${expected}`);
  }
}
if (viaWeida.Client !== http.Client || viaWeida.libraryPath() !== path) {
  throw new Error("weida/http is not the weida-http package");
}

// Both packages at work at once: the HTTP request is held by its server
// until weida's round trip is done.
const context = new http.Context({ workerThreads: 1 });
const server = new http.Server(null, { context });
const client = new http.Client(null, { context });
const address = await server.bindTcp("127.0.0.1:0");
const asked = client.request("GET", `http://127.0.0.1:${address.port}/held`);
const exchange = await server.accept();

const bus = `combination-${crypto.randomUUID()}`;
const runtime = weida.Runtime.owned();
const listener = runtime.listener();
const binding = listener.bindInproc(bus);
const replier = listener.replier("/echo");
const requester = runtime.requester(new weida.ClientTls(new weida.Trust()));
await requester.connect(`weida+inproc://${bus}/echo`);
const served = (async () => {
  const request = await replier.accept();
  const body = await request.takeBody().collect(1024);
  const reply = await request.reply();
  await reply.writeAll(body.payload.toReversed());
  await reply.finish().delivered();
})();
const message = await (await requester.request("ping")).collect(1024);
await served;
const text = new TextDecoder().decode(message.payload);
if (text !== "gnip") {
  throw new Error(`unexpected reply ${JSON.stringify(text)}`);
}

await exchange.respond(200, { body: new TextEncoder().encode(exchange.path) });
exchange.drop();
const answer = await asked;
const answered = new TextDecoder().decode(await answer.read(1024));
if (answer.status !== 200 || answered !== "/held") {
  throw new Error(`the HTTP request ended with ${answer.status} ${answered}`);
}
for (const handle of [requester, replier, binding, listener]) {
  handle.drop();
}
await runtime.shutdown();
await server.close();
for (const handle of [client, server, context]) {
  handle.drop();
}

/** The weida libraries among the shared objects `files`, real paths. */
function weidaLibraries(files) {
  return new Set(
    files.filter((file) => /^(lib)?weida\w*\.(so|dylib|dll)$/i.test(basename(file))).map((file) => realpathSync(file)),
  );
}

let mapped = null;
if (runtimeName === "node") {
  mapped = weidaLibraries(process.report.getReport().sharedObjects);
} else if (runtimeName === "bun" && process.platform === "linux") {
  mapped = weidaLibraries(
    readFileSync("/proc/self/maps", "utf8")
      .split("\n")
      .map((line) => line.trim().split(/\s+/).slice(5).join(" "))
      .filter((file) => file.startsWith("/")),
  );
}
const real = realpathSync(path);
const same = (a, b) => (process.platform === "win32" ? a.toLowerCase() === b.toLowerCase() : a === b);
if (mapped !== null && (mapped.size !== 1 || !same([...mapped][0], real))) {
  throw new Error(`the process maps ${[...mapped].join(", ")}, not only ${real}`);
}
console.log(
  `combination: ok (${runtimeName}) weida and weida-http share ${path}${mapped === null ? "" : ", the one weida library mapped"}`,
);
