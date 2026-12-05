// weida, weida-nng and weida-native-full in the project that holds every
// package of crates/js (crates/js/shared/combine.mjs): both addons open the
// one libweida_full of weida-native-full (the loader rule,
// plans/protocol-libraries/README.md section 1), `weida/nng` is this
// package, and both work over the library at once: weida's round trip over
// an in-process bus while an NNG REQ/REP round trip runs over inproc://,
// each package's waiter thread running.
//
// That the two share one instance of the library (an NNG inproc:// name
// belongs to its context, not to weida's bus, so no round trip can cross
// them) is proven by what the process maps: exactly one weida library,
// libweida_full, under node on every platform (process.report's shared
// objects) and under bun on Linux (/proc/self/maps). Deno reads neither
// without --allow-sys or --allow-all, more than the packages need, so its
// run checks the rest.
//
// Usage: WEIDA_WORKSPACE_VERSION=<version> node|bun <name>.combination.mjs
//        deno run --allow-read --allow-env --allow-ffi <name>.combination.mjs
// in the project combine.mjs installed.
import { readFileSync, realpathSync } from "node:fs";
import { basename } from "node:path";
import process from "node:process";
import * as weida from "weida";
import * as viaWeida from "weida/nng";
import * as nng from "weida-nng";
import * as full from "weida-native-full";

const runtimeName = globalThis.Deno ? "deno" : globalThis.Bun ? "bun" : "node";
const expected = process.env.WEIDA_WORKSPACE_VERSION;
if (!expected || full.version !== expected) {
  throw new Error(`weida-native-full is ${full.version}, the workspace ${expected}`);
}
const path = full.libraryPath();
for (const [name, pkg] of [
  ["weida", weida],
  ["weida-nng", nng],
]) {
  if (pkg.libraryPath() !== path || pkg.version() !== expected) {
    throw new Error(`${name} opened ${pkg.libraryPath()} at ${pkg.version()}, not ${path} at ${expected}`);
  }
}
if (viaWeida.Context !== nng.Context || viaWeida.libraryPath() !== path) {
  throw new Error("weida/nng is not the weida-nng package");
}

// Both packages at work at once.
const encoder = new TextEncoder();
const decoder = new TextDecoder();
const context = new nng.Context({ workerThreads: 1 });
const nngServer = new nng.RepSocket(context);
const nngClient = new nng.ReqSocket(context);
await nngClient.dial(await nngServer.listen("inproc://combination"));
const nngRound = (async () => {
  const request = nngServer.recv();
  await nngClient.send(encoder.encode("nng"));
  await nngServer.send(encoder.encode(`re:${decoder.decode(await request)}`));
  return decoder.decode(await nngClient.recv());
})();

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
const text = decoder.decode(message.payload);
if (text !== "gnip") {
  throw new Error(`unexpected reply ${JSON.stringify(text)}`);
}
const nngReply = await nngRound;
if (nngReply !== "re:nng") {
  throw new Error(`unexpected NNG reply ${JSON.stringify(nngReply)}`);
}
for (const handle of [requester, replier, binding, listener]) {
  handle.drop();
}
await runtime.shutdown();
nngClient.drop();
nngServer.drop();
await context.shutdown();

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
  `combination: ok (${runtimeName}) weida and weida-nng share ${path}${mapped === null ? "" : ", the one weida library mapped"}`,
);
