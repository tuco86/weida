// weida and weida-native-full in the project that holds every package of
// crates/js (crates/js/shared/combine.mjs): weida opens the libweida_full
// of weida-native-full (the loader rule, plans/protocol-libraries/README.md
// section 1) and works over it, a round trip over an in-process bus. On
// Linux, under node and bun, the process maps no other weida library; Deno
// lets a script read /proc/self only with --allow-all, more than the
// package needs, so its run checks the rest. That weida and a protocol
// package share the one library is each protocol package's combination.mjs
// (crates/js/weida-mqtt/combination.mjs).
//
// Usage: WEIDA_WORKSPACE_VERSION=<version> node|bun <name>.combination.mjs
//        deno run --allow-read --allow-env --allow-ffi <name>.combination.mjs
// in the project combine.mjs installed.
import { readFileSync, realpathSync } from "node:fs";
import { basename } from "node:path";
import process from "node:process";
import * as weida from "weida";
import * as full from "weida-native-full";

const runtimeName = globalThis.Deno ? "deno" : globalThis.Bun ? "bun" : "node";
const expected = process.env.WEIDA_WORKSPACE_VERSION;
if (!expected || full.version !== expected) {
  throw new Error(`weida-native-full is ${full.version}, the workspace ${expected}`);
}
const path = full.libraryPath();
if (weida.libraryPath() !== path || weida.version() !== expected) {
  throw new Error(`weida opened ${weida.libraryPath()} at ${weida.version()}, not ${path} at ${expected}`);
}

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
  const reply = await request.reply({ contentType: "text/plain" });
  await reply.writeAll(body.payload.toReversed());
  await reply.finish().delivered();
})();
const message = await (await requester.request("ping")).collect(1024);
await served;
const text = new TextDecoder().decode(message.payload);
if (text !== "gnip") {
  throw new Error(`unexpected reply ${JSON.stringify(text)}`);
}
for (const handle of [requester, replier, binding, listener]) {
  handle.drop();
}
await runtime.shutdown();

if (process.platform === "linux" && !globalThis.Deno) {
  const mapped = new Set(
    readFileSync("/proc/self/maps", "utf8")
      .split("\n")
      .map((line) => line.trim().split(/\s+/).slice(5).join(" "))
      .filter((file) => /^libweida.*\.so$/.test(basename(file))),
  );
  if (mapped.size !== 1 || !mapped.has(realpathSync(path))) {
    throw new Error(`the process maps ${[...mapped].join(", ")}, not only ${realpathSync(path)}`);
  }
}
console.log(`combination: ok (${runtimeName}) weida opened ${path}`);
