// weida, weida-native-full and a second package with an addon in one project
// (crates/js/shared/combine.mjs; until the protocol packages exist the second
// is weida-twin, weida under another name): both packages open the one
// libweida_full (the loader rule, plans/protocol-libraries/README.md
// section 1) and share its instance, which a round trip from weida-twin's
// requester to weida's replier proves, since the in-process buses live in
// the library. On Linux, under node and bun, the process maps no other weida
// library; Deno lets a script read /proc/self only with --allow-all, more
// than the package needs, so its run checks the rest.
//
// Usage: WEIDA_WORKSPACE_VERSION=<version> node|bun <name>.combination.mjs
//        deno run --allow-read --allow-env --allow-ffi <name>.combination.mjs
// in the project combine.mjs installed.
import { readFileSync, realpathSync } from "node:fs";
import { basename } from "node:path";
import process from "node:process";
import * as weida from "weida";
import * as full from "weida-native-full";
import * as twin from "weida-twin";

const runtimeName = globalThis.Deno ? "deno" : globalThis.Bun ? "bun" : "node";
const expected = process.env.WEIDA_WORKSPACE_VERSION;
if (!expected || full.version !== expected) {
  throw new Error(`weida-native-full is ${full.version}, the workspace ${expected}`);
}
const path = full.libraryPath();
for (const [name, pkg] of [
  ["weida", weida],
  ["weida-twin", twin],
]) {
  if (pkg.libraryPath() !== path || pkg.version() !== expected) {
    throw new Error(`${name} opened ${pkg.libraryPath()} at ${pkg.version()}, not ${path} at ${expected}`);
  }
}

// One instance: weida-twin's requester reaches weida's replier over a bus
// that exists only inside the library both opened.
const bus = `combination-${crypto.randomUUID()}`;
const runtime = weida.Runtime.owned();
const listener = runtime.listener();
const binding = listener.bindInproc(bus);
const replier = listener.replier("/echo");
const twinRuntime = twin.Runtime.owned();
const requester = twinRuntime.requester(new twin.ClientTls(new twin.Trust()));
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
await twinRuntime.shutdown();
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
console.log(`combination: ok (${runtimeName}) weida and weida-twin share ${path}`);
