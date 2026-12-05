// What weida-native-full must do under each runtime, from its installed
// tarball: carry the workspace version and name this platform's
// libweida_full by an absolute path that exists. Under Bun and Deno, which
// open a library by path (Node has no FFI; the combination test opens the
// library under Node through weida), the library loads and reports that
// version for weida and for every protocol.
//
// Usage: WEIDA_WORKSPACE_VERSION=<version> node smoke.mjs
//        WEIDA_WORKSPACE_VERSION=<version> bun smoke.mjs
//        WEIDA_WORKSPACE_VERSION=<version> deno run --allow-read --allow-env --allow-ffi smoke.mjs
// package.sh (package.ps1) runs it in a fresh project holding the tarball.
import { existsSync } from "node:fs";
import { createRequire } from "node:module";
import { isAbsolute } from "node:path";
import process from "node:process";
import { libraryPath, version } from "weida-native-full";

const runtime = globalThis.Deno ? "deno" : globalThis.Bun ? "bun" : "node";
const expected = process.env.WEIDA_WORKSPACE_VERSION;
const manifest = createRequire(import.meta.url)("weida-native-full/package.json");
if (!expected || version !== expected || manifest.version !== expected) {
  throw new Error(`version ${version}, package.json ${manifest.version}, workspace ${expected}`);
}
const path = libraryPath();
if (!isAbsolute(path) || !existsSync(path)) {
  throw new Error(`libraryPath() is ${path}, which is no absolute path of a file`);
}

const prefixes = ["weida", "weida_mqtt", "weida_amqp", "weida_nats", "weida_nng", "weida_zmq", "weida_http"];
let versions = null;
if (runtime === "bun") {
  const { dlopen, FFIType } = await import("bun:ffi");
  const symbols = Object.fromEntries(prefixes.map((p) => [`${p}_version`, { args: [], returns: FFIType.cstring }]));
  const library = dlopen(path, symbols);
  versions = prefixes.map((p) => String(library.symbols[`${p}_version`]()));
} else if (runtime === "deno") {
  const symbols = Object.fromEntries(prefixes.map((p) => [`${p}_version`, { parameters: [], result: "pointer" }]));
  const library = Deno.dlopen(path, symbols);
  versions = prefixes.map((p) => Deno.UnsafePointerView.getCString(library.symbols[`${p}_version`]()));
}
if (versions !== null && versions.some((v) => v !== version)) {
  throw new Error(`${path} reports ${prefixes.map((p, i) => `${p} ${versions[i]}`).join(", ")}, not ${version}`);
}
console.log(
  `weida-native-full smoke: ok (${runtime}) ${version} ${path}${versions === null ? "" : `, ${prefixes.join(" ")} report it`}`,
);
