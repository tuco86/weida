// Packs a package of crates/js and proves the tarball works with no Rust
// toolchain present: it is packed at the workspace version (tools.mjs, pack),
// installs offline into a fresh empty project at that version, its shared
// copies equal crates/js/shared/lib, and the package's smoke.mjs runs there
// under node, bun and deno with PATH reduced to the three runtimes and the
// system's own directories: once per smoke argument given, once with none
// given. The smoke finds the workspace version in WEIDA_WORKSPACE_VERSION.
//
// Needs the package's prebuilds/ (its build.sh, build.ps1) first; packs every
// prebuild present. The tarball stays in $CARGO_TARGET_DIR/npm.
//
// Usage: node crates/js/shared/package.mjs <package-dir> [<smoke argument>...]
import { copyFileSync, existsSync, readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import process from "node:process";

import { checkShared, install, installed, pack, runEverywhere, withFresh, workspaceVersion } from "./tools.mjs";

const [dirArg, ...smokeArgs] = process.argv.slice(2);
if (!dirArg) {
  console.error("usage: node package.mjs <package-dir> [<smoke argument>...]");
  process.exit(2);
}
const dir = resolve(dirArg);
const { name } = JSON.parse(readFileSync(join(dir, "package.json"), "utf8"));
const version = workspaceVersion();
const tarball = pack(dir, version);

withFresh("weida-js-package-", (project) => {
  install(project, [tarball]);
  const found = installed(project, name).version;
  if (found !== version) {
    throw new Error(`the installed ${name} is ${found}, not the workspace version ${version}`);
  }
  const lib = join(project, "node_modules", name, "lib");
  if (existsSync(join(lib, "shared"))) {
    checkShared(lib);
  }
  copyFileSync(join(dir, "smoke.mjs"), join(project, "smoke.mjs"));
  const env = { WEIDA_WORKSPACE_VERSION: version };
  for (const args of smokeArgs.length > 0 ? smokeArgs.map((a) => [a]) : [[]]) {
    runEverywhere("smoke.mjs", args, project, env);
  }
});
console.log(`${name} ${version} runs from its tarball under node, bun and deno: ${tarball}`);
