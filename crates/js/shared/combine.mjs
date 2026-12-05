// The combination (plans/protocol-libraries/WP-40, step 5): every package of
// crates/js packed at the workspace version and installed from its tarball
// into one fresh project, offline, where each package's combination.mjs runs
// under node, bun and deno with PATH reduced as package.mjs does. There every
// addon must open the one libweida_full of weida-native-full.
//
// Until the protocol packages exist (WP-40 phase B), `weida-twin`, weida
// packed a second time under another name, stands in for a second package
// with an addon: its weida.node is a second file and so a second addon in the
// process, which must open the same libweida_full as weida's
// (weida-js/combination.mjs). A protocol package joins by being a directory
// of crates/js with its own combination.mjs.
//
// Needs every package's prebuilds/ (its build.sh, build.ps1) first. The
// tarballs stay in $CARGO_TARGET_DIR/npm.
//
// Usage: node crates/js/shared/combine.mjs
import { copyFileSync, existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";

import {
  checkShared,
  hasAddon,
  install,
  installed,
  pack,
  root,
  runEverywhere,
  withFresh,
  workspaceVersion,
} from "./tools.mjs";

const js = join(root, "crates", "js");
const packages = readdirSync(js, { withFileTypes: true })
  .filter((entry) => entry.isDirectory() && existsSync(join(js, entry.name, "package.json")))
  .map((entry) => {
    const dir = join(js, entry.name);
    return { dir, name: JSON.parse(readFileSync(join(dir, "package.json"), "utf8")).name };
  });
const weida = packages.find((p) => p.name === "weida");
const version = workspaceVersion();
const tarballs = [...packages.map((p) => pack(p.dir, version)), pack(weida.dir, version, "weida-twin")];

withFresh("weida-js-combination-", (project) => {
  install(project, tarballs);
  for (const { dir, name } of [...packages, { dir: weida.dir, name: "weida-twin" }]) {
    const found = installed(project, name).version;
    if (found !== version) {
      throw new Error(`the installed ${name} is ${found}, not the workspace version ${version}`);
    }
    if (hasAddon(dir)) {
      checkShared(join(project, "node_modules", name, "lib"));
    }
  }
  for (const { dir, name } of packages) {
    if (existsSync(join(dir, "combination.mjs"))) {
      const script = `${name}.combination.mjs`;
      copyFileSync(join(dir, "combination.mjs"), join(project, script));
      runEverywhere(script, [], project, { WEIDA_WORKSPACE_VERSION: version });
    }
  }
});
console.log(`${packages.map((p) => p.name).join(", ")} and weida-twin share one libweida_full`);
