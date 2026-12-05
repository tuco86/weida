// The combination (plans/protocol-libraries/WP-40, step 5): every package of
// crates/js packed at the workspace version and installed from its tarball
// into one fresh project, offline, where each package's combination.mjs runs
// under node, bun and deno with PATH reduced as package.mjs does. There every
// addon must open the one libweida_full of weida-native-full.
//
// A package with an addon joins by being a directory of crates/js with its
// own combination.mjs; each protocol package's proves it shares the one
// libweida_full with weida's addon (crates/js/weida-mqtt/combination.mjs).
//
// Needs every package's prebuilds/ (its build.sh, build.ps1) first. The
// tarballs stay in $CARGO_TARGET_DIR/npm.
//
// Usage: node crates/js/shared/combine.mjs
import { copyFileSync, existsSync } from "node:fs";
import { join } from "node:path";

import {
  checkShared,
  hasAddon,
  install,
  installed,
  pack,
  packages as discover,
  runEverywhere,
  withFresh,
  workspaceVersion,
} from "./tools.mjs";

const packages = discover();
const version = workspaceVersion();
const tarballs = packages.map((p) => pack(p.dir, version));

withFresh("weida-js-combination-", (project) => {
  install(project, tarballs);
  for (const { dir, name } of packages) {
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
console.log(`${packages.map((p) => p.name).join(", ")} share one libweida_full`);
