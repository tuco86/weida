// The CI's check of every package of crates/js, by the package contract of
// crates/js/shared/README.md, so a new package needs no job edit: js_check
// of .zeughaus-ci/build.sh and js-windows-amd64.ps1 call it.
//
// First the shared loader's unit tests. Then per package, in publish order
// (tools.mjs, packages): its build (build.sh, on Windows build.ps1) from the
// native libraries in <lib-dir>; its shared copies checked when it has an
// addon; its tests (test/unit/*.test.js; on the ci tier also
// test/integration/*.test.js); its smoke.mjs under node, bun and deno in the
// package directory, without an argument (and with `full` on the ci tier);
// on the ci tier packageCheck, its tarball in a fresh project; and with
// <out-dir>, its prebuilds/<target>/ handed on as
// <out-dir>/prebuilds/<package name>/<target>/. Last, on the ci tier, the
// combination (combine.mjs).
//
// Usage: node crates/js/shared/check.mjs <default|ci> <lib-dir> [<out-dir>]
import { copyFileSync, existsSync, mkdirSync, readdirSync } from "node:fs";
import { join, resolve } from "node:path";
import process from "node:process";

import {
  checkShared,
  hasAddon,
  packageCheck,
  packages,
  run,
  runEverywhere,
  shared,
  workspaceVersion,
} from "./tools.mjs";

const [tier, libDir, outDir] = process.argv.slice(2);
if ((tier !== "default" && tier !== "ci") || !libDir) {
  console.error("usage: node check.mjs <default|ci> <lib-dir> [<out-dir>]");
  process.exit(2);
}
const ci = tier === "ci";
const target = `${process.platform}-${process.arch}`;
process.env.WEIDA_LIB_DIR = resolve(libDir);
const env = { WEIDA_WORKSPACE_VERSION: workspaceVersion() };

run(process.execPath, ["--test", "test/*.test.js"], { cwd: shared });
for (const { dir, name } of packages()) {
  console.log(`\n== package ${name} (${dir})`);
  if (process.platform === "win32") {
    run("powershell", ["-NoProfile", "-ExecutionPolicy", "Bypass", "-File", join(dir, "build.ps1")]);
  } else {
    run(join(dir, "build.sh"), []);
  }
  if (hasAddon(dir)) {
    checkShared(join(dir, "lib"));
    console.log(`${name}: lib/shared equals crates/js/shared/lib`);
  }
  const tests = ["unit", ...(ci ? ["integration"] : [])]
    .filter((t) => existsSync(join(dir, "test", t)))
    .map((t) => `test/${t}/*.test.js`);
  if (tests.length > 0) {
    run(process.execPath, ["--test", ...tests], { cwd: dir });
  }
  runEverywhere("smoke.mjs", [], dir, env);
  if (ci) {
    runEverywhere("smoke.mjs", ["full"], dir, env);
    packageCheck(dir);
  }
  if (outDir) {
    // File by file: cpSync's directory copy is refused (EACCES) in the
    // js image's output directory on linux-arm64, which cp -R wrote into.
    const from = join(dir, "prebuilds", target);
    const to = join(resolve(outDir), "prebuilds", name, target);
    mkdirSync(to, { recursive: true });
    for (const file of readdirSync(from)) {
      copyFileSync(join(from, file), join(to, file));
    }
    console.log(`handed on ${to}`);
  }
}
if (ci) {
  run(process.execPath, [join(shared, "combine.mjs")]);
}
