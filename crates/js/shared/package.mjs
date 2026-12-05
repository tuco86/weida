// Packs a package of crates/js and proves the tarball works with no Rust
// toolchain present (tools.mjs, packageCheck): packed at the workspace
// version, it installs offline into a fresh empty project, its shared copies
// equal crates/js/shared/lib, and the package's smoke.mjs runs there under
// node, bun and deno with PATH reduced to the three runtimes and the system's
// own directories, once without an argument and once with `full`.
//
// Needs the package's prebuilds/ (its build.sh, build.ps1) first; packs every
// prebuild present. The tarball stays in $CARGO_TARGET_DIR/npm.
//
// Usage: node crates/js/shared/package.mjs <package-dir>
import { resolve } from "node:path";
import process from "node:process";

import { packageCheck } from "./tools.mjs";

const [dir] = process.argv.slice(2);
if (!dir) {
  console.error("usage: node package.mjs <package-dir>");
  process.exit(2);
}
packageCheck(resolve(dir));
