// The copies of crates/js/shared/lib in a package: <package-dir>/lib/shared/,
// git-ignored there, so the one source stays here.
//
// Usage: node crates/js/shared/copies.mjs copy <package-dir>
//        node crates/js/shared/copies.mjs check <package-dir>
// `copy` writes them (build.sh and build.ps1 do, and package.mjs into what it
// packs); `check` fails unless they equal crates/js/shared/lib, file for file
// and byte for byte (the CI's check of the copies the tests ran against).
import { join, resolve } from "node:path";
import process from "node:process";

import { checkShared, copyShared } from "./tools.mjs";

const [command, dir] = process.argv.slice(2);
if (!dir || (command !== "copy" && command !== "check")) {
  console.error("usage: node copies.mjs copy|check <package-dir>");
  process.exit(2);
}
const lib = join(resolve(dir), "lib");
if (command === "copy") {
  copyShared(lib);
} else {
  checkShared(lib);
  console.log(`${join(lib, "shared")} equals crates/js/shared/lib`);
}
