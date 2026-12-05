// Which native library a package opens, and its addon over it
// (plans/protocol-libraries/README.md section 1, "the loader rule"): the
// libweida_full of `weida-native-full` when that package resolves from this
// one at exactly the version the addon was built for, else the library the
// package bundles beside its addon. A weida-native-full of another version
// is ignored, not an error; the addon's `load` refuses a library that reports
// another version than its own, naming both.
//
// One source in crates/js/shared/lib, copied into each package's lib/shared/
// (crates/js/shared/README.md). It imports nothing from the package; each
// package's lib/native.js calls `loadAddon` before anything else runs.
import { existsSync } from "node:fs";
import { createRequire } from "node:module";
import { join } from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";

/** The prebuilds/ directory of this platform: Node's platform-arch. */
export const target = `${process.platform}-${process.arch}`;

/** The file of the native library `stem` (cargo's lib name: weida,
 * weida_<p>, weida_full) on `platform`. */
export function libraryFile(stem, platform = process.platform) {
  if (platform === "win32") {
    return `${stem}.dll`;
  }
  if (platform === "darwin") {
    return `lib${stem}.dylib`;
  }
  return `lib${stem}.so`;
}

/**
 * The library file to open: `weida-native-full`'s `libraryPath()` when
 * `require` (the package's own, so resolution starts at the package) finds
 * weida-native-full at exactly `version`, else `own`.
 */
export function choose(require, version, own) {
  let manifest;
  try {
    manifest = require("weida-native-full/package.json");
  } catch (error) {
    if (error?.code === "MODULE_NOT_FOUND") {
      return own;
    }
    throw error;
  }
  if (manifest.version !== version) {
    return own;
  }
  return require("weida-native-full").libraryPath();
}

/**
 * Loads the addon `<stem>.node` of this platform from the package's
 * prebuilds/ (beside lib/, where `base`, the URL of the package's
 * lib/native.js, sits) and has it open the library `choose` names: its own
 * `lib<stem>` beside it, or libweida_full. Returns the addon and the path of
 * the library it opened.
 */
export function loadAddon(base, stem) {
  const require = createRequire(base);
  const dir = fileURLToPath(new URL(`../prebuilds/${target}/`, base));
  const addon = join(dir, `${stem}.node`);
  if (!existsSync(addon)) {
    throw new Error(
      `${stem}: no addon for ${target}: ${addon} does not exist; the package carries linux-x64, linux-arm64, darwin-arm64 and win32-x64, and build.sh (build.ps1 on Windows) builds one from source`,
    );
  }
  const native = require(addon);
  const libraryPath = choose(require, native.VERSION, join(dir, libraryFile(stem)));
  native.load(libraryPath);
  return { native, libraryPath };
}
