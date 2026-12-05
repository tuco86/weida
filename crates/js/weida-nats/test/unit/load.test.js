// Which native library this package opened. The loader itself
// (crates/js/shared/lib/load.js) is tested in crates/js/shared/test; this is
// what this package adds: its own name, and the version it refuses a
// library of. The Python package's tests/unit/test_load.py.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import * as nats from "../../lib/index.js";
import native from "../../lib/native.js";
import { choose, libraryFile, target } from "../../lib/shared/load.js";

test("this process follows the loader rule", () => {
  // The library opened is the full one exactly when weida-native-full
  // resolves from the package at this addon's version, whichever way the
  // environment was set up.
  const base = new URL("../../lib/native.js", import.meta.url);
  const own = join(fileURLToPath(new URL(`../../prebuilds/${target}/`, import.meta.url)), libraryFile("weida_nats"));
  assert.equal(nats.libraryPath(), choose(createRequire(base), native.VERSION, own));
});

test("the library is of this package's version", () => {
  assert.equal(nats.version(), native.VERSION);
  assert.match(nats.version(), /^\d+\.\d+\.\d+/);
});
