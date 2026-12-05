// The loader rule (plans/protocol-libraries/README.md section 1) of
// lib/load.js, over a stand-in for the package's require: no I/O.
import assert from "node:assert/strict";
import { test } from "node:test";

import { choose, libraryFile } from "../lib/load.js";

/** A require that knows `modules` by specifier and fails on any other the
 * way Node's does when a package is not installed. */
function requireOf(modules) {
  return (specifier) => {
    if (Object.hasOwn(modules, specifier)) {
      return modules[specifier];
    }
    const error = new Error(`Cannot find module '${specifier}'`);
    error.code = "MODULE_NOT_FOUND";
    throw error;
  };
}

function nativeFull(version, path) {
  return {
    "weida-native-full/package.json": { name: "weida-native-full", version },
    "weida-native-full": {
      version,
      libraryPath: () => path,
    },
  };
}

test("without weida-native-full a package opens its own library", () => {
  assert.equal(choose(requireOf({}), "0.1.0-alpha.18-dev", "/pkg/libweida.so"), "/pkg/libweida.so");
});

test("weida-native-full at the package's version supplies libweida_full", () => {
  const require = requireOf(nativeFull("0.1.0-alpha.18-dev", "/full/libweida_full.so"));
  assert.equal(choose(require, "0.1.0-alpha.18-dev", "/pkg/libweida.so"), "/full/libweida_full.so");
});

test("weida-native-full at another version is ignored, not an error", () => {
  for (const other of ["0.1.0-alpha.18", "0.1.0-alpha.17-dev", "0.1.0-alpha.19-dev"]) {
    const modules = nativeFull(other, "/full/libweida_full.so");
    modules["weida-native-full"].libraryPath = () => assert.fail("asked a mismatched package for its library");
    assert.equal(choose(requireOf(modules), "0.1.0-alpha.18-dev", "/pkg/libweida.so"), "/pkg/libweida.so");
  }
});

test("a weida-native-full that fails to resolve for another reason is not hidden", () => {
  const require = () => {
    const error = new Error("Package subpath './package.json' is not defined by \"exports\"");
    error.code = "ERR_PACKAGE_PATH_NOT_EXPORTED";
    throw error;
  };
  assert.throws(() => choose(require, "0.1.0-alpha.18-dev", "/pkg/libweida.so"), {
    code: "ERR_PACKAGE_PATH_NOT_EXPORTED",
  });
});

test("the library file follows each platform's naming", () => {
  assert.equal(libraryFile("weida_mqtt", "linux"), "libweida_mqtt.so");
  assert.equal(libraryFile("weida_mqtt", "darwin"), "libweida_mqtt.dylib");
  assert.equal(libraryFile("weida_mqtt", "win32"), "weida_mqtt.dll");
});
