// libweida_full, weida and every protocol library (mqtt, amqp, nats, nng,
// zmq, http) in one native library, with no JavaScript but the path to it.
// The loader of each weida package (crates/js/shared/lib/load.js) opens it
// instead of the package's own library when this package resolves from there
// at exactly that package's version. CommonJS, so that loader reads it with a
// synchronous require.
"use strict";

const { join } = require("node:path");
const { version } = require("../package.json");

const file =
  process.platform === "win32"
    ? "weida_full.dll"
    : process.platform === "darwin"
      ? "libweida_full.dylib"
      : "libweida_full.so";

/** The absolute path of this platform's libweida_full inside this package. */
function libraryPath() {
  return join(__dirname, "..", "prebuilds", `${process.platform}-${process.arch}`, file);
}

module.exports = { libraryPath, version };
