// Options, limits and TLS terms: every refusal at construction. The Python
// package's tests/unit/test_options.py.
import assert from "node:assert/strict";
import { test } from "node:test";
import { pathToFileURL } from "node:url";

import * as http from "../../lib/index.js";

const { ClientOptions, ClientTls, Limits, Protocol, ServerOptions, ServerTls } = http;
const pem = (text) => new TextEncoder().encode(text);
const CHAIN = pem("chain");

// ---- client options ----

test("the client defaults are the library's", () => {
  const options = new ClientOptions();
  assert.equal(options.protocol, null);
  assert.equal(options.tls, null);
  assert.equal(options.connectTimeoutMs, null);
});

test("every client setting is kept as written", () => {
  const options = new ClientOptions({
    protocol: Protocol.HTTP2,
    connectTimeoutMs: 2500,
    idleTimeoutMs: 30_000,
    maxIdlePerOrigin: 2,
    maxResolvedAddresses: 4,
    streamWindow: 65535,
    connectionWindow: 131070,
    limits: new Limits({ maxFields: 16 }),
  });
  assert.equal(options.protocol, "http2");
  assert.deepEqual([options.connectTimeoutMs, options.idleTimeoutMs], [2500, 30_000]);
  assert.deepEqual([options.maxIdlePerOrigin, options.maxResolvedAddresses], [2, 4]);
  assert.deepEqual([options.streamWindow, options.connectionWindow], [65535, 131070]);
  assert.equal(options.limits.maxFields, 16);
});

test("the library refuses client options that cannot work, naming the option", () => {
  for (const [setting, name] of [
    [{ maxResolvedAddresses: 0 }, "max_resolved_addresses"],
    [{ streamWindow: 0 }, "stream_window"],
    [{ connectionWindow: 0 }, "connection_window"],
    [{ streamWindow: 2 ** 31 }, "stream_window"],
  ]) {
    assert.throws(
      () => new ClientOptions(setting),
      (error) => error.kind === "Configuration" && error.message.includes(name),
      name,
    );
  }
});

test("the limits are validated with the options", () => {
  assert.throws(() => new ClientOptions({ limits: new Limits({ maxFrameSize: 100 }) }), { kind: "Configuration" });
  assert.throws(() => new ServerOptions({ limits: new Limits({ maxFrameSize: 2 ** 24 }) }), { kind: "Configuration" });
  new ClientOptions({ limits: new Limits({ maxFrameSize: 16384 }) });
  new ClientOptions({ limits: new Limits({ maxFrameSize: 2 ** 24 - 1 }) });
});

test("a value of the wrong kind or range is refused where it is written", () => {
  for (const [setting, error] of [
    [{ protocol: 2 }, TypeError],
    [{ protocol: "h2" }, RangeError],
    [{ tls: "ca.pem" }, TypeError],
    [{ limits: { maxFields: 1 } }, TypeError],
    [{ connectTimeoutMs: "soon" }, TypeError],
    [{ connectTimeoutMs: -1 }, RangeError],
    [{ connectTimeoutMs: Number.POSITIVE_INFINITY }, RangeError],
    [{ maxIdlePerOrigin: -1 }, RangeError],
    [{ maxIdlePerOrigin: 1.5 }, TypeError],
    [{ streamWindow: 2 ** 32 }, RangeError],
    [{ connect_timeout: 1 }, TypeError],
  ]) {
    assert.throws(() => new ClientOptions(setting), error, JSON.stringify(setting));
  }
});

test("verifying with no anchor is refused where the options are built", () => {
  assert.throws(
    () => new ClientOptions({ tls: new ClientTls() }),
    (error) => error.kind === "Tls" && error.message !== "",
  );
});

test("no verification needs no anchor", () => {
  new ClientOptions({ tls: new ClientTls({ verify: false }) });
});

test("options are immutable", () => {
  const options = new ClientOptions();
  assert.throws(() => {
    options.protocol = Protocol.HTTP1;
  }, TypeError);
});

// ---- server options ----

test("every server setting is kept as written", () => {
  const options = new ServerOptions({
    maxConnections: 10,
    acceptQueue: 2,
    maxConcurrentStreams: 50,
    headerTimeoutMs: 1500,
    idleTimeoutMs: 20_000,
    closeTimeoutMs: 500,
    streamWindow: 65535,
    connectionWindow: 131070,
  });
  assert.deepEqual([options.maxConnections, options.acceptQueue, options.maxConcurrentStreams], [10, 2, 50]);
  assert.deepEqual([options.headerTimeoutMs, options.idleTimeoutMs, options.closeTimeoutMs], [1500, 20_000, 500]);
  assert.deepEqual([options.streamWindow, options.connectionWindow], [65535, 131070]);
});

test("the library refuses server options that cannot work, naming the option", () => {
  for (const [setting, name] of [
    [{ maxConnections: 0 }, "max_connections"],
    [{ acceptQueue: 0 }, "accept_queue"],
    [{ maxConcurrentStreams: 0 }, "max_concurrent_streams"],
    [{ streamWindow: 0 }, "stream_window"],
  ]) {
    assert.throws(
      () => new ServerOptions(setting),
      (error) => error.kind === "Configuration" && error.message.includes(name),
      name,
    );
  }
});

test("a server takes only its own options", () => {
  const context = new http.Context({ workerThreads: 1 });
  assert.throws(() => new http.Server(new ClientOptions(), { context }), TypeError);
  assert.throws(() => new http.Client(new ServerOptions(), { context }), TypeError);
  context.drop();
});

// ---- limits ----

test("the default is null for every bound", () => {
  const limits = new Limits();
  assert.deepEqual(
    [limits.maxHeadBytes, limits.maxFields, limits.maxChunkLine, limits.maxFrameSize],
    [null, null, null, null],
  );
});

test("a bound is a count", () => {
  assert.equal(new Limits({ maxHeadBytes: 1024 }).maxHeadBytes, 1024);
  assert.equal(new Limits({ maxHeadBytes: 2n ** 60n }).maxHeadBytes, 2n ** 60n, "a BigInt past a safe integer");
  assert.throws(() => new Limits({ maxFields: -1 }), RangeError);
  assert.throws(() => new Limits({ maxFields: "many" }), TypeError);
  assert.throws(() => new Limits({ maxFrameSize: 2 ** 32 }), RangeError);
});

// ---- TLS ----

test("client terms check their kinds", () => {
  new ClientTls({ ca: pem("pem") });
  // An absolute file: URL of this platform (a drive letter on Windows); the
  // file is read when the options are built, not here.
  new ClientTls({ ca: ["a.pem", pem("pem"), pathToFileURL("a.pem")] });
  assert.throws(() => new ClientTls({ ca: 1 }), TypeError);
  assert.throws(() => new ClientTls({ ca: [1] }), TypeError);
  assert.throws(() => new ClientTls({ ca: pem("pem"), identity: pem("chain") }), TypeError);
  assert.throws(() => new ClientTls({ ca: pem("pem"), identity: { cert: "chain", key: pem("key") } }), TypeError);
  assert.throws(() => new ClientTls({ ca: pem("pem"), identity: { cert: CHAIN } }), TypeError);
});

test("anchors that are not pem are refused when the options are built", () => {
  assert.throws(() => new ClientOptions({ tls: new ClientTls({ ca: pem("this is not PEM") }) }), { kind: "Tls" });
});

test("an anchor file is read when the options are built", () => {
  assert.throws(
    () => new ClientOptions({ tls: new ClientTls({ ca: "/nonexistent/ca.pem" }) }),
    (error) => error.kind === "Tls" && error.message.includes("/nonexistent/ca.pem"),
  );
});

test("server terms check their kinds", () => {
  assert.throws(() => new ServerTls("identity"), TypeError);
  assert.throws(() => new ServerTls({ cert: CHAIN, key: "key" }), TypeError);
  assert.throws(() => new ServerTls({ cert: CHAIN, key: pem("key") }, { clientAuth: 2 }), TypeError);
  assert.throws(() => new ServerTls({ cert: CHAIN, key: pem("key") }, { clientAuth: "always" }), RangeError);
  assert.throws(() => new ServerTls({ cert: CHAIN, key: pem("key") }, { clientCa: [1] }), TypeError);
  const terms = new ServerTls({ cert: CHAIN, key: pem("key") }, { clientCa: pem("ca"), clientAuth: "required" });
  assert.equal(terms.clientAuth, http.ClientAuth.REQUIRED);
  assert.deepEqual(terms.clientCa, [pem("ca")]);
});

test("terms have no server name", () => {
  // The name the certificate must carry is the host of each URL.
  assert.equal("serverName" in new ClientTls({ verify: false }), false);
  assert.throws(() => new ClientTls({ ca: pem("pem"), serverName: "example.test" }), TypeError);
});
