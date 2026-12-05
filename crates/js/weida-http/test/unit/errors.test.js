// The 14 variants of the Rust `Error` as the kinds of one error class: the
// family, the mapping from what the library recorded, and the fields every
// error carries. The Python package's tests/unit/test_errors.py, where a
// class there is a `kind` here (docs/libraries/http-js.md section 7).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as http from "../../lib/index.js";
import native from "../../lib/native.js";
import { WeidaError } from "../../lib/shared/errors.js";

const C = http.CONSTANTS;

// The Rust `Error` variants, by the kind that carries each, in the library's
// code order (docs/c/http.md: codes 1 to 14).
const VARIANTS = [
  "Io",
  "Runtime",
  "DecodeError",
  "EncodeError",
  "Tls",
  "Timeout",
  "ProtocolError",
  "Reset",
  "GoingAway",
  "ConnectionClosed",
  "TooLarge",
  "Unsupported",
  "Configuration",
  "InvalidUrl",
];

// What the C ABI adds: its own codes (R9).
const ABI = ["InvalidArgument", "Closed", "Panic", "Interrupted"];

const STATUS = Object.entries(C).filter(([name]) => /^WEIDA_HTTP_E[A-Z_]+$/.test(name));

/** The error the library would report for `code` with these record values
 * (Python's `_errors.build`). */
function build(code, message = "why", { condition = null, osCode = null, reason = null, max = null } = {}) {
  return native.errorWith(code, message, condition, osCode, reason, max);
}

test("the family is the 14 variants and the abi codes", () => {
  const kinds = new Set(STATUS.map(([, code]) => build(code).kind));
  assert.deepEqual([...kinds].sort(), [...VARIANTS, ...ABI].sort());
});

test("every kind carries its name and nothing it does not have", () => {
  for (const [name, code] of STATUS) {
    const raised = build(code, "why");
    assert.ok(raised instanceof http.HttpError, name);
    assert.ok(raised instanceof WeidaError, "the base every weida package's error shares");
    assert.ok(raised instanceof Error);
    assert.equal(raised.name, "HttpError");
    assert.equal(raised.code, name);
    assert.equal(raised.errno, code);
    assert.equal(raised.message, "why");
    assert.equal(raised.condition, null);
    assert.equal(raised.osCode, null);
    assert.equal(raised.reasonCode, null);
    assert.equal(raised.max, null);
  }
});

test("every code of the header has a kind", () => {
  const codes = STATUS.map(([, code]) => code);
  assert.deepEqual(
    codes.filter((code) => code < 100).sort((a, b) => a - b),
    Array.from({ length: 14 }, (_, i) => i + 1),
  );
  for (const [name, code] of STATUS) {
    assert.notEqual(build(code).kind, "HttpError", name);
  }
});

test("a code is its kind", () => {
  for (const [constant, kind] of [
    ["EIO", "Io"],
    ["ETIMEOUT", "Timeout"],
    ["EPROTOCOL", "ProtocolError"],
    ["ERESET", "Reset"],
    ["EGOING_AWAY", "GoingAway"],
    ["ECONNECTION_CLOSED", "ConnectionClosed"],
    ["ETOO_LARGE", "TooLarge"],
    ["EUNSUPPORTED", "Unsupported"],
    ["ECONFIGURATION", "Configuration"],
    ["EINVALID_URL", "InvalidUrl"],
    // The caller's own wait giving up is what Timeout means to a caller.
    ["EAGAIN", "Timeout"],
    ["EINTR", "Interrupted"],
    ["EINVAL", "InvalidArgument"],
    ["ECLOSED", "Closed"],
    ["EPANIC", "Panic"],
  ]) {
    assert.equal(build(C[`WEIDA_HTTP_${constant}`]).kind, kind, constant);
  }
});

test("a code the header does not have is the base and says so", () => {
  const failed = build(77, "unheard of");
  assert.equal(failed.kind, "HttpError");
  assert.equal(failed.code, null);
  assert.equal(failed.errno, 77);
  assert.equal(failed.message, "unheard of");
});

test("an io failure keeps the os error and only an io failure", () => {
  const failed = build(C.WEIDA_HTTP_EIO, "refused", { osCode: 111 });
  assert.equal(failed.kind, "Io");
  assert.equal(failed.osCode, 111);
  assert.equal(build(C.WEIDA_HTTP_ETIMEOUT, "x", { osCode: 111 }).osCode, null);
});

test("a reset keeps the code and a too large the cap", () => {
  const reset = build(C.WEIDA_HTTP_ERESET, "reset", { reason: 8 });
  assert.equal(reset.kind, "Reset");
  assert.equal(reset.reasonCode, 8);
  const large = build(C.WEIDA_HTTP_ETOO_LARGE, "too large", { max: 4 });
  assert.equal(large.kind, "TooLarge");
  assert.equal(large.max, 4);
  assert.equal(build(C.WEIDA_HTTP_ETOO_LARGE, "x", { max: 2n ** 62n }).max, 2n ** 62n, "past a safe integer");
  assert.equal(build(C.WEIDA_HTTP_EIO, "x", { reason: 8, max: 4 }).reasonCode, null);
});

test("the condition is kept", () => {
  const failed = build(C.WEIDA_HTTP_ETIMEOUT, "slow", { condition: "the TCP connect" });
  assert.equal(failed.condition, "the TCP connect");
});

test("every status code is an HttpError carrying its R9 name and description", () => {
  for (const [name, value] of STATUS) {
    const error = native.error(-value);
    assert.ok(error instanceof http.HttpError, name);
    assert.equal(error.code, name);
    assert.equal(error.errno, value);
    assert.equal(error.message, http.strerror(value));
  }
  assert.equal(http.strerror(9999), "unknown error");
});

test("a url the library refuses names the rule", () => {
  assert.throws(
    () => new http.Url("ftp://example.test/"),
    (error) => error instanceof http.HttpError && error.kind === "InvalidUrl" && error.message !== "",
  );
});

test("an abi code reads no record", () => {
  // An earlier failure of this thread must not leak into a code that
  // records nothing.
  assert.throws(() => new http.Url("ftp://example.test/"), { kind: "InvalidUrl" });
  const failed = native.error(C.WEIDA_HTTP_ECLOSED);
  assert.equal(failed.kind, "Closed");
  assert.doesNotMatch(failed.message, /ftp/);
  assert.equal(failed.condition, null);
});

test("a string with an interior null byte never reaches the library intact", () => {
  assert.throws(() => native.urlParse("http://a\0b/"), { kind: "InvalidArgument" });
});

test("a dropped object is closed", async () => {
  const client = new http.Client(null, { context: new http.Context({ workerThreads: 1 }) });
  client.drop();
  await assert.rejects(client.request("GET", "http://127.0.0.1:1/"), { kind: "Closed", code: "WEIDA_HTTP_ECLOSED" });
});
