// The library's failures as the kinds of one error class: the family, the
// mapping from what the library recorded, and the fields every error
// carries. The Python package's tests/unit/test_errors.py, where a class
// there is a `kind` here (docs/libraries/nats-js.md section 3).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as nats from "../../lib/index.js";
import native from "../../lib/native.js";
import { WeidaError } from "../../lib/shared/errors.js";

const C = nats.CONSTANTS;

// The variants of `weida_nats::Error`, in the library's order (codes 1 to 25).
const LIBRARY = [
  "Io",
  "Runtime",
  "Decode",
  "Encode",
  "Protocol",
  "Server",
  "AuthenticationRequired",
  "NonceMissing",
  "Signature",
  "TlsRequired",
  "TlsUnsupported",
  "Tls",
  "PayloadTooLarge",
  "ControlLineTooLong",
  "HeadersUnsupported",
  "NoResponders",
  "RequestTimeout",
  "StaleConnection",
  "HandshakeTimeout",
  "WriteTimeout",
  "ConnectionGone",
  "TooManySubscriptions",
  "TooManyPendingRequests",
  "InvalidSubject",
  "Configuration",
];

// What the C ABI adds: its own codes, by constant.
const ABI = {
  InvalidArgument: "EINVAL",
  Closed: "ECLOSED",
  Panic: "EPANIC",
  Interrupted: "EINTR",
};

// The library's own codes, below the ABI's (100 and up).
const OWN = Object.entries(C).filter(([name, value]) => /^WEIDA_NATS_E[A-Z_]+$/.test(name) && value < 100);

/** The error the library would report for `code` (Python's `_errors.build`). */
function build(code, message = "why", condition = null, max = null, osCode = 0) {
  return native.errorWith(code, message, condition, max, osCode);
}

/** The CamelCase the Python package names a constant's class by:
 * WEIDA_NATS_EAUTHENTICATION_REQUIRED -> AuthenticationRequired. */
function camel(name) {
  return name
    .slice("WEIDA_NATS_E".length)
    .split("_")
    .map((word) => word[0] + word.slice(1).toLowerCase())
    .join("");
}

test("the family is the library's enum and the abi codes", () => {
  const kinds = new Set(OWN.map(([, value]) => build(value).kind));
  for (const constant of Object.values(ABI)) {
    kinds.add(build(C[`WEIDA_NATS_${constant}`]).kind);
  }
  assert.deepEqual([...kinds].sort(), [...LIBRARY, ...Object.keys(ABI)].sort());
  assert.equal(LIBRARY.length, 25, "one kind per variant of weida_nats::Error");
});

test("a library constant is the kind of its name", () => {
  // The Python package derives its classes from these constants and fails
  // its import on a constant with no class; here the addon's table is held
  // to the header's constants.
  assert.equal(OWN.length, 25);
  for (const [name, value] of OWN) {
    const error = build(value);
    assert.equal(error.kind, camel(name), name);
    assert.equal(error.code, name);
  }
});

test("the codes are the library's declaration order", () => {
  assert.deepEqual(
    Array.from({ length: 25 }, (_, i) => build(i + 1).kind),
    LIBRARY,
  );
});

test("the two failures of request-reply are distinct kinds", () => {
  assert.notEqual(build(C.WEIDA_NATS_ENO_RESPONDERS).kind, build(C.WEIDA_NATS_EREQUEST_TIMEOUT).kind);
  assert.equal(build(C.WEIDA_NATS_ENO_RESPONDERS).kind, "NoResponders");
  assert.equal(build(C.WEIDA_NATS_EREQUEST_TIMEOUT).kind, "RequestTimeout");
});

test("an error carries its code, kind, message and record", () => {
  const error = build(C.WEIDA_NATS_EPAYLOAD_TOO_LARGE, "17 octets is above the bound");
  assert.ok(error instanceof nats.NatsError);
  assert.ok(error instanceof WeidaError, "the base every weida package's error shares");
  assert.ok(error instanceof Error);
  assert.equal(error.name, "NatsError");
  assert.equal(error.code, "WEIDA_NATS_EPAYLOAD_TOO_LARGE");
  assert.equal(error.errno, C.WEIDA_NATS_EPAYLOAD_TOO_LARGE);
  assert.equal(error.kind, "PayloadTooLarge");
  assert.equal(error.message, "17 octets is above the bound");
  assert.equal(error.condition, null);
  assert.equal(error.max, null);
  assert.equal(error.osCode, null);
});

test("every status code is a NatsError carrying its R9 name and description", () => {
  for (const [name, value] of Object.entries(C).filter(([n]) => /^WEIDA_NATS_E[A-Z_]+$/.test(n))) {
    const error = native.error(-value);
    assert.ok(error instanceof nats.NatsError, name);
    assert.equal(error.code, name);
    assert.equal(error.errno, value);
    assert.equal(error.message, nats.strerror(value));
  }
  assert.equal(nats.strerror(9999), "unknown error");
});

test("a caller's own wait giving up is a request timeout", () => {
  // EAGAIN is not the library's RequestTimeout (a window that closed) but
  // means the same to the caller of a receive that ran out of time.
  assert.equal(build(C.WEIDA_NATS_EAGAIN).kind, "RequestTimeout");
  assert.equal(build(C.WEIDA_NATS_EAGAIN).code, "WEIDA_NATS_EAGAIN");
});

test("the other abi codes", () => {
  for (const [kind, constant] of Object.entries(ABI)) {
    const error = native.error(C[`WEIDA_NATS_${constant}`]);
    assert.equal(error.kind, kind);
    assert.equal(error.code, `WEIDA_NATS_${constant}`);
  }
});

test("a code this package does not know is the base and says so", () => {
  const failed = build(4242, "from a newer library");
  assert.ok(failed instanceof nats.NatsError);
  assert.equal(failed.kind, "NatsError");
  assert.equal(failed.code, null);
  assert.equal(failed.errno, 4242);
  assert.equal(failed.message, "from a newer library");
});

test("an io failure carries the os error", () => {
  const failed = build(C.WEIDA_NATS_EIO, "refused", null, null, 111);
  assert.equal(failed.kind, "Io");
  assert.equal(failed.osCode, 111);
  assert.equal(build(C.WEIDA_NATS_ETLS, "x", null, null, 111).osCode, null, "only Io carries one");
});

test("the bound and the rule are fields", () => {
  assert.equal(build(C.WEIDA_NATS_EPAYLOAD_TOO_LARGE, "too large", null, 16).max, 16);
  assert.equal(build(C.WEIDA_NATS_EINVALID_SUBJECT, "bad", "an empty token").condition, "an empty token");
});

test("a refused subject carries the rule it broke", () => {
  assert.throws(
    () => nats.checkPublishSubject("a..b"),
    (error) => {
      assert.ok(error instanceof nats.NatsError);
      assert.equal(error.kind, "InvalidSubject");
      assert.equal(error.code, "WEIDA_NATS_EINVALID_SUBJECT");
      assert.ok(error.message);
      assert.ok(error.condition, "the library names the rule");
      return true;
    },
  );
});

test("a success is returned", () => {
  assert.equal(nats.matches("a.*", "a.b"), true);
  assert.equal(nats.matches("a.*", "a.b.c"), false);
});

test("the abi code that is a caller's mistake is InvalidArgument", () => {
  // A string with an interior NUL never reaches C intact: the ABI refuses it.
  assert.throws(() => native.subjectMatches("a\0b", "a"), { kind: "InvalidArgument" });
});

test("the abi codes record nothing and are not confused with an earlier failure", () => {
  // An earlier failure of this thread leaves a record; the ABI's own codes
  // must not read it.
  assert.throws(() => nats.checkPublishSubject("a..b"));
  const failed = native.error(C.WEIDA_NATS_EAGAIN);
  assert.equal(failed.kind, "RequestTimeout");
  assert.equal(failed.message, nats.strerror(C.WEIDA_NATS_EAGAIN));
  assert.equal(failed.condition, null);
});
