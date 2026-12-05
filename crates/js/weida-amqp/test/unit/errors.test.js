// AMQP's error conditions and this client's failures as the kinds of one
// error class: the family, the mapping from what the library recorded, and
// the fields every error carries. The Python package's
// tests/unit/test_errors.py, where a class there is a `kind` here
// (docs/libraries/amqp-js.md section 6).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as amqp from "../../lib/index.js";
import native from "../../lib/native.js";
import { WeidaError } from "../../lib/shared/errors.js";

const C = amqp.CONSTANTS;

// One kind per variant of the library's `Error`, in declaration order.
const CLIENT = [
  "Io", "Runtime", "Decode", "Encode", "BadProtocolHeader", "SecurityLayerRequired", "VersionMismatch",
  "Sasl", "NoSharedSaslMechanism", "Tls", "Closed", "Local", "IdleTimeout", "WriteTimeout",
  "HandshakeTimeout", "ConnectionGone", "Configuration",
]; // prettier-ignore

// What the C ABI adds: its own codes.
const ABI = ["Timeout", "Interrupted", "InvalidArgument", "HandleClosed", "Panic"];

const CONDITIONS = {
  InternalError: "amqp:internal-error",
  NotFound: "amqp:not-found",
  UnauthorizedAccess: "amqp:unauthorized-access",
  DecodeError: "amqp:decode-error",
  ResourceLimitExceeded: "amqp:resource-limit-exceeded",
  NotAllowed: "amqp:not-allowed",
  InvalidField: "amqp:invalid-field",
  NotImplemented: "amqp:not-implemented",
  ResourceLocked: "amqp:resource-locked",
  PreconditionFailed: "amqp:precondition-failed",
  ResourceDeleted: "amqp:resource-deleted",
  IllegalState: "amqp:illegal-state",
  FrameSizeTooSmall: "amqp:frame-size-too-small",
  ConnectionForced: "amqp:connection:forced",
  ConnectionFramingError: "amqp:connection:framing-error",
  ConnectionRedirect: "amqp:connection:redirect",
  SessionWindowViolation: "amqp:session:window-violation",
  SessionErrantLink: "amqp:session:errant-link",
  SessionHandleInUse: "amqp:session:handle-in-use",
  SessionUnattachedHandle: "amqp:session:unattached-handle",
  LinkDetachForced: "amqp:link:detach-forced",
  LinkTransferLimitExceeded: "amqp:link:transfer-limit-exceeded",
  LinkMessageSizeExceeded: "amqp:link:message-size-exceeded",
  LinkRedirect: "amqp:link:redirect",
  LinkStolen: "amqp:link:stolen",
  TransactionUnknownId: "amqp:transaction:unknown-id",
  TransactionRollback: "amqp:transaction:rollback",
  TransactionTimeout: "amqp:transaction:timeout",
};

// The status codes (WEIDA_AMQP_E*), not the expiry policies.
const STATUS = Object.entries(C).filter(([n]) => /^WEIDA_AMQP_E(?!XPIRY_)[A-Z_]+$/.test(n));

/** The error the library would report for `code` (Python's `_errors.build`). */
function build(code, reason = null, message = "why", condition = null, osCode = 0) {
  return native.errorWith(code, reason, message, condition, osCode);
}

test("the family is the 17 variants, the 28 conditions and the abi codes", () => {
  const kinds = new Set(STATUS.map(([, code]) => build(code).kind));
  for (const symbol of Object.values(CONDITIONS)) {
    kinds.add(build(C.WEIDA_AMQP_ECONNECTION_CLOSED, null, "why", symbol).kind);
  }
  assert.deepEqual([...kinds].sort(), [...CLIENT, ...Object.keys(CONDITIONS), ...ABI].sort());
  assert.equal(CLIENT.length + Object.keys(CONDITIONS).length + 1, 46, "the 45 classes and the base of the PyO3 binding");
});

test("the condition table is the specification's", () => {
  assert.deepEqual({ ...amqp.CONDITIONS }, CONDITIONS);
  assert.ok(Object.isFrozen(amqp.CONDITIONS));
  assert.equal(new Set(Object.values(CONDITIONS)).size, 28);
  assert.deepEqual(
    Object.keys(CONDITIONS).filter((k) => CLIENT.includes(k)),
    [],
    "one kind would shadow the other",
  );
});

for (const [kind, symbol] of Object.entries(CONDITIONS).sort()) {
  test(`a condition is its own kind: ${kind}`, () => {
    const error = build(C.WEIDA_AMQP_ECONNECTION_CLOSED, null, "why", symbol);
    assert.ok(error instanceof amqp.AmqpError);
    assert.equal(error.kind, kind);
    assert.equal(error.condition, symbol);
    assert.equal(error.message, "why");
    assert.equal(amqp.CONDITIONS[kind], symbol);
  });
}

for (const [name, code] of STATUS) {
  test(`a failure of the client has no condition: ${name}`, () => {
    const error = build(code);
    assert.ok(error instanceof amqp.AmqpError);
    assert.equal(error.condition, null);
    assert.equal(error.reasonCode, null);
    assert.ok(CLIENT.includes(error.kind) || ABI.includes(error.kind), error.kind);
  });
}

test("an instance carries its kind, its code and the message", () => {
  const error = build(C.WEIDA_AMQP_ECONNECTION_CLOSED, null, "no such queue", "amqp:not-found");
  assert.ok(error instanceof WeidaError);
  assert.ok(error instanceof Error);
  assert.equal(error.name, "AmqpError");
  assert.equal(error.kind, "NotFound");
  assert.equal(error.code, "WEIDA_AMQP_ECONNECTION_CLOSED");
  assert.equal(error.errno, C.WEIDA_AMQP_ECONNECTION_CLOSED);
  assert.equal(error.message, "no such queue");
});

// ---- the mapping ----

test("a condition beats the variant that carried it", () => {
  for (const code of [C.WEIDA_AMQP_ECONNECTION_CLOSED, C.WEIDA_AMQP_ELOCAL]) {
    assert.equal(build(code, null, "x", "amqp:link:stolen").kind, "LinkStolen");
    assert.equal(build(code, null, "x", "amqp:resource-limit-exceeded").kind, "ResourceLimitExceeded");
  }
});

test("a vendor condition falls back to the variant", () => {
  // A symbol outside the specification's table has no kind of its own.
  const closed = build(C.WEIDA_AMQP_ECONNECTION_CLOSED, null, "closed: com.microsoft:timeout", "com.microsoft:timeout");
  assert.equal(closed.kind, "Closed");
  assert.equal(closed.condition, "com.microsoft:timeout");
  assert.equal(build(C.WEIDA_AMQP_ELOCAL, null, "x", "com.microsoft:timeout").kind, "Local");
});

test("a condition means nothing to a failure that is not a close", () => {
  assert.equal(build(C.WEIDA_AMQP_EIO, null, "x", "amqp:link:stolen").kind, "Io");
});

test("a client-side failure keeps its variant name", () => {
  const timedOut = build(C.WEIDA_AMQP_EHANDSHAKE_TIMEOUT, null, "timed out", "open");
  assert.equal(timedOut.kind, "HandshakeTimeout");
  assert.equal(timedOut.condition, "open", "the step");
  assert.equal(build(C.WEIDA_AMQP_ECONNECTION_GONE).kind, "ConnectionGone");
});

test("the names that read alike stay apart", () => {
  // The peer closing the connection is not a handle that was dropped, and a
  // deadline of the library is not the caller's own wait giving up.
  assert.equal(build(C.WEIDA_AMQP_ECONNECTION_CLOSED).kind, "Closed");
  assert.equal(build(C.WEIDA_AMQP_ECLOSED).kind, "HandleClosed");
  assert.equal(build(C.WEIDA_AMQP_EAGAIN).kind, "Timeout");
  assert.equal(build(C.WEIDA_AMQP_EHANDSHAKE_TIMEOUT).kind, "HandshakeTimeout");
  assert.equal(build(C.WEIDA_AMQP_ECONFIGURATION).kind, "Configuration");
  assert.equal(build(C.WEIDA_AMQP_EINVAL).kind, "InvalidArgument");
});

test("a refused sasl carries its code", () => {
  const refused = build(C.WEIDA_AMQP_ESASL, C.WEIDA_AMQP_SASL_CODE_AUTH, "refused");
  assert.equal(refused.kind, "Sasl");
  assert.equal(refused.reasonCode, C.WEIDA_AMQP_SASL_CODE_AUTH);
});

test("a code this package does not know is the base and says so", () => {
  const unknown = build(4242, null, "from a newer library");
  assert.ok(unknown instanceof amqp.AmqpError);
  assert.equal(unknown.kind, "AmqpError");
  assert.equal(unknown.code, null);
  assert.equal(unknown.errno, 4242);
  assert.equal(unknown.message, "from a newer library");
});

test("an io failure carries the os error", () => {
  const io = build(C.WEIDA_AMQP_EIO, null, "refused", null, 111);
  assert.equal(io.kind, "Io");
  assert.equal(io.osCode, 111);
  assert.equal(build(C.WEIDA_AMQP_EIO, null, "refused").osCode, null);
});

test("every constant of the header has a kind", () => {
  // The Python package checks it at import; here the addon's table is held
  // to the header's constants.
  assert.equal(STATUS.length, 17 + 5);
  for (const [name, code] of STATUS) {
    const error = build(code);
    assert.notEqual(error.kind, "AmqpError", name);
    assert.equal(error.code, name);
  }
});

test("every status code has a description", () => {
  for (const [name, code] of STATUS) {
    assert.notEqual(amqp.strerror(code), "unknown error", name);
    assert.equal(amqp.strerror(-code), amqp.strerror(code), name);
  }
  assert.equal(amqp.strerror(4242), "unknown error");
});

// ---- from the library ----

test("a refused option names the value", async () => {
  await assert.rejects(amqp.connect("127.0.0.1", 1, { maxFrameSize: 511 }), (error) => {
    assert.equal(error.kind, "Configuration");
    assert.match(error.message, /MIN-MAX-FRAME-SIZE/);
    return true;
  });
});

test("the abi codes record nothing and are not confused with an earlier failure", async () => {
  // An earlier failure of this thread leaves a record; the ABI's own codes
  // must not read it.
  await assert.rejects(amqp.connect("127.0.0.1", 1, { maxFrameSize: 511 }), { kind: "Configuration" });
  const timeout = native.error(C.WEIDA_AMQP_EAGAIN);
  assert.equal(timeout.kind, "Timeout");
  assert.doesNotMatch(timeout.message, /MIN-MAX-FRAME-SIZE/);
});
