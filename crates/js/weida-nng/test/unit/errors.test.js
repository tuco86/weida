// NNG's errno vocabulary as the kinds of one error class: the family, the
// mapping from what the library recorded, and the fields every error
// carries. The Python package's tests/unit/test_errors.py, where a class
// there is a `kind` here (docs/libraries/nng-js.md section 3).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as nng from "../../lib/index.js";
import native from "../../lib/native.js";
import { WeidaError } from "../../lib/shared/errors.js";

const C = nng.CONSTANTS;

// The 23 names of NNG's errno the Python package has a class for each.
const NNG = [
  "ESTATE",
  "ETIMEDOUT",
  "ECLOSED",
  "EMSGSIZE",
  "ECONNREFUSED",
  "ECONNABORTED",
  "ECONNRESET",
  "EUNREACHABLE",
  "EADDRINUSE",
  "EADDRINVAL",
  "ENOTSUP",
  "EINVAL",
  "EAGAIN",
  "EPROTO",
  "EPEERAUTH",
  "EPERM",
  "ENOENT",
  "EREADONLY",
  "EWRITEONLY",
  "ECANCELED",
  "EINTR",
  "ENOFILES",
  "ESYSERR",
];

// What the C ABI adds: its own codes that have no NNG name.
const ABI = ["InvalidArgument", "Closed", "Panic"];

// Every status code of the header (WEIDA_NNG_E*), by name.
const STATUS = Object.entries(C).filter(([name]) => /^WEIDA_NNG_E[A-Z_]+$/.test(name));

/** The error the library would report for `code` (Python's `_errors.build`). */
function build(code, message = "why", condition = null) {
  return native.errorWith(code, message, condition);
}

test("the family is the 23 kinds and the abi codes", () => {
  // The Python package derives its table from the header's constants and
  // fails its import on a constant with no class; here every constant of
  // the header is held to a kind that is not the base.
  const kinds = new Set();
  for (const [name, code] of STATUS) {
    const kind = native.error(code).kind;
    assert.notEqual(kind, "NngError", `${name} has no kind`);
    kinds.add(kind);
  }
  assert.deepEqual([...kinds].sort(), [...NNG, ...ABI].sort());
  assert.equal(NNG.length, 23);
  assert.equal(STATUS.length, 23 + 5, "the library's 23 codes and the ABI's five");
});

test("a kind is named for its errno", () => {
  for (const kind of [...NNG, ...ABI]) {
    const [name] = STATUS.find(([, code]) => native.error(code).kind === kind);
    const error = native.error(C[name]);
    assert.ok(error instanceof nng.NngError, kind);
    assert.equal(error.kind, kind);
  }
});

test("an error carries its code, kind, message and condition", () => {
  const raised = build(C.WEIDA_NNG_ESTATE, "no request is outstanding");
  assert.ok(raised instanceof nng.NngError);
  assert.ok(raised instanceof WeidaError, "the base every weida package's error shares");
  assert.ok(raised instanceof Error);
  assert.equal(raised.name, "NngError");
  assert.equal(raised.kind, "ESTATE");
  assert.equal(raised.code, "WEIDA_NNG_ESTATE");
  assert.equal(raised.errno, C.WEIDA_NNG_ESTATE);
  assert.equal(raised.message, "no request is outstanding");
  assert.equal(raised.condition, null);
});

test("the abi code that is a caller's mistake is InvalidArgument", () => {
  const error = native.error(C.WEIDA_NNG_EINVAL);
  assert.equal(error.kind, "InvalidArgument");
  assert.ok(error instanceof nng.NngError);
});

test("the four names that read like an abi code are the nng names", () => {
  assert.equal(native.error(C.WEIDA_NNG_EOBJECT_CLOSED).kind, "ECLOSED");
  assert.equal(native.error(C.WEIDA_NNG_EINVALID_VALUE).kind, "EINVAL");
  assert.equal(native.error(C.WEIDA_NNG_EWOULD_BLOCK).kind, "EAGAIN");
  assert.equal(native.error(C.WEIDA_NNG_EINTERRUPTED).kind, "EINTR");
});

test("the abi's own codes are not those four", () => {
  assert.equal(native.error(C.WEIDA_NNG_ECLOSED).kind, "Closed");
  assert.equal(native.error(C.WEIDA_NNG_EINVAL).kind, "InvalidArgument");
  assert.equal(native.error(C.WEIDA_NNG_EPANIC).kind, "Panic");
  assert.equal(native.error(C.WEIDA_NNG_EINTR).kind, "EINTR");
  // The R9 names keep them apart where the kinds agree.
  assert.equal(native.error(C.WEIDA_NNG_EINTR).code, "WEIDA_NNG_EINTR");
  assert.equal(native.error(C.WEIDA_NNG_EINTERRUPTED).code, "WEIDA_NNG_EINTERRUPTED");
});

test("a caller's own wait giving up is a timeout", () => {
  // The ABI's EAGAIN is not the library's ETIMEDOUT (a bound the library
  // kept ran out) but means the same to the caller of a receive.
  assert.equal(native.error(C.WEIDA_NNG_EAGAIN).kind, "ETIMEDOUT");
});

test("every variant of the library has its own kind", () => {
  const kinds = [];
  for (let code = 1; code <= 23; code++) {
    kinds.push(native.error(code).kind);
  }
  assert.equal(new Set(kinds).size, 23);
  assert.ok(!kinds.includes("NngError"));
});

test("a code this package does not know is the base and says so", () => {
  const failed = build(4242, "from a newer library");
  assert.equal(failed.kind, "NngError");
  assert.equal(failed.code, null);
  assert.equal(failed.errno, 4242);
  assert.equal(failed.message, "from a newer library");
});

test("the library's message loses its condition prefix", () => {
  const failed = build(C.WEIDA_NNG_ESTATE, "NNG_ESTATE: no request is outstanding", "NNG_ESTATE");
  assert.equal(failed.kind, "ESTATE");
  assert.equal(failed.message, "no request is outstanding");
  assert.equal(failed.condition, "NNG_ESTATE");
});

test("nothing is stripped that is not the prefix", () => {
  const failed = build(C.WEIDA_NNG_EINVALID_VALUE, "max_ttl is zero", "NNG_EINVAL");
  assert.equal(failed.message, "max_ttl is zero");
});

test("a receive that would block is nng's eagain", () => {
  const context = new nng.Context({ workerThreads: 1 });
  const puller = new nng.PullSocket(context);
  assert.throws(
    () => puller.recvNowait(),
    (failed) => failed.kind === "EAGAIN" && failed.kind !== "ETIMEDOUT" && failed.condition === "NNG_EAGAIN",
  );
  context.drop();
});

test("every status code carries its R9 name and description", () => {
  for (const [name, value] of STATUS) {
    const error = native.error(-value);
    assert.equal(error.code, name);
    assert.equal(error.errno, value);
    assert.equal(error.message, nng.strerror(value));
  }
  assert.equal(nng.strerror(9999), "unknown error");
});

test("a refused transport carries the reason and its nng name", async () => {
  const context = new nng.Context({ workerThreads: 1 });
  const socket = new nng.PullSocket(context);
  await assert.rejects(socket.listen("ws://127.0.0.1:1"), (failed) => {
    assert.ok(failed instanceof nng.NngError);
    assert.ok(failed.condition?.startsWith("NNG_E"), String(failed.condition));
    assert.ok(!failed.message.startsWith(failed.condition));
    assert.ok(failed.message);
    return true;
  });
  // A call that succeeds afterwards answers its value.
  assert.match(await socket.listen("inproc://after-a-refusal"), /^inproc:\/\/after-a-refusal/);
  context.drop();
});

test("the abi codes record nothing and are not confused with an earlier failure", async () => {
  // An earlier failure of this thread leaves a record; the ABI's own codes
  // must not read it.
  const context = new nng.Context({ workerThreads: 1 });
  await assert.rejects(new nng.PullSocket(context).listen("ws://127.0.0.1:1"));
  const failed = native.error(C.WEIDA_NNG_EAGAIN);
  assert.equal(failed.kind, "ETIMEDOUT");
  assert.doesNotMatch(failed.message, /ws/);
  assert.equal(failed.condition, null);
  context.drop();
});
