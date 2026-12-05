// libzmq's errno vocabulary as the kinds of one error class: the family, the
// mapping from what the library recorded, and the fields every error
// carries. The Python package's tests/unit/test_errors.py, where a class
// there is a `kind` here (docs/libraries/zmq-js.md section 3).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as zmq from "../../lib/index.js";
import native from "../../lib/native.js";
import { WeidaError } from "../../lib/shared/errors.js";

const C = zmq.CONSTANTS;

// The status codes (WEIDA_ZMQ_E*), not the events (WEIDA_ZMQ_EVENT_*,
// WEIDA_ZMQ_EVENTS_ALL).
const STATUS = Object.entries(C).filter(([name]) => /^WEIDA_ZMQ_E(?!VENT)[A-Z_]+$/.test(name));

const ERRNO = [
  "EAGAIN",
  "EFSM",
  "ETERM",
  "EHOSTUNREACH",
  "EMFILE",
  "EINVAL",
  "EPROTONOSUPPORT",
  "ENOCOMPATPROTO",
  "EACCES",
  "EADDRINUSE",
  "EADDRNOTAVAIL",
  "ENOTSOCK",
  "EINTR",
  "EMTHREAD",
  "EMSGSIZE",
  "ENOTSUP",
  "ETIMEDOUT",
  "ENOENT",
  "EIO",
];

// What the C ABI adds to the family: its own codes.
const ABI = { EINVAL: "InvalidArgument", ECLOSED: "Closed", EPANIC: "Panic", EINTR: "Interrupted" };

// The constants whose kind is not the constant's own name.
const RENAMED = { EINVALID_VALUE: "EINVAL", EINTERRUPTED: "EINTR" };

/** The error the library would report for `code` (the Python package's
 * `_errors.build`). */
function build(code, message = "why", zmqErrno = null) {
  return native.errorWith(code, message, zmqErrno);
}

test("the family is the 19 errnos and the abi codes", () => {
  const kinds = new Set(STATUS.map(([, code]) => build(code).kind));
  assert.deepEqual(kinds, new Set([...ERRNO, ...Object.values(ABI)]));
  assert.equal(ERRNO.length, 19, "the 19 classes of the Python package, under one base");
  assert.equal(STATUS.length, 18 + 5, "the library's 18 codes and the ABI's five");
});

test("every errno is a kind named for it", () => {
  for (const [name, code] of STATUS) {
    const suffix = name.slice("WEIDA_ZMQ_".length);
    if (code >= C.WEIDA_ZMQ_EAGAIN && suffix !== "EAGAIN") {
      continue;
    }
    const kind = RENAMED[suffix] ?? suffix;
    const error = build(code, "why", kind);
    assert.ok(error instanceof zmq.ZmqError, name);
    assert.ok(error instanceof WeidaError, name);
    assert.ok(error instanceof Error, name);
    assert.equal(error.kind, kind, name);
    assert.equal(error.code, name, name);
    assert.equal(error.errno, code, name);
    assert.equal(error.zmqErrno, kind, name);
    assert.ok(ERRNO.includes(kind), name);
  }
});

test("an error carries its kind, its record and its words", () => {
  const raised = build(C.WEIDA_ZMQ_EFSM, "a REQ socket must receive", "EFSM");
  assert.equal(raised.name, "ZmqError");
  assert.equal(raised.kind, "EFSM");
  assert.equal(raised.message, "a REQ socket must receive");
  assert.equal(raised.zmqErrno, "EFSM");
  assert.equal(raised.expired, false);
  assert.equal(raised.code, "WEIDA_ZMQ_EFSM");
});

test("the library's names that the abi renamed map back", () => {
  // EINVAL and EINTR are the library's; the ABI's own codes of the same
  // names are the caller's mistake and a signal.
  assert.equal(build(C.WEIDA_ZMQ_EINVALID_VALUE).kind, "EINVAL");
  assert.equal(build(C.WEIDA_ZMQ_EINTERRUPTED).kind, "EINTR");
  for (const [suffix, kind] of Object.entries(ABI)) {
    assert.equal(build(C[`WEIDA_ZMQ_${suffix}`]).kind, kind, suffix);
  }
});

test("a caller's own wait giving up is an eagain that says so", () => {
  const waited = build(C.WEIDA_ZMQ_EAGAIN, "the call's timeout ran out", null);
  assert.equal(waited.kind, "EAGAIN");
  assert.equal(waited.expired, true);
  const library = build(C.WEIDA_ZMQ_EAGAIN, "ZMQ_RCVTIMEO ran out", "EAGAIN");
  assert.equal(library.kind, "EAGAIN");
  assert.equal(library.expired, false);
});

test("a code this package does not know is the base and says so", () => {
  const failed = build(4242, "from a newer library");
  assert.equal(failed.kind, "ZmqError");
  assert.equal(failed.code, null);
  assert.equal(failed.errno, 4242);
  assert.equal(failed.message, "from a newer library");
});

test("every status code has a description, either sign", () => {
  for (const [name, code] of STATUS) {
    const text = zmq.strerror(code);
    assert.ok(text && text !== "unknown error", name);
    assert.equal(zmq.strerror(-code), text, name);
  }
  assert.equal(zmq.strerror(4242), "unknown error");
});

test("a malformed endpoint is the library's einval with its words", async () => {
  const context = new zmq.Context();
  const socket = new zmq.DealerSocket(context);
  const refused = await socket.connect("tcp://").then(
    () => null,
    (error) => error,
  );
  assert.ok(refused instanceof zmq.ZmqError);
  assert.equal(refused.kind, "EINVAL");
  assert.equal(refused.code, "WEIDA_ZMQ_EINVALID_VALUE");
  assert.equal(refused.zmqErrno, "EINVAL");
  assert.ok(refused.message.length > 0);
  assert.ok(!refused.message.startsWith("EINVAL: "), "the errno name is the kind's, not the words'");
  socket.drop();
  context.drop();
});

test("an unsupported transport is named", async () => {
  const context = new zmq.Context();
  const socket = new zmq.DealerSocket(context);
  await assert.rejects(socket.connect("udp://127.0.0.1:5555"), { kind: "EPROTONOSUPPORT" });
  socket.drop();
  context.drop();
});

test("the library's eagain under zmq_rcvtimeo is not the caller's own", () => {
  // ZMQ_RCVTIMEO running out is an answer; only `timeoutMs` running out is
  // the caller giving up (test/integration/waits.test.js has that one).
  const context = new zmq.Context();
  const options = new zmq.SocketOptions();
  options.set("ZMQ_RCVTIMEO", 0);
  const sink = new zmq.PullSocket(context, options);
  assert.throws(() => sink.recvNowait(), { kind: "EAGAIN", expired: false, zmqErrno: "EAGAIN" });
  // ZMQ_DONTWAIT on an empty queue is libzmq's EAGAIN too.
  const plain = new zmq.PullSocket(context);
  assert.throws(() => plain.recvNowait(), { kind: "EAGAIN", expired: false, zmqErrno: "EAGAIN" });
  sink.drop();
  plain.drop();
  context.drop();
});
