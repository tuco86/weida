// The values that cross, the signers' answers, and the subject helpers the
// library answers. The Python package's tests/unit/test_values.py.
import assert from "node:assert/strict";
import { resolve } from "node:path";
import { test } from "node:test";
import { pathToFileURL } from "node:url";

import * as nats from "../../lib/index.js";
import { buildHeaders, buildTls, headersOf } from "../../lib/arguments.js";
import native from "../../lib/native.js";
import { answerOf } from "../../lib/signers.js";

const C = nats.CONSTANTS;
const bytes = (s) => new TextEncoder().encode(s);

// Headers

test("a map or an object keeps its insertion order", () => {
  assert.deepEqual(headersOf({ "Trace-Id": "abc", X: "1" }), [
    ["Trace-Id", "abc"],
    ["X", "1"],
  ]);
  assert.deepEqual(headersOf(new Map([["B", "2"], ["A", "1"]])), [
    ["B", "2"],
    ["A", "1"],
  ]);
});

test("a list of pairs can repeat a name", () => {
  assert.deepEqual(headersOf([["Link", "a"], ["Link", "b"]]), [
    ["Link", "a"],
    ["Link", "b"],
  ]);
});

test("other shapes are a type error", () => {
  for (const bad of [[["a"]], [["a", "b", "c"]], [1, 2], { a: 1 }, new Map([[1, "a"]]), "a: b", 5]) {
    assert.throws(() => headersOf(bad), TypeError, JSON.stringify(bad));
  }
});

test("a null byte is refused", () => {
  assert.throws(() => headersOf({ "a\0b": "x" }), (error) => error instanceof RangeError && /header name/.test(error.message));
});

test("a block is built from the pairs", () => {
  const block = buildHeaders([
    ["Link", "a"],
    ["Link", "b"],
  ]);
  assert.equal(native.headersLen(block), 2);
  native.drop(block);
});

// Values

test("what arrives is not built", () => {
  for (const Class of [
    nats.Message,
    nats.RemoteInfo,
    nats.State,
    nats.Refusal,
    nats.Connection,
    nats.Subscription,
    nats.Refusals,
  ]) {
    assert.throws(() => new Class(), TypeError, Class.name);
  }
});

test("a refusal kind the package does not know is unknown", () => {
  assert.equal(nats.RefusalKind.of(0), nats.RefusalKind.PERMISSION_VIOLATION);
  assert.equal(nats.RefusalKind.of(1), nats.RefusalKind.INVALID_SUBJECT);
  assert.equal(nats.RefusalKind.of(2), nats.RefusalKind.SUBSCRIPTION_LIMIT);
  assert.equal(nats.RefusalKind.of(-1), nats.RefusalKind.UNKNOWN);
  assert.equal(nats.RefusalKind.of(99), nats.RefusalKind.UNKNOWN);
});

test("every refusal kind of the header has a member", () => {
  const constants = Object.keys(C)
    .filter((name) => name.startsWith("WEIDA_NATS_REFUSAL_"))
    .map((name) => name.slice("WEIDA_NATS_REFUSAL_".length));
  assert.deepEqual(constants.sort(), Object.keys(nats.RefusalKind).sort());
  for (const name of constants) {
    assert.equal(nats.RefusalKind.of(C[`WEIDA_NATS_REFUSAL_${name}`]), nats.RefusalKind[name]);
  }
  assert.ok(Object.isFrozen(nats.RefusalKind));
});

// The TLS terms

test("anchors are bytes, a path, a file URL or a list of those", () => {
  const pem = bytes("-----BEGIN CERTIFICATE-----\n");
  assert.deepEqual(new nats.TlsConfig({ ca: pem }).ca, [pem]);
  assert.deepEqual(new nats.TlsConfig({ ca: "ca.pem" }).ca, ["ca.pem"]);
  // An absolute path of this platform (a POSIX file URL is no path on
  // Windows); nothing is read until the terms are built.
  const url = pathToFileURL(resolve("ca.pem"));
  assert.deepEqual(new nats.TlsConfig({ ca: url }).ca, [url]);
  assert.throws(() => new nats.TlsConfig({ ca: new URL("https://example.com/ca.pem") }), TypeError);
  assert.deepEqual(new nats.TlsConfig({ ca: [pem, "ca.pem"] }).ca, [pem, "ca.pem"]);
  assert.deepEqual(new nats.TlsConfig().ca, []);
});

test("other anchors are a type error", () => {
  assert.throws(() => new nats.TlsConfig({ ca: 5 }), (error) => error instanceof TypeError && /ca/.test(error.message));
  assert.throws(() => new nats.TlsConfig({ ca: [bytes("x"), 5] }), TypeError);
  assert.throws(() => new nats.TlsConfig({ trust: [] }), TypeError, "an unknown option");
});

test("an identity is a certificate and a key", () => {
  const terms = new nats.TlsConfig({ ca: bytes("x"), identity: { cert: bytes("chain"), key: bytes("key") } });
  assert.deepEqual(terms.identity, { cert: bytes("chain"), key: bytes("key") });
  assert.throws(() => new nats.TlsConfig({ ca: bytes("x"), identity: bytes("chain") }), TypeError);
  assert.throws(() => new nats.TlsConfig({ ca: bytes("x"), identity: { cert: "chain", key: "key" } }), TypeError);
});

test("a value is immutable", () => {
  const terms = new nats.TlsConfig({ ca: bytes("x"), verify: false });
  assert.throws(() => {
    terms.verify = true;
  }, TypeError);
  assert.equal(terms.verify, false);
  assert.equal(terms.serverName, null);
});

test("verifying with no anchor is refused by the connect, not by the builder", () => {
  // The library builds the terms inside the connect op and refuses there
  // (kind "Configuration"); building the C value alone is legal.
  const handle = buildTls(new nats.TlsConfig({ verify: true }));
  native.drop(handle);
});

test("anchors that are not PEM certificates are refused where the terms are built", () => {
  // Text with no certificate in it adds none (the library's count is 0);
  // a block that is not a certificate is refused.
  for (const bad of ["-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n", "-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n"]) {
    assert.throws(
      () => buildTls(new nats.TlsConfig({ ca: bytes(bad) })),
      (error) => error instanceof nats.NatsError && error.kind === "Configuration",
    );
  }
});

// Subjects

test("matches follows the server's rule", () => {
  for (const [pattern, subject, expected] of [
    ["orders.*", "orders.created", true],
    ["orders.*", "orders.eu.created", false],
    ["orders.>", "orders.eu.created", true],
    ["orders.>", "orders", false],
    ["orders.created", "orders.created", true],
    ["orders.created", "orders.cancelled", false],
  ]) {
    assert.equal(nats.matches(pattern, subject), expected, `${pattern} ${subject}`);
  }
});

test("a publish subject has no wildcard and no empty token", () => {
  nats.checkPublishSubject("orders.created");
  for (const bad of ["", "a..b", "orders.*", "orders.>.created"]) {
    assert.throws(() => nats.checkPublishSubject(bad), { kind: "InvalidSubject" }, bad);
  }
});

test("a subscribe subject may have wildcards in their place", () => {
  for (const good of ["orders.*", "orders.>", "*.created"]) {
    nats.checkSubscribeSubject(good);
  }
  assert.throws(() => nats.checkSubscribeSubject("orders.>.created"), { kind: "InvalidSubject" });
});

test("a queue group is a name", () => {
  nats.checkQueueGroup("builders");
  assert.throws(() => nats.checkQueueGroup(""), { kind: "InvalidSubject" });
});

test("a refusal names the rule it broke", () => {
  assert.throws(
    () => nats.checkPublishSubject("a..b"),
    (error) => error.message !== "" && error.condition !== null,
  );
});

// Signers

test("a signature is a string or a pair of strings", () => {
  assert.deepEqual(answerOf("sig"), ["sig", null]);
  assert.deepEqual(answerOf(["sig", "UKEY"]), ["sig", "UKEY"]);
});

test("any other answer is refused", () => {
  for (const bad of [null, undefined, bytes("sig"), 5, ["sig"], ["sig", "key", "more"], ["sig", bytes("key")], { sig: "x" }]) {
    assert.throws(() => answerOf(bad), (error) => error instanceof TypeError && /signer returns/.test(error.message));
  }
});

test("a signer must be a function", async () => {
  await assert.rejects(nats.connect("127.0.0.1", 1, { nkeySigner: "not callable" }), {
    name: "TypeError",
    message: /function/,
  });
});
