// The options of a connect: every option is read, an unknown one is
// refused, and the library's own validate has the last word, all before
// anything is dialled. The Python package's tests/unit/test_options.py.
import assert from "node:assert/strict";
import { test } from "node:test";

import * as nats from "../../lib/index.js";
import { CREDENTIALS, KEYWORDS, SETTERS, nativeOptions } from "../../lib/arguments.js";
import native from "../../lib/native.js";

const C = nats.CONSTANTS;

/** The NatsError a refused option throws, from the one function every
 * connect calls. */
function refused(options) {
  let failure;
  assert.throws(
    () => nativeOptions(options),
    (error) => {
      failure = error;
      return error instanceof nats.NatsError && error.kind === "Configuration";
    },
  );
  return failure;
}

/** The credential kind and the signer of `options`. */
function kind(options) {
  const { handle, signer } = nativeOptions(options);
  try {
    return [native.connectionOptionsCredentialsKind(handle), signer];
  } finally {
    native.drop(handle);
  }
}

test("there are 32 options", () => {
  assert.equal(KEYWORDS.length, 32);
  assert.equal(new Set(KEYWORDS).size, 32);
});

test("every C setter has an option or is a credential", () => {
  // The C library's setters (through the addon) and this table cannot drift
  // apart unnoticed.
  const setters = Object.keys(native).filter((name) => name.startsWith("connectionOptionsSet"));
  const credentials = setters.filter((name) => name.startsWith("connectionOptionsSetCredentials"));
  const mapped = new Set(Object.values(SETTERS).map(([setter]) => setter));
  assert.equal(mapped.size, Object.keys(SETTERS).length);
  assert.deepEqual(
    setters.filter((name) => !credentials.includes(name)).map((name) => native[name]).filter((f) => !mapped.has(f)),
    [],
  );
  assert.equal(setters.length - credentials.length, mapped.size);
  assert.deepEqual(CREDENTIALS, ["token", "user", "password", "jwt", "signer", "nkeySigner"]);
});

test("an unknown option names itself and the real ones", () => {
  const failed = refused({ pingIntervallMs: 5000 });
  assert.match(failed.message, /pingIntervallMs/);
  assert.match(failed.message, /pingIntervalMs/);
});

test("no responders needs headers", () => {
  assert.match(refused({ headers: false, noResponders: true }).message, /no_responders/);
});

test("the library's validation has the last word", () => {
  for (const options of [
    { pingIntervalMs: 0 },
    { maxPingsOut: 0 },
    { handshakeTimeoutMs: 0 },
    { maxSubscriptions: 0 },
    { subscriptionQueue: 0 },
    { refusalQueue: 0 },
    { refusalQueue: C.WEIDA_NATS_MAX_REFUSAL_QUEUE + 1 },
    { maxInboundPayload: 0 },
  ]) {
    refused(options);
  }
});

test("a duration is milliseconds and a bad one is a configuration error", () => {
  for (const bad of [-1, NaN, Infinity, 1e30]) {
    refused({ pingIntervalMs: bad });
    refused({ handshakeTimeoutMs: bad });
    refused({ writeTimeoutMs: bad });
  }
  assert.throws(() => nativeOptions({ pingIntervalMs: "5000" }), TypeError);
});

test("an unbounded queue is a configuration error", () => {
  refused({ subscriptionQueue: 2 ** 62 });
  refused({ outgoingQueue: 2 ** 62 });
});

test("an integer is held to its C type", () => {
  refused({ maxPingsOut: 2 ** 32 });
  refused({ maxConnectUrls: -1 });
  assert.throws(() => nativeOptions({ maxSubscriptions: "many" }), TypeError);
});

test("every option with a valid value builds", () => {
  const { handle, signer } = nativeOptions({
    name: "unit",
    verbose: true,
    pedantic: false,
    headers: true,
    noResponders: true,
    echo: false,
    requireTls: false,
    tlsServerName: "localhost",
    pingIntervalMs: 30_000,
    maxPingsOut: 3,
    inboxPrefix: "_INBOX.unit.",
    maxSubscriptions: 10,
    maxPendingRequests: 10,
    subscriptionQueue: 8,
    maxQueuedBytes: 1024,
    outgoingQueue: 8,
    refusalQueue: 4,
    maxConnectUrls: 4,
    maxHeaderEntries: 4,
    maxControlLine: 4096,
    maxInboundControlLine: 4096,
    maxInfoLine: 4096,
    maxInboundPayload: 4096,
    handshakeTimeoutMs: 5000,
    writeTimeoutMs: 5000,
    maxResolvedAddresses: 2n,
  });
  assert.equal(signer, null);
  assert.equal(native.connectionOptionsCredentialsKind(handle), C.WEIDA_NATS_CREDENTIALS_NONE);
  native.drop(handle);
});

test("an echo of null sends nothing, and undefined is absent", () => {
  for (const options of [{ echo: null }, { echo: undefined, name: undefined }]) {
    const { handle } = nativeOptions(options);
    native.connectionOptionsValidate(handle);
    native.drop(handle);
  }
});

// The forms are alternatives, and the one that was given is the one the
// library holds.

test("no credentials is the default", () => {
  assert.deepEqual(kind({}), [C.WEIDA_NATS_CREDENTIALS_NONE, null]);
});

test("a token", () => {
  assert.deepEqual(kind({ token: "s3cret" }), [C.WEIDA_NATS_CREDENTIALS_TOKEN, null]);
});

test("a user and a password", () => {
  assert.deepEqual(kind({ user: "u", password: "p" }), [C.WEIDA_NATS_CREDENTIALS_USER_PASSWORD, null]);
});

test("a jwt without a signer signs nothing", () => {
  assert.deepEqual(kind({ jwt: "eyJ" }), [C.WEIDA_NATS_CREDENTIALS_JWT, null]);
});

test("a jwt with a signer signs the nonce", () => {
  const sign = () => "signature";
  assert.deepEqual(kind({ jwt: "eyJ", signer: sign }), [C.WEIDA_NATS_CREDENTIALS_JWT, sign]);
});

test("an nkey always signs", () => {
  const sign = () => ["signature", "UKEY"];
  assert.deepEqual(kind({ nkeySigner: sign }), [C.WEIDA_NATS_CREDENTIALS_NKEY, sign]);
});

test("two forms are a contradiction, not an order of options", () => {
  refused({ token: "t", user: "u", password: "p" });
  refused({ token: "t", jwt: "eyJ" });
  refused({ jwt: "eyJ", nkeySigner: () => "x" });
});

test("a user without a password is refused", () => {
  assert.match(refused({ user: "u" }).message, /together/);
  refused({ password: "p" });
});

test("a signer without a jwt is refused", () => {
  assert.match(refused({ signer: () => "x" }).message, /jwt/);
});

test("a signer must be a function", () => {
  assert.throws(() => nativeOptions({ nkeySigner: "not callable" }), {
    name: "TypeError",
    message: /function/,
  });
});

// No server is listening and none is needed: the refusal comes first.

test("a connect refuses an unknown option before it dials", async () => {
  await assert.rejects(nats.connect("127.0.0.1", 1, { pingIntervallMs: 5000 }), (error) => {
    assert.equal(error.kind, "Configuration");
    assert.match(error.message, /pingIntervallMs/);
    return true;
  });
  await assert.rejects(nats.connect("127.0.0.1", 1, { subscriptionQueue: 2 ** 62 }), { kind: "Configuration" });
});

test("tls must be the terms class", async () => {
  await assert.rejects(nats.connect("127.0.0.1", 1, { tls: "not terms" }), {
    name: "TypeError",
    message: /TlsConfig/,
  });
});
