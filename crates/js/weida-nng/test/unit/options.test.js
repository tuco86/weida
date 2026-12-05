// Options: honoured, or refused where they are written. The rule is 0013
// section 4.4 item 4, nothing is silently ignored, and the claim these tests
// make is that the refusal happens at configuration time, which is the only
// moment it is useful: a depth past the ceiling, a `maxTtl` of zero, a
// duration no clock can hold each fail at the line that writes it, not at
// the first send. What a socket type refuses when it is opened is in
// test/integration/refusals.test.js. The Python package's
// tests/unit/test_options.py.
import assert from "node:assert/strict";
import { test } from "node:test";

import * as nng from "../../lib/index.js";

const bytes = (s) => new TextEncoder().encode(s);

test("the option table answers for every name it carries", () => {
  assert.ok(nng.OPTIONS.length >= 50);
  for (const row of nng.OPTIONS) {
    assert.ok(row instanceof nng.NngOption);
    assert.ok(row.name.startsWith("NNG_OPT_"), row.name);
    assert.ok(row.note, `${row.name} has no note`);
    assert.ok(["socket", "dialer", "listener", "pipe", "transport"].includes(row.scope), row.name);
    if (row.honoured) {
      assert.equal(row.refusal, null, row.name);
      assert.ok(row.honouredBy, row.name);
    } else {
      assert.ok(row.refusal, `${row.name} is refused without a reason`);
      assert.equal(row.honouredBy, null, row.name);
    }
    assert.ok(Object.isFrozen(row));
  }
});

test("the table is the library's fifty rows, honoured and refused", () => {
  const honoured = nng.OPTIONS.filter((row) => row.honoured).length;
  assert.deepEqual([honoured, nng.OPTIONS.length - honoured], [34, 16]);
});

test("a name nng does not have is not in the table", () => {
  assert.equal(nng.option("NNG_OPT_RECVMAXSZ").honoured, true);
  assert.equal(nng.option("NNG_OPT_INVENTED"), null);
});

test("a refused option says why", () => {
  const zerotier = nng.option("NNG_OPT_ZT_HOME");
  assert.equal(zerotier.honoured, false);
  assert.match(zerotier.refusal, /experimental/);

  const websocket = nng.option("NNG_OPT_WS_PROTOCOL");
  assert.equal(websocket.honoured, false);
  assert.match(websocket.refusal, /transport/);
});

test("an impossible configuration is refused at configuration time", () => {
  for (const options of [
    { maxTtl: 0 },
    { maxTtl: 256 },
    { maxPipes: 0 },
    { sendDepth: nng.MAX_QUEUE_DEPTH + 1 },
    { recvDepth: nng.MAX_QUEUE_DEPTH + 1 },
    { handshakeTimeoutMs: 0 },
    { maxAddresses: 0 },
    { maxPipesPerPeer: 0 },
    { maxTlsHandshakes: 0 },
    { messageTimeoutMs: 0 },
    { idleTimeoutMs: 0 },
  ]) {
    assert.throws(
      () => new nng.SocketOptions(options),
      (refused) => refused instanceof nng.NngError && refused.kind === "EINVAL",
      JSON.stringify(options),
    );
  }
});

test("a negative duration is not a duration", () => {
  assert.throws(() => new nng.SocketOptions({ recvTimeoutMs: -1 }), RangeError);
});

test("the connection bounds default to the library's own and are settable", () => {
  const defaults = new nng.SocketOptions();
  assert.equal(defaults.maxPipesPerPeer, 256);
  assert.equal(defaults.messageTimeoutMs, null);
  assert.equal(defaults.idleTimeoutMs, null);

  const tuned = new nng.SocketOptions({
    maxPipesPerPeer: 8,
    maxTlsHandshakes: 4,
    messageTimeoutMs: 2500,
    idleTimeoutMs: 30_000,
  });
  assert.equal(tuned.maxPipesPerPeer, 8);
  assert.equal(tuned.maxTlsHandshakes, 4);
  assert.equal(tuned.messageTimeoutMs, 2500);
  assert.equal(tuned.idleTimeoutMs, 30_000);
});

test("the defaults are the library's own numbers", () => {
  const defaults = new nng.SocketOptions();
  assert.equal(defaults.recvMaxSize, nng.DEFAULT_RECV_MAX_SIZE);
  assert.equal(defaults.maxPipes, nng.DEFAULT_MAX_PIPES);
  assert.equal(defaults.surveyTimeMs, nng.DEFAULT_SURVEY_TIME_MS);
  assert.equal(defaults.resendTimeMs, nng.DEFAULT_RESEND_TIME_MS);
  assert.equal(defaults.handshakeTimeoutMs, nng.DEFAULT_HANDSHAKE_TIMEOUT_MS);
  assert.equal(defaults.subPreferNew, true);
  assert.equal(defaults.sendTimeoutMs, null, "NNG's default is to wait forever");
  assert.equal(nng.NNG_MAX_TTL, 15);
  assert.equal(nng.SPEC_MAX_TTL, 255);
});

test("every option is read back as written", () => {
  const options = new nng.SocketOptions({
    recvMaxSize: 4096,
    sendDepth: 16,
    recvDepth: 32,
    sendTimeoutMs: 1500,
    recvTimeoutMs: 2500,
    reconnectMinMs: 250,
    reconnectMaxMs: 4000,
    maxPipes: 64,
    handshakeTimeoutMs: 3000,
    maxAddresses: 4,
    maxPipesPerPeer: 8,
    maxTlsHandshakes: 2,
    messageTimeoutMs: 5000,
    idleTimeoutMs: 60_000,
    subPreferNew: false,
    resendTimeMs: 7000,
    maxTtl: 4,
    surveyTimeMs: 500,
    subscribe: [bytes("a"), bytes("b")],
  });
  assert.deepEqual([options.recvMaxSize, options.sendDepth, options.recvDepth], [4096, 16, 32]);
  assert.deepEqual([options.sendTimeoutMs, options.recvTimeoutMs], [1500, 2500]);
  assert.deepEqual([options.reconnectMinMs, options.reconnectMaxMs, options.handshakeTimeoutMs], [250, 4000, 3000]);
  assert.deepEqual([options.maxPipes, options.maxAddresses, options.maxPipesPerPeer], [64, 4, 8]);
  assert.deepEqual([options.maxTlsHandshakes, options.messageTimeoutMs, options.idleTimeoutMs], [2, 5000, 60_000]);
  assert.deepEqual(
    [options.subPreferNew, options.resendTimeMs, options.maxTtl, options.surveyTimeMs],
    [false, 7000, 4, 500],
  );
  assert.deepEqual(options.subscribe, [bytes("a"), bytes("b")]);
  assert.equal(options.tls, null);
});

test("one prefix or an array of them is a subscription", () => {
  assert.deepEqual(new nng.SocketOptions({ subscribe: bytes("weather.") }).subscribe, [bytes("weather.")]);
  const both = new nng.SocketOptions({ subscribe: [bytes("a"), Buffer.from("b")] }).subscribe;
  assert.deepEqual(both.map((p) => [...p]), [[0x61], [0x62]]);
  assert.deepEqual(new nng.SocketOptions().subscribe, []);
  assert.throws(() => new nng.SocketOptions({ subscribe: "weather." }), TypeError);
});

test("options are immutable values", () => {
  const options = new nng.SocketOptions();
  assert.throws(() => {
    options.maxTtl = 3;
  }, TypeError);
  assert.ok(Object.isFrozen(options));
  assert.throws(() => new nng.SocketOptions({ maxTTL: 3 }), TypeError, "an unknown option is refused");
});

test("tls must be a Tls", () => {
  assert.throws(() => new nng.SocketOptions({ tls: "ca.pem" }), TypeError);
});

test("a timeout no duration can hold is refused, not a panic", () => {
  for (const ms of [NaN, Infinity, -1, 1e30]) {
    assert.throws(() => new nng.SocketOptions({ recvTimeoutMs: ms }), RangeError, String(ms));
  }
});

test("a duration that is not a number is a type error", () => {
  assert.throws(() => new nng.SocketOptions({ recvTimeoutMs: "soon" }), TypeError);
  assert.throws(() => new nng.SocketOptions({ recvTimeoutMs: true }), TypeError);
});

test("a negative close budget is refused, not a panic", () => {
  assert.throws(() => new nng.Context({ closeBudgetMs: -1 }), RangeError);
});

test("a context of no worker threads is refused by the library", () => {
  assert.throws(() => new nng.Context({ workerThreads: 0 }), (refused) => refused.kind === "EINVAL");
});

test("an endpoint option is a receive limit or nothing", () => {
  assert.equal(new nng.EndpointOptions().recvMaxSize, null);
  assert.equal(new nng.EndpointOptions({ recvMaxSize: 64 }).recvMaxSize, 64);
  assert.throws(() => new nng.EndpointOptions({ recvMaxSize: -1 }), RangeError);
  assert.ok(Object.isFrozen(new nng.EndpointOptions()));
});
