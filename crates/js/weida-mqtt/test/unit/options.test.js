// What a CONNECT declares: every option is read back as written, and every
// refusal happens at construction, where the line that wrote it is the one
// the stack names. The Python package's tests/unit/test_options.py.
import assert from "node:assert/strict";
import { test } from "node:test";

import * as mqtt from "../../lib/index.js";

const bytes = (s) => new TextEncoder().encode(s);

// A throwaway self-signed certificate: a trust anchor needs no private key.
const ANCHOR = bytes(`-----BEGIN CERTIFICATE-----
MIIBdzCCAR6gAwIBAgIUZDrLjHjI2MQ/vX8UOF1lYcNAarQwCgYIKoZIzj0EAwIw
ITEfMB0GA1UEAwwWd2VpZGEtbXF0dCB0ZXN0IGFuY2hvcjAgFw0yNjEyMDUwNDQz
MjBaGA8yMTI2MTExMTA0NDMyMFowITEfMB0GA1UEAwwWd2VpZGEtbXF0dCB0ZXN0
IGFuY2hvcjBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABAZPNArbIIol8+mgTZlJ
5J4uGxxuVMgfEimVdTiYLDYIRIAx+4WNExvUAS89eU3fwU7pW/DIBMFgA3d9PAzu
V9ejMjAwMB0GA1UdDgQWBBTAA2u9auudRqAxfCrsLYi1+lmwVTAPBgNVHRMBAf8E
BTADAQH/MAoGCCqGSM49BAMCA0cAMEQCIC/km4YUCResdfwOFfGjngCkiwp/PkYC
Rfn66GIVLBChAiBcWHsWFOa0JjuB5URU7PgfhUXZmmJWxnFcRxcUpERnSQ==
-----END CERTIFICATE-----
`);

test("the defaults are the protocol's", () => {
  const options = new mqtt.ConnectOptions();
  assert.equal(options.clientId, "");
  assert.equal(options.cleanStart, true);
  assert.equal(options.keepAliveMs, 60_000);
  assert.equal(options.sessionExpiryMs, null);
  assert.equal(options.requestResponseInformation, false);
  assert.equal(options.requestProblemInformation, true);
  assert.equal(options.will, null);
  assert.equal(options.tls, null);
  assert.deepEqual(options.userProperties, []);
  assert.equal(options.writeTimeoutMs, null);
  assert.equal(options.maxInflight, null);
});

test("every option is read back as written", () => {
  const will = new mqtt.Will("status/c", bytes("gone"), { qos: 1 });
  const password = bytes("secret");
  const options = new mqtt.ConnectOptions({
    clientId: "c",
    cleanStart: false,
    keepAliveMs: 30_500,
    sessionExpiryMs: 300_000,
    userName: "alice",
    password,
    will,
    userProperties: [
      ["a", "1"],
      ["a", "2"],
    ],
    receiveMaximum: 7,
    maximumPacketSize: 1 << 20,
    topicAliasMaximum: 4,
    maxSubscriptionIds: 16,
    maxUserProperties: 8,
    incomingQueue: 128,
    incomingQueueBytes: 1 << 20,
    maxInflight: 64,
    maxInflightBytes: 1 << 20,
    maxAliasBytes: 4096,
    maxAddresses: 2,
    connectTimeoutMs: 3000,
    pingTimeoutMs: 2000,
    writeTimeoutMs: 4000,
    requestResponseInformation: true,
    requestProblemInformation: false,
    authenticationMethod: "SCRAM",
    authenticationData: bytes("first"),
  });
  assert.deepEqual([options.clientId, options.cleanStart, options.keepAliveMs], ["c", false, 30_500]);
  assert.equal(options.sessionExpiryMs, 300_000);
  assert.equal(options.userName, "alice");
  assert.equal(options.password, password);
  assert.equal(options.will, will);
  assert.deepEqual(
    options.userProperties,
    [
      ["a", "1"],
      ["a", "2"],
    ],
    "repeats and order survive",
  );
  assert.equal(options.receiveMaximum, 7);
  assert.equal(options.maximumPacketSize, 1 << 20);
  assert.equal(options.topicAliasMaximum, 4);
  assert.equal(options.maxSubscriptionIds, 16);
  assert.equal(options.maxUserProperties, 8);
  assert.equal(options.incomingQueue, 128);
  assert.equal(options.incomingQueueBytes, 1 << 20);
  assert.equal(options.maxInflight, 64);
  assert.equal(options.maxInflightBytes, 1 << 20);
  assert.equal(options.maxAliasBytes, 4096);
  assert.equal(options.maxAddresses, 2);
  assert.deepEqual([options.connectTimeoutMs, options.pingTimeoutMs, options.writeTimeoutMs], [3000, 2000, 4000]);
  assert.equal(options.requestResponseInformation, true);
  assert.equal(options.requestProblemInformation, false);
  assert.equal(options.authenticationMethod, "SCRAM");
  assert.deepEqual(options.authenticationData, bytes("first"));
});

test("options are immutable", () => {
  const options = new mqtt.ConnectOptions({ clientId: "c" });
  assert.throws(() => {
    options.clientId = "other";
  }, TypeError);
  assert.equal(options.clientId, "c");
});

test("a receive maximum of zero is refused by the library", () => {
  // The Receive Maximum is 1 to 65535 (3.1.2.11.3). The library says so,
  // and the refusal is thrown at the line that wrote it.
  assert.throws(() => new mqtt.ConnectOptions({ clientId: "c", receiveMaximum: 0 }), {
    name: "MqttError",
    code: "WEIDA_MQTT_ECONFIGURATION",
    kind: "Configuration",
  });
});

test("a value the C type cannot hold is refused", () => {
  for (const options of [
    { receiveMaximum: 1 << 16 },
    { maximumPacketSize: 2 ** 32 },
    { incomingQueue: -1 },
    { maxInflight: 2n ** 64n },
  ]) {
    assert.throws(() => new mqtt.ConnectOptions({ clientId: "c", ...options }), RangeError);
  }
  // A u64 bound wider than a safe integer is a BigInt.
  new mqtt.ConnectOptions({ clientId: "c", incomingQueueBytes: 2n ** 40n });
});

test("a wrong kind of value is a TypeError", () => {
  for (const options of [
    { will: "status/c" },
    { tls: bytes("pem") },
    { userProperties: ["not a pair"] },
    { keepAliveMs: "60" },
    { receiveMaximum: 1.5 },
    { password: "text" },
    { clientIdentifier: "c" },
  ]) {
    assert.throws(() => new mqtt.ConnectOptions({ clientId: "c", ...options }), TypeError);
  }
});

test("a string with a null byte is refused, not truncated", () => {
  assert.throws(() => new mqtt.ConnectOptions({ clientId: "a\0b" }), RangeError);
});

test("a will is read back as written", () => {
  const will = new mqtt.Will("status/c", bytes("gone"), {
    qos: 2,
    retain: true,
    delayMs: 5000,
    messageExpiryMs: 60_000,
    contentType: "text/plain",
    responseTopic: "status/ack",
    correlationData: bytes("w"),
  });
  assert.equal(will.topic, "status/c");
  assert.deepEqual(will.payload, bytes("gone"));
  assert.deepEqual([will.qos, will.retain], [2, true]);
  assert.deepEqual([will.delayMs, will.messageExpiryMs], [5000, 60_000]);
  assert.deepEqual([will.contentType, will.responseTopic], ["text/plain", "status/ack"]);
  assert.deepEqual(will.correlationData, bytes("w"));
});

test("the will payload defaults to empty", () => {
  assert.deepEqual(new mqtt.Will("status/c").payload, new Uint8Array(0));
});

test("a trust anchor is enough to build the options", () => {
  const options = new mqtt.ConnectOptions({
    clientId: "c",
    tls: new mqtt.Tls({ ca: ANCHOR, serverName: "localhost" }),
  });
  assert.equal(options.tls.serverName, "localhost");
  assert.equal(options.tls.verify, true);
});

test("anchors are an array or one", () => {
  assert.deepEqual(new mqtt.Tls({ ca: ANCHOR }).ca, [ANCHOR]);
  assert.deepEqual(new mqtt.Tls({ ca: [ANCHOR, ANCHOR] }).ca, [ANCHOR, ANCHOR]);
  assert.deepEqual(new mqtt.Tls().ca, []);
});

test("an X509Certificate is an anchor", async () => {
  const { X509Certificate } = await import("node:crypto");
  const certificate = new X509Certificate(ANCHOR);
  new mqtt.ConnectOptions({ clientId: "c", tls: new mqtt.Tls({ ca: certificate, serverName: "localhost" }) });
});

test("verifying with no anchor is refused where the options are built", () => {
  // It could only fail every handshake.
  assert.throws(() => new mqtt.ConnectOptions({ clientId: "c", tls: new mqtt.Tls() }), mqtt.MqttError);
});

test("not verifying needs no anchor", () => {
  new mqtt.ConnectOptions({ clientId: "c", tls: new mqtt.Tls({ verify: false }) });
});

test("text that is not PEM is refused", () => {
  const notPem = bytes("-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n");
  assert.throws(
    () => new mqtt.ConnectOptions({ clientId: "c", tls: new mqtt.Tls({ ca: notPem }) }),
    mqtt.MqttError,
  );
});

test("a server name that is neither a DNS name nor an address is refused", () => {
  assert.throws(
    () =>
      new mqtt.ConnectOptions({
        clientId: "c",
        tls: new mqtt.Tls({ ca: ANCHOR, serverName: "not a name!" }),
      }),
    mqtt.MqttError,
  );
});

test("the shape of the arguments is checked", () => {
  assert.throws(() => new mqtt.Tls({ ca: 42 }), TypeError);
  assert.throws(() => new mqtt.Tls({ ca: ANCHOR, identity: bytes("chain-and-key-in-one") }), TypeError);
  assert.throws(() => new mqtt.Tls({ ca: ANCHOR, identity: { cert: "chain", key: "key" } }), TypeError);
  assert.throws(() => new mqtt.Tls({ ca: ANCHOR, server_name: "localhost" }), TypeError);
});
