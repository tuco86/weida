// The values a caller builds and reads: TLS terms, messages, broadcasts, the
// protocol names. The Python package's tests/unit/test_values.py; a path
// read at construction is in test/integration/tls.test.js (it touches the
// filesystem).
import assert from "node:assert/strict";
import { test } from "node:test";
import { inspect } from "node:util";

import * as nng from "../../lib/index.js";

const bytes = (s) => new TextEncoder().encode(s);

// A self-signed EC certificate made once for these tests (valid for a
// century): the library checks that a CA holds PEM certificates, and this
// is one.
const CERTIFICATE = bytes(`-----BEGIN CERTIFICATE-----
MIIBczCCARigAwIBAgIUJxxy9F2cEc/t87YwZ1egYU1gPdUwCgYIKoZIzj0EAwIw
HjEcMBoGA1UEAwwTd2VpZGEgbm5nIHVuaXQgdGVzdDAgFw0yNjEyMDUwNTI4MzBa
GA8yMTI2MTExMTA1MjgzMFowHjEcMBoGA1UEAwwTd2VpZGEgbm5nIHVuaXQgdGVz
dDBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABFnP6KVdVIGEjIaKM5Tj5Be+Gcgf
aBHsm9i9G9DTPP/Ij5W0BJGl5qOt15XauXQK9pi4GMzt1JYQtzHL1b6iPYmjMjAw
MB0GA1UdDgQWBBQ/brxWRsOV8jI84OwjJf9BW4T5+jAPBgNVHRMBAf8EBTADAQH/
MAoGCCqGSM49BAMCA0kAMEYCIQCPiN4OUfV9jpH+IMD8xXPA3y/DQibdoXY5ndwO
KStVWwIhAMgxBl7SGVJnH/5+q34KFiRNuwU8GFBZYyvsMRYwIq4D
-----END CERTIFICATE-----
`);

test("tls defaults to required authentication and nothing else", () => {
  const tls = new nng.Tls();
  assert.equal(tls.authMode, nng.AuthMode.REQUIRED);
  assert.deepEqual([tls.ca, tls.cert, tls.serverName, tls.hasKey], [null, null, null, false]);
});

test("the modes are the library's constants", () => {
  assert.equal(nng.AuthMode.NONE, nng.CONSTANTS.WEIDA_NNG_TLS_AUTH_MODE_NONE);
  assert.equal(nng.AuthMode.OPTIONAL, nng.CONSTANTS.WEIDA_NNG_TLS_AUTH_MODE_OPTIONAL);
  assert.equal(nng.AuthMode.REQUIRED, nng.CONSTANTS.WEIDA_NNG_TLS_AUTH_MODE_REQUIRED);
  assert.equal(new nng.Tls({ authMode: 0 }).authMode, nng.AuthMode.NONE);
  assert.throws(() => new nng.Tls({ authMode: 7 }), (error) => error instanceof RangeError && /authMode/.test(error.message));
});

test("a ca that holds no pem certificate is refused where it is written", () => {
  assert.throws(() => new nng.Tls({ ca: bytes("this is not a certificate") }), (refused) => refused.kind === "EINVAL");
});

test("a ca as pem bytes, a certificate object or an array of them is accepted", async () => {
  assert.equal(new nng.Tls({ ca: CERTIFICATE }).ca, CERTIFICATE);
  const both = new TextDecoder().decode(new nng.Tls({ ca: [CERTIFICATE, CERTIFICATE] }).ca);
  assert.equal(both.split("BEGIN CERTIFICATE").length - 1, 2);
  const { X509Certificate } = await import("node:crypto");
  const object = new nng.Tls({ ca: new X509Certificate(CERTIFICATE) }).ca;
  assert.match(new TextDecoder().decode(object), /BEGIN CERTIFICATE/);
});

test("the key is write only", () => {
  const tls = new nng.Tls({ cert: CERTIFICATE, key: bytes("-----BEGIN PRIVATE KEY-----\n") });
  assert.equal(tls.hasKey, true);
  assert.ok(!("key" in tls), "nothing reads the key back");
  assert.doesNotMatch(inspect(tls, { showHidden: true }), /PRIVATE/);
});

test("the server name is a string", () => {
  assert.equal(new nng.Tls({ serverName: "localhost" }).serverName, "localhost");
  assert.throws(() => new nng.Tls({ serverName: 7 }), TypeError);
});

test("a tls is an immutable value", () => {
  const tls = new nng.Tls();
  assert.throws(() => {
    tls.serverName = "elsewhere";
  }, TypeError);
});

test("options carry the tls they were given", () => {
  const tls = new nng.Tls({ ca: CERTIFICATE, serverName: "localhost" });
  assert.equal(new nng.SocketOptions({ tls }).tls, tls);
});

test("a message is a header and a body", () => {
  const message = new nng.Message(bytes("body"), { header: Uint8Array.of(0, 0, 0, 1) });
  assert.deepEqual([...message.header], [0, 0, 0, 1]);
  assert.deepEqual(message.body, bytes("body"));
  assert.equal(new nng.Message().body.length, 0);
  assert.equal(new nng.Message().header.length, 0);
});

test("messages compare by value", () => {
  assert.deepEqual(new nng.Message(bytes("a"), { header: bytes("h") }), new nng.Message(bytes("a"), { header: bytes("h") }));
  assert.notDeepEqual(new nng.Message(bytes("a")), new nng.Message(bytes("a"), { header: bytes("h") }));
});

test("a message goes out header first and comes back as it arrived", async () => {
  // Over inproc between two raw PAIR v0 sockets, which add no header of
  // their own: the receive is the wire form, header words in front of the
  // body.
  const context = new nng.Context({ workerThreads: 1 });
  const first = new nng.RawSocket(context, "pair0");
  const second = new nng.RawSocket(context, "pair0");
  const url = await first.listen("inproc://a-message-round-trip");
  await second.dial(url);
  await second.send(new nng.Message(bytes("body"), { header: Uint8Array.of(0, 0, 0, 7) }));
  const { message } = await first.recv();
  assert.deepEqual(message, new nng.Message(Uint8Array.of(0, 0, 0, 7, ...bytes("body"))));
  await second.send(new nng.Message());
  assert.deepEqual((await first.recv()).message, new nng.Message());
  context.drop();
});

test("a broadcast counts both numbers", () => {
  const broadcast = new nng.Broadcast(2, 1);
  assert.deepEqual([broadcast.queued, broadcast.dropped], [2, 1]);
  assert.deepEqual(broadcast, new nng.Broadcast(2, 1));
  assert.match(inspect(broadcast), /queued: 2/);
});

test("a broadcast is immutable", () => {
  assert.throws(() => {
    new nng.Broadcast(1, 0).queued = 5;
  }, TypeError);
});

test("the protocol names are the eleven the library has", () => {
  assert.deepEqual(Object.keys(nng.PROTOCOLS).sort(), [
    "bus",
    "pair0",
    "pair1",
    "pub",
    "pull",
    "push",
    "rep",
    "req",
    "respondent",
    "sub",
    "surveyor",
  ]);
  const constants = Object.entries(nng.CONSTANTS)
    .filter(([name]) => name.startsWith("WEIDA_NNG_PROTOCOL_"))
    .map(([, value]) => value)
    .sort();
  assert.deepEqual(Object.values(nng.PROTOCOLS).sort(), constants);
});

test("the protocol constants are the wire values", () => {
  assert.equal(nng.PROTOCOLS.req, 0x30);
  assert.equal(nng.PROTOCOLS.rep, 0x31);
  assert.equal(nng.PROTOCOLS.pair1, 0x11);
  assert.equal(nng.PROTOCOLS.bus, 0x70);
});
