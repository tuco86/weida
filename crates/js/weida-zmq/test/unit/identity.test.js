// The three ZeroMQ identities, as three types that convert to nothing. The
// Python package's tests/unit/test_identity.py.
import assert from "node:assert/strict";
import { test } from "node:test";
import { inspect } from "node:util";

import * as zmq from "../../lib/index.js";

const bytes = (s) => new TextEncoder().encode(s);
const hex = (b) => Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");

test("curve keys are taken as 32 bytes or 40 characters of z85", () => {
  const { publicKey, secretKey } = zmq.curveKeypair();
  assert.ok(publicKey instanceof zmq.CurveKey);
  assert.equal(publicKey.bytes.length, 32);
  assert.equal(publicKey.z85.length, 40);
  // Both forms name the same key.
  assert.ok(new zmq.CurveKey(publicKey.bytes).equals(publicKey));
  assert.ok(new zmq.CurveKey(publicKey.z85).equals(publicKey));
  assert.ok(new zmq.CurveKey(bytes(publicKey.z85)).equals(publicKey));
  assert.ok(new zmq.CurveKey(publicKey).equals(publicKey));
  // X25519 derives the public key from the secret one, which is why a CURVE
  // server need not be told its own.
  assert.ok(secretKey.publicKey().equals(publicKey));
  assert.ok(!publicKey.equals(secretKey));
  for (const wrong of [new Uint8Array(0), bytes("too short"), new Uint8Array(31), "Z".repeat(39)]) {
    assert.throws(() => new zmq.CurveKey(wrong), { kind: "EINVAL" });
  }
  assert.throws(() => new zmq.CurveKey(42), TypeError);
});

test("a curve key never shows its octets", () => {
  // CurveKey is one type for the public and the secret half, so none may
  // print: a log line, a stack trace or an assertion diff holding the
  // secret half would be the secret on a disk.
  const { publicKey, secretKey } = zmq.curveKeypair();
  for (const key of [publicKey, secretKey, new zmq.CurveKey(secretKey.z85)]) {
    for (const text of [
      String(key),
      `${key}`,
      inspect(key),
      inspect([key]),
      inspect({ k: key }, { showHidden: true }),
      JSON.stringify(key),
      JSON.stringify({ k: key }),
    ]) {
      assert.ok(!text.includes(key.z85), text);
      assert.ok(!text.toLowerCase().includes(hex(key.bytes)), text);
      assert.ok(!text.includes(key.z85.slice(0, 8)), text);
      assert.match(text, /CurveKey/, "it still says what it is");
    }
  }
});

test("curve keys compare by every octet", () => {
  const octets = Uint8Array.from({ length: 32 }, (_, i) => i);
  const key = new zmq.CurveKey(octets);
  assert.ok(key.equals(new zmq.CurveKey(octets.slice())));
  for (let position = 0; position < 32; position++) {
    const other = octets.slice();
    other[position] ^= 1;
    assert.ok(!key.equals(new zmq.CurveKey(other)), String(position));
  }
  assert.ok(!key.equals(octets), "bytes are not a key");
  assert.ok(!key.equals(key.z85), "nor is its text");
  // The octets handed out are a copy: changing them changes no key.
  const copy = key.bytes;
  copy[0] ^= 1;
  assert.ok(key.equals(new zmq.CurveKey(octets)));
});

test("the three identities are three types that convert to nothing else", () => {
  const key = new zmq.CurveKey(new Uint8Array(32).fill(0x6b));
  const routingId = new zmq.RoutingId(bytes("worker-3"));
  const user = new zmq.ZapUserId("admin");

  assert.ok(!(key instanceof zmq.RoutingId) && !(routingId instanceof zmq.ZapUserId));
  // None of them is any of the others, whatever their octets say.
  assert.ok(!key.equals(routingId));
  assert.ok(!routingId.equals(user));
  assert.ok(!user.equals(key));
  // A routing id is octets a peer asserts about itself, checked here.
  assert.deepEqual(routingId.bytes, bytes("worker-3"));
  assert.ok(routingId.equals(bytes("worker-3")));
  assert.ok(routingId.equals(new zmq.RoutingId(routingId)));
  assert.equal(String(routingId), "RoutingId(worker-3)");
  for (const wrong of [new Uint8Array(0), Uint8Array.of(0, 0x6c), new Uint8Array(256).fill(0x78)]) {
    assert.throws(() => new zmq.RoutingId(wrong), { kind: "EINVAL" });
  }
  assert.throws(() => new zmq.RoutingId("worker-3"), TypeError);
  // A ZAP user id is a string a handler chose.
  assert.ok(user.equals("admin") && user.equals(new zmq.ZapUserId("admin")));
  assert.equal(String(user), "admin");
  assert.throws(() => new zmq.ZapUserId(bytes("admin")), TypeError);
  // And no weida identity exists here to convert to: the module has none.
  assert.deepEqual(
    Object.keys(zmq).filter((name) => /ingerprint|rincipal/.test(name)),
    [],
  );
});
