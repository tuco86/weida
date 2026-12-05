// The small AMQP codec the JavaScript side needs for the sections the
// library carries as bytes: exact encodings, a round trip of every shape,
// and what a value this codec cannot spell does. The Python package's
// tests/unit/test_amqp_value.py.
import assert from "node:assert/strict";
import { test } from "node:test";

import { AmqpSymbol, Described, Uuid, decode, encode } from "../../lib/index.js";

const hex = (s) => Uint8Array.from((s.match(/../g) ?? []).map((b) => Number.parseInt(b, 16)));
const be64 = (n) => {
  const out = new Uint8Array(8);
  new DataView(out.buffer).setBigInt64(0, BigInt(n));
  return out;
};
const cat = (...parts) => Uint8Array.from(parts.flatMap((p) => [...p]));
const ascii = (s) => new TextEncoder().encode(s);

test("the scalars encode as the specification has them", () => {
  assert.deepEqual(encode(null), hex("40"));
  assert.deepEqual(encode(true), hex("41"));
  assert.deepEqual(encode(false), hex("42"));
  assert.deepEqual(encode(-2), cat([0x81], be64(-2)));
  const ulong = new Uint8Array(8);
  new DataView(ulong.buffer).setBigUint64(0, 2n ** 63n);
  assert.deepEqual(encode(2n ** 63n), cat([0x80], ulong));
  const double = new Uint8Array(8);
  new DataView(double.buffer).setFloat64(0, 1.5);
  assert.deepEqual(encode(1.5), cat([0x82], double));
  assert.deepEqual(encode("a"), hex("a10161"));
  assert.deepEqual(encode(new AmqpSymbol("a")), hex("a30161"));
  assert.deepEqual(encode(Uint8Array.of(0x61, 0x62)), hex("a0026162"));
  assert.deepEqual(encode(new Uuid("00000000-0000-0000-0000-000000000001")), hex("9800000000000000000000000000000001"));
  assert.deepEqual(encode([]), hex("45"));
});

test("a long string takes the four octet length", () => {
  const text = "x".repeat(300);
  assert.deepEqual(encode(text), cat(hex("b10000012c"), ascii(text)));
  assert.equal(decode(encode(text)), text);
});

test("a map of annotations has symbol keys", () => {
  // String keys are symbols in an annotation-like section, strings
  // elsewhere.
  const symbols = encode({ "x-opt": 1 }, { symbolKeys: true });
  assert.equal(symbols[0], 0xd1);
  assert.ok(Buffer.from(symbols).includes(Buffer.from(hex("a305782d6f7074"))));
  assert.ok(Buffer.from(encode({ "x-opt": 1 })).includes(Buffer.from(hex("a105782d6f7074"))));
});

const ROUND_TRIPS = [
  ["null", null],
  ["true", true],
  ["false", false],
  ["zero", 0],
  ["the least long", -(2n ** 63n)],
  ["the greatest ulong", 2n ** 64n - 1n],
  ["a double", 3.25],
  ["a string", "text"],
  ["a string past ASCII", "ünïcode"],
  ["a symbol", new AmqpSymbol("sym")],
  ["binary", Uint8Array.of(0x00, 0xff)],
  ["a nested list", [1, "two", [3.5, null]]],
  ["a map", { a: 1, b: [true] }],
  ["a map of a described value", { k: new Described(new AmqpSymbol("d"), [1, 2]) }],
  ["a described value with a numeric descriptor", new Described(7, "x")],
  ["a uuid", new Uuid("6ba7b810-9dad-11d1-80b4-00c04fd430c8")],
  ["a map with integer keys", new Map([[1, "one"], [2, "two"]])],
];

for (const [name, value] of ROUND_TRIPS) {
  test(`a value survives a round trip: ${name}`, () => {
    assert.deepEqual(decode(encode(value, { symbolKeys: true })), value);
  });
}

test("the compact encodings a peer sends are read", () => {
  assert.equal(decode(hex("43")), 0);
  assert.equal(decode(hex("44")), 0);
  assert.equal(decode(hex("5205")), 5);
  assert.equal(decode(hex("55fe")), -2);
  assert.equal(decode(hex("5601")), true);
  assert.equal(decode(hex("5324")), 0x24);
  assert.deepEqual(decode(hex("c003015207")), [7]);
  assert.deepEqual(decode(hex("c1050252015202")), new Map([[1, 2]]));
  assert.equal(decode(cat([0x83], be64(1700000000000))), 1700000000000);
  assert.equal(decode(hex("730000263a")), "\u263a");
});

test("an array is a list", () => {
  // array8 of three smalluints: size 5 (count, constructor, three elements).
  assert.deepEqual(decode(hex("e0050352010203")), [1, 2, 3]);
});

test("a symbol is its own type and keys a map by its text", () => {
  const back = decode(encode(new AmqpSymbol("x")));
  assert.ok(back instanceof AmqpSymbol);
  assert.equal(String(back), "x");
  assert.deepEqual(decode(encode(new Map([[new AmqpSymbol("x"), 1]]))), { x: 1 });
});

test("a long past the safe integers is a BigInt", () => {
  assert.equal(decode(encode(2n ** 60n)), 2n ** 60n);
  assert.equal(decode(encode(2 ** 52)), 2 ** 52);
});

const BAD = [
  ["nothing", ""],
  ["a string cut short", "a1056162"],
  ["a long cut short", "8100"],
  ["a list longer than its octets", "d00000001000000001"],
  ["two values", "4040"],
  ["an unknown constructor", "01"],
];

for (const [name, octets] of BAD) {
  test(`octets that are not one value are refused: ${name}`, () => {
    assert.throws(() => decode(hex(octets || "")), RangeError);
  });
}

test("what has no encoding is refused naming the type", () => {
  assert.throws(() => encode(new (class Thing {})()), { name: "TypeError", message: /Thing/ });
  assert.throws(() => encode(undefined), TypeError);
  assert.throws(() => encode(2n ** 64n), RangeError);
});

test("a symbol is ascii and a uuid is sixteen octets", () => {
  assert.throws(() => new AmqpSymbol("ü"), RangeError);
  assert.throws(() => new Uuid("not a uuid"), RangeError);
  assert.throws(() => new Uuid(new Uint8Array(15)), RangeError);
  const uuid = new Uuid("6BA7B810-9DAD-11D1-80B4-00C04FD430C8");
  assert.equal(String(uuid), "6ba7b810-9dad-11d1-80b4-00c04fd430c8");
  assert.deepEqual(new Uuid(uuid.bytes), uuid);
});
