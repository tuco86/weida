// The values that cross the boundary, built and read back through the C
// library in this process: a message encoded and decoded, a terminus
// encoded and decoded, an outcome made and read. No socket is involved: the
// library's builders are the ones a send would use, and a message's octets
// are what a delivery's payload is. The Python package's
// tests/unit/test_values.py.
import assert from "node:assert/strict";
import { resolve } from "node:path";
import { test } from "node:test";
import { pathToFileURL } from "node:url";

import * as amqp from "../../lib/index.js";
import native from "../../lib/native.js";
import { buildOutcome, buildTls, outcomeFrom } from "../../lib/values.js";

const { AmqpSymbol, Described, Message, Source, Target, Uuid } = amqp;
const bytes = (s) => new TextEncoder().encode(s);
const sections = (message) => amqp.decodeMessage(message.encode());
const isKind = (kind) => (error) => error instanceof amqp.AmqpError && error.kind === kind;

// ---- the message ----

test("bytes are one data section", () => {
  const read = sections(new Message(bytes("an order")));
  assert.deepEqual(read.body, bytes("an order"));
  assert.equal(read.header, null);
  assert.equal(read.properties, null);
  assert.equal(read.applicationProperties, null);
});

test("a text body is an amqp-value string", () => {
  assert.equal(sections(new Message("an order", { text: true })).body, "an order");
});

test("a value body is any value", () => {
  const value = { a: [1, 2.5, null], b: bytes("x") };
  assert.deepEqual(sections(new Message(null, { value })).body, value);
});

test("a body and a value are two bodies", () => {
  assert.throws(() => new Message(bytes("x"), { value: 1 }), TypeError);
  assert.throws(() => new Message(), { name: "TypeError", message: /needs a body/ });
});

test("durable is a header", () => {
  const { header } = sections(new Message(bytes("x"), { durable: true }));
  assert.equal(header.durable, true);
  assert.equal(header.priority, 4, "the specification's default");
  assert.equal(header.ttlMs, null);
});

test("no header is sent for the defaults", () => {
  assert.equal(sections(new Message(bytes("x"))).header, null);
});

test("every header field", () => {
  const message = new Message(bytes("x"), { priority: 7, ttlMs: 1500, firstAcquirer: true, deliveryCount: 2 });
  assert.deepEqual(sections(message).header, {
    durable: false,
    priority: 7,
    ttlMs: 1500,
    firstAcquirer: true,
    deliveryCount: 2,
  });
});

test("every property", () => {
  const message = new Message(bytes("x"), {
    messageId: "m-1",
    correlationId: 7,
    userId: bytes("guest"),
    to: "/queues/in",
    subject: "order",
    replyTo: "/queues/out",
    contentType: "text/plain",
    contentEncoding: "gzip",
    groupId: "g",
    replyToGroupId: "rg",
    groupSequence: 3,
    absoluteExpiryTime: 2_000,
    creationTime: 1_000,
  });
  assert.deepEqual(sections(message).properties, {
    messageId: "m-1",
    correlationId: 7,
    userId: bytes("guest"),
    to: "/queues/in",
    subject: "order",
    replyTo: "/queues/out",
    contentType: "text/plain",
    contentEncoding: "gzip",
    groupId: "g",
    replyToGroupId: "rg",
    groupSequence: 3,
    absoluteExpiryTime: 2_000,
    creationTime: 1_000,
  });
});

test("an identifier is one of four types", () => {
  const uuid = new Uuid("00000000-0000-0000-0000-000000001234");
  for (const [given, read] of [
    ["s", "s"],
    [5, 5],
    [2n ** 64n - 1n, 2n ** 64n - 1n],
    [bytes("b"), bytes("b")],
    [uuid, uuid],
  ]) {
    assert.deepEqual(sections(new Message(new Uint8Array(0), { messageId: given })).properties.messageId, read);
  }
  assert.throws(() => new Message(new Uint8Array(0), { messageId: 1.5 }), TypeError);
  assert.throws(() => new Message(new Uint8Array(0), { correlationId: true }), TypeError);
  assert.throws(() => new Message(new Uint8Array(0), { correlationId: -1 }), RangeError);
});

test("a time is milliseconds or a date", () => {
  const moment = new Date(Date.UTC(2026, 0, 2, 3, 4, 5));
  const message = new Message(new Uint8Array(0), { creationTime: moment });
  assert.equal(sections(message).properties.creationTime, moment.getTime());
  assert.throws(() => new Message(new Uint8Array(0), { creationTime: new Date(Number.NaN) }), RangeError);
});

test("application properties keep their order and types", () => {
  const properties = {
    none: null,
    flag: true,
    count: -3,
    big: 2n ** 64n - 1n,
    ratio: 0.5,
    text: "t",
    sym: new AmqpSymbol("s"),
    bytes: bytes("b"),
    id: new Uuid("00000000-0000-0000-0000-000000000009"),
  };
  const read = sections(new Message(new Uint8Array(0), { applicationProperties: properties })).applicationProperties;
  assert.deepEqual(Object.keys(read), Object.keys(properties));
  assert.deepEqual(read, properties);
});

test("a property the section cannot hold is refused", () => {
  // Part 3 section 3.2.5: simple values only; the library refuses a list.
  assert.throws(() => sections(new Message(new Uint8Array(0), { applicationProperties: { k: [1] } })), amqp.AmqpError);
  assert.throws(() => new Message(new Uint8Array(0), { applicationProperties: [["k", 1]] }), TypeError);
  assert.throws(() => new Message(new Uint8Array(0), { applicationProperties: new Map([[1, 1]]) }), TypeError);
});

test("annotations and the footer are maps with symbol keys", () => {
  const message = new Message(new Uint8Array(0), {
    messageAnnotations: { "x-opt-a": 1 },
    deliveryAnnotations: { "x-opt-b": "two" },
    footer: { "x-opt-c": bytes("sig") },
  });
  const read = sections(message);
  assert.deepEqual(read.messageAnnotations, { "x-opt-a": 1 });
  assert.deepEqual(read.deliveryAnnotations, { "x-opt-b": "two" });
  assert.deepEqual(read.footer, { "x-opt-c": bytes("sig") });
  // The keys went on the wire as symbols: the encoding says so.
  assert.ok(Buffer.from(message.encode()).includes(Buffer.from([0xa3, 7, ...bytes("x-opt-a")])));
});

test("a section that is not a map is refused", () => {
  assert.throws(() => new Message(new Uint8Array(0), { footer: [1] }), { name: "TypeError", message: /footer/ });
});

test("a message is immutable", () => {
  const message = new Message(bytes("x"));
  assert.throws(() => {
    message.subject = "late";
  }, TypeError);
});

test("a delivery, an outcome and the snapshots are not built", () => {
  for (const Class of [amqp.Delivery, amqp.Outcome, amqp.Credit, amqp.Windows, amqp.Negotiated]) {
    assert.throws(() => new Class(), TypeError, Class.name);
  }
});

test("the bare message is the octets after the header and the annotations", () => {
  const message = new Message(bytes("x"), { durable: true, subject: "s", deliveryAnnotations: { "x-opt": 1 } });
  const octets = message.encode();
  const read = amqp.decodeMessage(octets);
  // The bare message starts with the properties section (0x73).
  assert.deepEqual([...read.bareMessage.subarray(0, 3)], [0x00, 0x53, 0x73]);
  assert.equal(read.bareMessage.buffer, octets.buffer, "a view of the octets, not a copy");
});

test("octets that are not a message are a decode failure", () => {
  assert.throws(() => amqp.decodeMessage(Uint8Array.of(0x00, 0x53, 0x75, 0xa0, 0xff)), isKind("Decode"));
});

// ---- termini ----

test("a source with everything set", () => {
  const selector = new Described(new AmqpSymbol("apache.org:selector-filter:string"), "color = 'red'");
  const source = new Source("/queues/in", {
    durable: "unsettled-state",
    expiryPolicy: "never",
    timeoutSeconds: 60,
    distributionMode: "copy",
    filter: { selector },
    defaultOutcome: new Described(new AmqpSymbol("amqp:released:list"), []),
    outcomes: ["amqp:accepted:list", "amqp:released:list"],
    capabilities: ["queue"],
  });
  const back = Source.decode(source.encode());
  assert.ok(back instanceof Source);
  assert.equal(back.address, "/queues/in");
  assert.equal(back.durable, "unsettled-state");
  assert.equal(back.expiryPolicy, "never");
  assert.equal(back.timeoutSeconds, 60);
  assert.equal(back.distributionMode, "copy");
  assert.deepEqual(back.filter, { selector });
  assert.deepEqual(back.defaultOutcome, new Described(new AmqpSymbol("amqp:released:list"), []));
  assert.deepEqual(back.outcomes, ["amqp:accepted:list", "amqp:released:list"]);
  assert.deepEqual(back.capabilities, ["queue"]);
  assert.equal(back.dynamic, false);
});

test("a dynamic target", () => {
  const target = new Target(null, {
    dynamic: true,
    dynamicNodeProperties: { "lifetime-policy": 1 },
    capabilities: ["temporary-queue"],
  });
  const back = Target.decode(target.encode());
  assert.ok(back instanceof Target);
  assert.equal(back.dynamic, true);
  assert.equal(back.address, null);
  assert.deepEqual(back.dynamicNodeProperties, { "lifetime-policy": 1 });
  assert.deepEqual(back.capabilities, ["temporary-queue"]);
});

test("what is not set reads as the library's default", () => {
  const back = Source.decode(new Source("q").encode());
  assert.deepEqual([back.durable, back.expiryPolicy, back.distributionMode], ["none", "session-end", null]);
  assert.equal(back.filter, null);
});

test("a name outside the set is refused with the names", () => {
  for (const build of [
    () => new Source("q", { durable: "forever" }),
    () => new Target("q", { expiryPolicy: "whenever" }),
    () => new Source("q", { distributionMode: "split" }),
  ]) {
    assert.throws(build, (error) => isKind("Configuration")(error) && /the names are/.test(error.message));
  }
});

test("a terminus is a value", () => {
  assert.deepEqual(new Source("q", { durable: "none" }), new Source("q", { durable: "none" }));
  assert.notDeepEqual(new Source("q"), new Source("r"));
  assert.notDeepEqual(new Source("q"), new Target("q"));
  assert.throws(() => {
    new Source("q").address = "r";
  }, TypeError);
});

// ---- outcomes ----

function settleAs(name, fields = {}) {
  const handle = buildOutcome(name, fields);
  try {
    return outcomeFrom(native.outcomeRead(handle));
  } finally {
    native.drop(handle);
  }
}

test("the four states", () => {
  for (const [name, redelivered, counts] of [
    ["accepted", false, false],
    ["rejected", false, true],
    ["released", true, false],
    ["modified", true, false],
  ]) {
    const outcome = settleAs(name);
    assert.equal(outcome.name, name);
    assert.equal(String(outcome), name);
    assert.equal(outcome.mayBeRedelivered, redelivered, name);
    assert.equal(outcome.incrementsDeliveryCount, counts, name);
  }
});

test("a rejection carries its reason", () => {
  assert.deepEqual(settleAs("rejected", { condition: "amqp:not-allowed", description: "no" }).error, {
    condition: "amqp:not-allowed",
    description: "no",
  });
  assert.deepEqual(settleAs("rejected", { condition: "amqp:not-allowed" }).error, {
    condition: "amqp:not-allowed",
    description: null,
  });
  assert.equal(settleAs("rejected").error, null);
});

test("a modification's flags are tri-state", () => {
  const unset = settleAs("modified");
  assert.equal(unset.deliveryFailed, null);
  assert.equal(unset.undeliverableHere, null);
  const flagged = settleAs("modified", { deliveryFailed: true, undeliverableHere: false });
  assert.equal(flagged.deliveryFailed, true);
  assert.equal(flagged.undeliverableHere, false);
  assert.equal(flagged.incrementsDeliveryCount, true, "a failed delivery counts against a redelivery limit");
});

test("a modification carries annotations", () => {
  assert.deepEqual(settleAs("modified", { messageAnnotations: { "x-opt": 1 } }).messageAnnotations, { "x-opt": 1 });
});

test("received is not an outcome", () => {
  assert.throws(() => buildOutcome("received"), (e) => isKind("Configuration")(e) && /non-terminal/.test(e.message));
});

test("a misspelled name is refused, not defaulted", () => {
  assert.throws(
    () => buildOutcome("acccepted"),
    (e) => isKind("Configuration")(e) && /accepted, rejected, released, modified/.test(e.message),
  );
});

test("an outcome is its name and nothing else", () => {
  const outcome = settleAs("released");
  assert.equal(`${outcome}`, "released");
  assert.notEqual(outcome.name, "accepted");
  assert.ok(Object.isFrozen(outcome));
});

// ---- TLS ----

test("a tls client builds the library's terms", () => {
  const terms = new amqp.TlsClient({ verify: false, serverName: "example.org" });
  const handle = buildTls(terms);
  native.drop(handle);
  assert.equal(terms.serverName, "example.org");
  assert.equal(terms.verify, false);
});

test("an authority is bytes, a path or a list", () => {
  // A file URL is absolute on its platform: `file:///ca.pem` names no drive on Windows.
  for (const ca of [bytes("pem"), "ca.pem", pathToFileURL(resolve("ca.pem")), ["ca.pem", bytes("pem")]]) {
    new amqp.TlsClient({ ca });
  }
  assert.throws(() => new amqp.TlsClient({ ca: 5 }), TypeError);
  assert.throws(() => new amqp.TlsClient({ ca: [bytes("pem"), 5] }), TypeError);
});

test("an identity is a chain and a key", () => {
  assert.throws(() => new amqp.TlsClient({ identity: bytes("just one thing") }), {
    name: "TypeError",
    message: /identity/,
  });
});

test("what is not pem is refused where the connection is configured", async () => {
  // Refused while the options are built, before any socket.
  await assert.rejects(
    amqp.connect("127.0.0.1", 1, { tls: new amqp.TlsClient({ ca: bytes("not a certificate") }) }),
    isKind("Configuration"),
  );
});
