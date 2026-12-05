// The surface that needs no broker: the values, the matcher, the refusals.
// Every one of these is a rule of MQTT 5.0 enforced before a byte is sent,
// so none of them needs a connection, which is the point: a binding that
// could only be tested against a broker would be one whose configuration
// errors all arrived as protocol errors. (The Python package's
// tests/unit/test_values.py, case for case.)
import assert from "node:assert/strict";
import { test } from "node:test";

import * as mqtt from "../../lib/index.js";
import native from "../../lib/native.js";

const bytes = (s) => new TextEncoder().encode(s);

test("a message carries what a publisher sets", () => {
  const message = new mqtt.Message("room/12/temperature", bytes("21.5"), {
    qos: 2,
    retain: true,
    contentType: "text/plain",
    responseTopic: "room/12/ack",
    correlationData: bytes("req-7"),
    messageExpiryMs: 60_000,
    payloadFormatUtf8: true,
    userProperties: [
      ["unit", "celsius"],
      ["unit", "C"],
    ],
  });
  assert.equal(message.topic, "room/12/temperature");
  assert.deepEqual(message.payload, bytes("21.5"));
  assert.equal(message.qos, 2);
  assert.equal(message.retain, true);
  assert.deepEqual(message.userProperties, [
    ["unit", "celsius"],
    ["unit", "C"],
  ]);
  assert.ok(Object.isFrozen(message));
});

test("the payload defaults to empty rather than null", () => {
  // An MQTT payload may be zero length (3.3.3); null is not a payload.
  assert.deepEqual(new mqtt.Message("a/b").payload, new Uint8Array(0));
});

test("a string payload is refused", () => {
  // MQTT payloads are opaque bytes and the Payload Format Indicator is a
  // hint the publisher sets, not an encoding the protocol applies
  // (3.3.2.3.2). Encoding a string silently would be inventing one.
  assert.throws(() => new mqtt.Message("a/b", "not bytes"), TypeError);
});

test("the delete is retain one and an empty payload", () => {
  // [MQTT-3.3.1-6]: it removes the retained message, is delivered to
  // current subscribers as a normal message, and is itself not stored.
  const remove = mqtt.Message.deleteRetained("room/12/temperature", { qos: 1 });
  assert.equal(remove.retain, true);
  assert.deepEqual(remove.payload, new Uint8Array(0));
  assert.equal(remove.qos, 1);
});

test("qos outside zero, one and two is refused", () => {
  for (const qos of [3, 4, 255]) {
    assert.throws(() => new mqtt.Message("a/b", bytes("x"), { qos }), RangeError, `QoS ${qos}`);
  }
  assert.throws(() => new mqtt.Message("a/b", bytes("x"), { qos: "1" }), TypeError);
});

test("an unknown option is a TypeError", () => {
  assert.throws(() => new mqtt.Message("a/b", null, { qso: 1 }), TypeError);
  assert.throws(() => new mqtt.Subscription("a/b", { retain_handling: 1 }), TypeError);
});

test("a subscription carries the four options of 3.8.3.1", () => {
  const subscription = new mqtt.Subscription("room/+/temperature", {
    qos: 2,
    noLocal: true,
    retainAsPublished: true,
    retainHandling: 2,
  });
  assert.equal(subscription.filter, "room/+/temperature");
  assert.equal(subscription.qos, 2);
  assert.equal(subscription.noLocal, true);
  assert.equal(subscription.retainAsPublished, true);
  assert.equal(subscription.retainHandling, 2);
  assert.equal(subscription.shared, false);
});

test("retain handling three is a protocol error and not a value", () => {
  // "It is a Protocol Error to send a Retain Handling of 3" (3.8.3.1), so
  // it is refused here rather than on the wire.
  assert.throws(() => new mqtt.Subscription("a/+", { qos: 1, retainHandling: 3 }), (error) => {
    assert.ok(error instanceof RangeError);
    assert.match(error.message, /3/);
    return true;
  });
});

test("a share prefix makes a subscription shared", () => {
  assert.equal(new mqtt.Subscription("$share/group/room/+", { qos: 1 }).shared, true);
  assert.equal(new mqtt.Subscription("room/+", { qos: 1 }).shared, false);
  assert.deepEqual(mqtt.splitShared("$share/group/room/+"), { name: "group", filter: "room/+" });
  assert.equal(mqtt.splitShared("room/+"), null);
});

test("the specification's own worked examples match", () => {
  // `#` matches the parent level as well as everything below it, which is
  // the case a plausible matcher gets wrong.
  assert.equal(mqtt.matches("sport/tennis/player1/#", "sport/tennis/player1"), true);
  assert.equal(mqtt.matches("sport/tennis/player1/#", "sport/tennis/player1/ranking"), true);
  assert.equal(mqtt.matches("sport/#", "sport"), true);
  // `sport/+` matches `sport/` but not `sport`: an empty level is a level.
  assert.equal(mqtt.matches("sport/+", "sport/"), true);
  assert.equal(mqtt.matches("sport/+", "sport"), false);
  assert.equal(mqtt.matches("sport/tennis/+", "sport/tennis/player1/ranking"), false);
  // `/finance` matches `+/+` and `/+` but not `+`.
  assert.equal(mqtt.matches("+/+", "/finance"), true);
  assert.equal(mqtt.matches("/+", "/finance"), true);
  assert.equal(mqtt.matches("+", "/finance"), false);
});

test("a leading wildcard never matches a dollar topic", () => {
  // [MQTT-4.7.2-1], and the rule is about the filter's first character:
  // `$SYS/+` is fine.
  assert.equal(mqtt.matches("#", "$SYS/broker/uptime"), false);
  assert.equal(mqtt.matches("+/broker/uptime", "$SYS/broker/uptime"), false);
  assert.equal(mqtt.matches("$SYS/#", "$SYS/broker/uptime"), true);
  assert.equal(mqtt.matches("$SYS/+/uptime", "$SYS/broker/uptime"), true);
  // And only `$` topics are excluded.
  assert.equal(mqtt.matches("#", "SYS/broker/uptime"), true);
});

test("a shared filter matches on its filter alone", () => {
  // "Neither $share nor the ShareName is considered when matching."
  assert.equal(mqtt.matches("$share/g/sport/+", "sport/tennis"), true);
  assert.equal(mqtt.matches("$share/g/sport/+", "other/tennis"), false);
});

test("the grammar of 4.7.1", () => {
  for (const legal of ["sport", "sport/tennis/#", "sport/+/player1", "+", "#", "/", "$SYS/#"]) {
    mqtt.checkTopicFilter(legal);
  }
  for (const illegal of ["sport/tennis#", "sport/#/ranking", "sp+rt", "", "$share/g"]) {
    assert.throws(() => mqtt.checkTopicFilter(illegal), mqtt.MqttError, JSON.stringify(illegal));
  }
});

test("a topic name is not a pattern", () => {
  mqtt.checkTopicName("room/12/temperature");
  mqtt.checkTopicName("$SYS/broker/uptime");
  for (const illegal of ["room/+", "room/#", ""]) {
    assert.throws(
      () => mqtt.checkTopicName(illegal),
      { kind: "InvalidTopic" },
      JSON.stringify(illegal),
    );
  }
  // A zero-length name is legal with an established Topic Alias (3.3.2.1).
  mqtt.checkTopicName("", { allowEmpty: true });
});

test("every reason code is its own kind under one class", () => {
  // A sample across the seven groups. One kind per name and not per packet:
  // NotAuthorized is 0x87 in CONNACK, PUBACK, SUBACK, UNSUBACK and
  // DISCONNECT alike. The byte is on the error, because the kind is what a
  // caller branches on and the byte is what a caller logs.
  const DISCONNECTED = mqtt.CONSTANTS.WEIDA_MQTT_ESERVER_DISCONNECTED;
  for (const [kind, code] of [
    ["NotAuthorized", 0x87],
    ["RetainNotSupported", 0x9a],
    ["QosNotSupported", 0x9b],
    ["SharedSubscriptionsNotSupported", 0x9e],
    ["SubscriptionIdentifiersNotSupported", 0xa1],
    ["WildcardSubscriptionsNotSupported", 0xa2],
    ["TopicAliasInvalid", 0x94],
    ["ReceiveMaximumExceeded", 0x93],
    ["SessionTakenOver", 0x8e],
    ["KeepAliveTimeout", 0x8d],
    ["TopicFilterInvalid", 0x8f],
  ]) {
    const error = errorOf(DISCONNECTED, code);
    assert.ok(error instanceof mqtt.MqttError, kind);
    assert.equal(error.kind, kind);
    assert.equal(error.reasonCode, code);
  }
  const refused = errorOf(mqtt.CONSTANTS.WEIDA_MQTT_ECONNECTION_REFUSED, 0x86);
  assert.equal(refused.kind, "BadUserNameOrPassword");
});

test("the failures with no reason code are kinds too", () => {
  // MQTT gives these no byte, and a binding that left them as a plain Error
  // would have thrown the branch away.
  for (const [name, kind] of [
    ["ENOT_CONNECTED", "NotConnected"],
    ["ECONNECTION_CLOSED", "ConnectionClosed"],
    ["ETIMEOUT", "Timeout"],
    ["ECONFIGURATION", "Configuration"],
    ["EINVALID_TOPIC", "InvalidTopic"],
    ["ESESSION_PRESENT_WITHOUT_STATE", "SessionPresentWithoutState"],
    ["EQUOTA_EXHAUSTED", "QuotaExhausted"],
    ["EACKNOWLEDGEMENT_LENGTH_MISMATCH", "AcknowledgementLengthMismatch"],
  ]) {
    const error = errorOf(mqtt.CONSTANTS[`WEIDA_MQTT_${name}`], null);
    assert.ok(error instanceof mqtt.MqttError, name);
    assert.equal(error.kind, kind);
    assert.equal(error.reasonCode, null);
  }
});

test("an unusable option is refused where it is written", () => {
  // Authentication Data without an Authentication Method is a Protocol
  // Error ([MQTT-3.1.2-33]); refused at construction, so the error names
  // the option rather than the broker naming a byte.
  assert.throws(
    () => new mqtt.ConnectOptions({ clientId: "c", authenticationData: bytes("x") }),
    (error) => {
      assert.ok(error instanceof mqtt.MqttError);
      assert.match(error.message.toLowerCase(), /authentication/);
      return true;
    },
  );
});

test("a will topic is a topic name", () => {
  // [MQTT-3.1.3-10]: no wildcards, never zero-length, and the Topic Alias
  // exception cannot apply, because no alias exists before the CONNACK.
  for (const illegal of ["status/+", "status/#", ""]) {
    assert.throws(
      () => new mqtt.ConnectOptions({ clientId: "c", will: new mqtt.Will(illegal, bytes("gone")) }),
      mqtt.MqttError,
      JSON.stringify(illegal),
    );
  }
  new mqtt.ConnectOptions({ clientId: "c", will: new mqtt.Will("status/c", bytes("gone")) });
});

test("keep alive zero is legal and means off", () => {
  // 3.1.2.10: zero disables the mechanism entirely, and with it the
  // server's liveness detection.
  assert.equal(new mqtt.ConnectOptions({ clientId: "c", keepAliveMs: 0 }).keepAliveMs, 0);
});

test("a negative interval is refused", () => {
  for (const options of [{ keepAliveMs: -1 }, { sessionExpiryMs: -1 }, { connectTimeoutMs: -1 }]) {
    assert.throws(
      () => new mqtt.ConnectOptions({ clientId: "c", ...options }),
      RangeError,
      JSON.stringify(options),
    );
  }
});

function errorOf(code, reason) {
  return native.errorWith(code, reason, "why", null, 0);
}
