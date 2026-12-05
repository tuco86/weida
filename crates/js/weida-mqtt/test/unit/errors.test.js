// MQTT's reason codes as the kinds of one error class: the family, the
// mapping from what the library recorded, and the fields every error
// carries. The Python package's tests/unit/test_errors.py, where a class
// there is a `kind` here (docs/libraries/mqtt-js.md section 3).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as mqtt from "../../lib/index.js";
import native from "../../lib/native.js";
import { WeidaError } from "../../lib/shared/errors.js";

const C = mqtt.CONSTANTS;

// The status codes (WEIDA_MQTT_E*), not the event kinds (WEIDA_MQTT_EVENT_*).
const STATUS = Object.entries(C).filter(([n]) => /^WEIDA_MQTT_E(?!VENT_)[A-Z_]+$/.test(n));

const CODED = {
  AdministrativeAction: 0x98,
  BadAuthenticationMethod: 0x8c,
  BadUserNameOrPassword: 0x86,
  Banned: 0x8a,
  ClientIdentifierNotValid: 0x85,
  ConnectionRateExceeded: 0x9f,
  DisconnectWithWillMessage: 0x04,
  ImplementationSpecificError: 0x83,
  KeepAliveTimeout: 0x8d,
  MalformedPacket: 0x81,
  MaximumConnectTime: 0xa0,
  MessageRateTooHigh: 0x96,
  NormalDisconnection: 0x00,
  NotAuthorized: 0x87,
  PacketTooLarge: 0x95,
  PayloadFormatInvalid: 0x99,
  ProtocolError: 0x82,
  QosNotSupported: 0x9b,
  QuotaExceeded: 0x97,
  ReceiveMaximumExceeded: 0x93,
  RetainNotSupported: 0x9a,
  ServerBusy: 0x89,
  ServerMoved: 0x9d,
  ServerShuttingDown: 0x8b,
  ServerUnavailable: 0x88,
  SessionTakenOver: 0x8e,
  SharedSubscriptionsNotSupported: 0x9e,
  SubscriptionIdentifiersNotSupported: 0xa1,
  Success: 0x00,
  TopicAliasInvalid: 0x94,
  TopicFilterInvalid: 0x8f,
  TopicNameInvalid: 0x90,
  UnspecifiedError: 0x80,
  UnsupportedProtocolVersion: 0x84,
  UseAnotherServer: 0x9c,
  WildcardSubscriptionsNotSupported: 0xa2,
};

// The failures MQTT gives no byte, by the library code that carries each.
const UNCODED = {
  ConnectionClosed: "ECONNECTION_CLOSED",
  NotConnected: "ENOT_CONNECTED",
  Timeout: "ETIMEOUT",
  Configuration: "ECONFIGURATION",
  InvalidTopic: "EINVALID_TOPIC",
  UnexpectedPacket: "EUNEXPECTED_PACKET",
  AuthenticationMethodMismatch: "EAUTHENTICATION_METHOD_MISMATCH",
  AuthenticationFailed: "EAUTHENTICATION_FAILED",
  SessionPresentWithoutState: "ESESSION_PRESENT_WITHOUT_STATE",
  QuotaExhausted: "EQUOTA_EXHAUSTED",
  AcknowledgementLengthMismatch: "EACKNOWLEDGEMENT_LENGTH_MISMATCH",
  EncodeError: "EENCODE",
  Io: "EIO",
  Runtime: "ERUNTIME",
};

// The C ABI's own codes.
const ABI = {
  InvalidArgument: "EINVAL",
  Closed: "ECLOSED",
  Panic: "EPANIC",
  Interrupted: "EINTR",
};

/** The error the library would report for `code` with the reason byte
 * `reason` (Python's `_errors.build`). */
function build(code, reason, message = "why", condition = null, osCode = 0) {
  return native.errorWith(code, reason, message, condition, osCode);
}

/** The CamelCase the Python package names a reason constant's class by. */
function camel(suffix) {
  return suffix
    .split("_")
    .map((word) => word[0] + word.slice(1).toLowerCase())
    .join("");
}

test("every CONNECT and DISCONNECT constant is the kind of its name and byte", () => {
  // The Python package derives its tables from these constants and fails
  // its import on a constant with no class; here the addon's tables are
  // held to the header's constants.
  let seen = 0;
  for (const [prefix, code] of [
    ["WEIDA_MQTT_CONNECT_", C.WEIDA_MQTT_ECONNECTION_REFUSED],
    ["WEIDA_MQTT_DISCONNECT_", C.WEIDA_MQTT_ESERVER_DISCONNECTED],
  ]) {
    for (const [name, byte] of Object.entries(C).filter(([n]) => n.startsWith(prefix))) {
      const error = build(code, byte);
      assert.equal(error.kind, camel(name.slice(prefix.length)), name);
      assert.equal(error.reasonCode, byte, name);
      seen++;
    }
  }
  assert.equal(seen, 22 + 29);
});

test("the family is the 51 kinds of the Python package and the ABI codes", () => {
  const kinds = new Set();
  for (const [prefix, code] of [
    ["WEIDA_MQTT_CONNECT_", C.WEIDA_MQTT_ECONNECTION_REFUSED],
    ["WEIDA_MQTT_DISCONNECT_", C.WEIDA_MQTT_ESERVER_DISCONNECTED],
  ]) {
    for (const [name, byte] of Object.entries(C)) {
      if (name.startsWith(prefix)) {
        kinds.add(build(code, byte).kind);
      }
    }
  }
  for (const [name] of STATUS) {
    kinds.add(build(C[name], null).kind);
  }
  kinds.add(build(4242, null).kind);
  const expected = [...Object.keys(CODED), ...Object.keys(UNCODED), ...Object.keys(ABI), "MqttError"];
  assert.deepEqual([...kinds].sort(), expected.sort());
  assert.equal(Object.keys(CODED).length + Object.keys(UNCODED).length + 1, 51);
});

test("a coded kind carries its byte", () => {
  for (const [kind, byte] of Object.entries(CODED)) {
    const code =
      kind === "Success" || !(`WEIDA_MQTT_DISCONNECT_${toConstant(kind)}` in C)
        ? C.WEIDA_MQTT_ECONNECTION_REFUSED
        : C.WEIDA_MQTT_ESERVER_DISCONNECTED;
    const error = build(code, byte);
    assert.equal(error.kind, kind);
    assert.equal(error.reasonCode, byte, "the byte is on the error, for a log");
  }
});

test("a failure with no byte has none", () => {
  for (const [kind, name] of Object.entries({ ...UNCODED, ...ABI })) {
    const error = build(C[`WEIDA_MQTT_${name}`], null);
    assert.equal(error.kind, kind);
    assert.equal(error.reasonCode, null);
    assert.equal(error.code, `WEIDA_MQTT_${name}`);
  }
});

test("an error carries its code, kind and message", () => {
  const error = build(C.WEIDA_MQTT_ECONNECTION_REFUSED, 0x87, "the broker said no");
  assert.ok(error instanceof mqtt.MqttError);
  assert.ok(error instanceof WeidaError, "the base every weida package's error shares");
  assert.ok(error instanceof Error);
  assert.equal(error.name, "MqttError");
  assert.equal(error.code, "WEIDA_MQTT_ECONNECTION_REFUSED");
  assert.equal(error.errno, C.WEIDA_MQTT_ECONNECTION_REFUSED);
  assert.equal(error.kind, "NotAuthorized");
  assert.equal(error.message, "the broker said no");
  assert.equal(error.condition, null);
  assert.equal(error.osCode, null);
});

test("every status code is an MqttError carrying its R9 name and description", () => {
  for (const [name, value] of STATUS) {
    const error = native.error(-value);
    assert.ok(error instanceof mqtt.MqttError, name);
    assert.equal(error.code, name);
    assert.equal(error.errno, value);
    assert.equal(error.message, mqtt.strerror(value));
  }
  assert.equal(mqtt.strerror(9999), "unknown error");
});

test("a refused connect is the kind of its CONNACK code", () => {
  assert.equal(build(C.WEIDA_MQTT_ECONNECTION_REFUSED, 0x87).kind, "NotAuthorized");
  assert.equal(build(C.WEIDA_MQTT_ECONNECTION_REFUSED, 0x86).kind, "BadUserNameOrPassword");
});

test("a server disconnect is the kind of its DISCONNECT code", () => {
  assert.equal(build(C.WEIDA_MQTT_ESERVER_DISCONNECTED, 0x8e).kind, "SessionTakenOver");
  assert.equal(build(C.WEIDA_MQTT_ESERVER_DISCONNECTED, 0x00).kind, "NormalDisconnection");
});

test("a refused feature is the kind of the code the server would have sent", () => {
  for (const [reason, kind] of [
    [0x9a, "RetainNotSupported"],
    [0x9b, "QosNotSupported"],
    [0x9e, "SharedSubscriptionsNotSupported"],
    [0xa1, "SubscriptionIdentifiersNotSupported"],
    [0xa2, "WildcardSubscriptionsNotSupported"],
    [0x94, "TopicAliasInvalid"],
  ]) {
    const error = build(C.WEIDA_MQTT_EUNAVAILABLE, reason);
    assert.equal(error.kind, kind);
    assert.equal(error.reasonCode, reason);
    assert.equal(error.code, "WEIDA_MQTT_EUNAVAILABLE");
  }
  assert.equal(build(C.WEIDA_MQTT_EUNAVAILABLE, null).kind, "Configuration");
});

test("a protocol failure is the code this client would send", () => {
  assert.equal(build(C.WEIDA_MQTT_EPROTOCOL, 0x81).kind, "MalformedPacket");
  assert.equal(build(C.WEIDA_MQTT_EPROTOCOL, 0x82).kind, "ProtocolError");
  assert.equal(build(C.WEIDA_MQTT_EPROTOCOL, null).kind, "ProtocolError");
  const none = build(C.WEIDA_MQTT_EPROTOCOL, 0);
  assert.equal(none.kind, "ProtocolError", "0 is none, not a normal disconnect");
  assert.equal(none.reasonCode, 0x82);
});

test("a reason byte no kind names is not silently another kind", () => {
  assert.equal(build(C.WEIDA_MQTT_ECONNECTION_REFUSED, 0x42).kind, "UnspecifiedError");
});

test("the failures with no byte map one to one", () => {
  for (const [name, kind] of [
    ["ECONNECTION_CLOSED", "ConnectionClosed"],
    ["EUNEXPECTED_PACKET", "UnexpectedPacket"],
    ["EAUTHENTICATION_FAILED", "AuthenticationFailed"],
    ["ERECEIVE_MAXIMUM_EXCEEDED", "ReceiveMaximumExceeded"],
    ["EINVALID_TOPIC", "InvalidTopic"],
    ["ENOT_CONNECTED", "NotConnected"],
    ["ETIMEOUT", "Timeout"],
    ["EIO", "Io"],
    ["ERUNTIME", "Runtime"],
  ]) {
    assert.equal(build(C[`WEIDA_MQTT_${name}`], null).kind, kind);
  }
});

test("a caller's own wait giving up is a timeout", () => {
  // EAGAIN is not the library's Timeout (a connect that ran out) but means
  // the same to the caller of a receive with a deadline.
  assert.equal(build(C.WEIDA_MQTT_EAGAIN, null).kind, "Timeout");
});

test("a code this package does not know is the base and says so", () => {
  const failed = build(4242, null, "from a newer library");
  assert.equal(failed.kind, "MqttError");
  assert.equal(failed.code, null);
  assert.equal(failed.errno, 4242);
  assert.equal(failed.message, "from a newer library");
});

test("an io failure carries the os error", () => {
  const failed = build(C.WEIDA_MQTT_EIO, null, "refused", null, 111);
  assert.equal(failed.kind, "Io");
  assert.equal(failed.osCode, 111);
  assert.equal(build(C.WEIDA_MQTT_ETIMEOUT, null, "x", null, 111).osCode, null, "only Io carries one");
});

test("the abi codes that are a caller's mistake are InvalidArgument", () => {
  assert.equal(native.error(C.WEIDA_MQTT_EINVAL).kind, "InvalidArgument");
  // A string with an interior NUL never reaches C intact: the ABI refuses it.
  assert.throws(() => native.matches("a\0b", "a"), { kind: "InvalidArgument" });
});

test("a refused topic filter carries the rule it broke", () => {
  assert.throws(
    () => mqtt.checkTopicFilter("a/#/b"),
    (error) => {
      assert.ok(error instanceof mqtt.MqttError);
      assert.equal(error.kind, "InvalidTopic");
      assert.equal(error.reasonCode, null, "the grammar has no code");
      assert.match(error.message, /#/);
      assert.ok(error.condition, "the library names the rule");
      return true;
    },
  );
});

test("a success is returned", () => {
  assert.equal(mqtt.matches("a/+", "a/b"), true);
});

test("the abi codes record nothing and are not confused with an earlier failure", () => {
  // An earlier failure of this thread leaves a record; the ABI's own codes
  // must not read it.
  assert.throws(() => mqtt.checkTopicFilter("a/#/b"));
  const failed = native.error(C.WEIDA_MQTT_EAGAIN);
  assert.equal(failed.kind, "Timeout");
  assert.doesNotMatch(failed.message, /#/);
  assert.equal(failed.condition, null);
});

/** The constant suffix of a kind's name: NotAuthorized -> NOT_AUTHORIZED. */
function toConstant(kind) {
  return kind.replace(/([a-z])([A-Z])/g, "$1_$2").toUpperCase();
}
