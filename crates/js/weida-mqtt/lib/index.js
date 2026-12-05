// weida-mqtt: an MQTT 5.0 client for JavaScript, over the Node-API addon of
// libweida_mqtt, the C ABI of the Rust `weida-mqtt` client
// (docs/libraries/mqtt-js.md). The API is the Python package `weida_mqtt`'s
// in JavaScript idiom: a context, a client and the stream of what arrived on
// a connection; immutable values a caller builds (Message, Subscription,
// Will, Tls, ConnectOptions) and reads (Delivery, Completion); a Session the
// caller holds across connections; and one error class, MqttError.
//
// Every method that waits returns a Promise and takes an optional last
// `{ signal }`; `AbortSignal.timeout(ms)` is the timeout. Aborting an
// operation drops it: a publish not yet on the wire is withdrawn, and one on
// the wire is session state and runs to its end (the caller only stops
// waiting). A dropped object throws MqttError `WEIDA_MQTT_ECLOSED` without
// calling C. Durations are milliseconds.
//
// Namespace imports, so the module still loads on a runtime that lacks one
// of the exports; the conversions that need it check at use.
import * as nodeCrypto from "node:crypto";
import * as os from "node:os";
import { fileURLToPath } from "node:url";

import native, { libraryPath as LIBRARY_PATH } from "./native.js";
import { MqttError } from "./errors.js";
import { HANDLE, Handle, adopt, handleOf, init, noConstructor } from "./shared/handle.js";
import { call, op } from "./shared/wait.js";

export { MqttError };

const C = native.CONSTANTS;
const constant = (name) => C[`WEIDA_MQTT_${name}`];
const encoder = new TextEncoder();

const U16 = 0xffff;
const U32 = 0xffffffff;
const U64 = 2n ** 64n - 1n;
const I64 = 2n ** 63n - 1n;

/** Every constant of weida_mqtt.h by name (`WEIDA_MQTT_PUBACK_NO_MATCHING_SUBSCRIBERS`,
 * ...), frozen: the reason codes a SUBACK, UNSUBACK or completion carries
 * are compared against these. */
export const CONSTANTS = C;

/** DISCONNECT 0x00: the server discards the Will ([MQTT-3.14.4-3]). */
export const NORMAL_DISCONNECTION = constant("DISCONNECT_NORMAL_DISCONNECTION");
/** DISCONNECT 0x04: the one way a client publishes its own Will. */
export const DISCONNECT_WITH_WILL_MESSAGE = constant("DISCONNECT_DISCONNECT_WITH_WILL_MESSAGE");
/** `Receive Maximum` when the property is absent. */
export const DEFAULT_RECEIVE_MAXIMUM = constant("DEFAULT_RECEIVE_MAXIMUM");
/** `Topic Alias Maximum` when the property is absent. */
export const DEFAULT_TOPIC_ALIAS_MAXIMUM = constant("DEFAULT_TOPIC_ALIAS_MAXIMUM");
/** The longest a Topic Name or Filter may encode to, in bytes. */
export const MAX_TOPIC_BYTES = constant("MAX_TOPIC_BYTES");
/** The largest packet the encoding can express, in bytes. */
export const MAX_PACKET_SIZE = constant("MAX_PACKET_SIZE");
/** Keep Alive's ceiling. */
export const MAX_KEEP_ALIVE_MS = constant("MAX_KEEP_ALIVE_MS");
/** The ceiling of a Session Expiry and a Will Delay Interval. */
export const MAX_INTERVAL_MS = constant("MAX_INTERVAL_MS");
/** The longest `connectTimeoutMs`, `pingTimeoutMs` or `writeTimeoutMs` (one year). */
export const MAX_TIMEOUT_MS = constant("MAX_TIMEOUT_MS");
/** The prefix of a Shared Subscription's filter. */
export const SHARE_PREFIX = "$share/";

/** The version of the native library this package opened, which is the
 * package's own (the loader refuses a library of another version). */
export function version() {
  return native.version();
}

/** The absolute path of the native library this package opened: the
 * libweida_full of weida-native-full when that is installed at this
 * package's version (and then the same file `weida` opened), else the
 * libweida_mqtt the package carries. */
export function libraryPath() {
  return LIBRARY_PATH;
}

/** The description of a status code, either sign; "unknown error" for one
 * libweida_mqtt does not define. */
export function strerror(code) {
  return native.strerror(code);
}

// ---- argument conversions: refused where they are written, naming the
// argument (TypeError for a value of the wrong kind, RangeError for one the
// protocol or the C types cannot hold) ----

function describe(value) {
  return value === null ? "null" : typeof value === "string" ? "a string" : typeof value;
}

function text(name, value) {
  if (typeof value !== "string") {
    throw new TypeError(`${name} is a string, not ${describe(value)}`);
  }
  if (value.includes("\0")) {
    throw new RangeError(`${name} holds a null byte`);
  }
  return value;
}

function optionalText(name, value) {
  return value == null ? null : text(name, value);
}

/** Bytes as a Uint8Array: a Uint8Array (a Buffer is one) as it is, so a
 * payload read back is the array the caller gave, another ArrayBuffer view
 * or an ArrayBuffer viewed without a copy. A string is refused: MQTT
 * payloads are opaque bytes, and the Payload Format Indicator is a hint the
 * publisher sets, not an encoding the protocol applies (3.3.2.3.2). */
function bytes(name, value) {
  if (value instanceof Uint8Array) {
    return value;
  }
  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value);
  }
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  }
  throw new TypeError(`${name} is bytes (a Uint8Array), not ${describe(value)}`);
}

function optionalBytes(name, value) {
  return value == null ? null : bytes(name, value);
}

function isBytes(value) {
  return value instanceof ArrayBuffer || ArrayBuffer.isView(value);
}

/** A duration in milliseconds as the C ABI takes it: rounded, not
 * truncated. */
function millis(name, value) {
  if (typeof value !== "number") {
    throw new TypeError(`${name} is a number of milliseconds, not ${describe(value)}`);
  }
  if (!Number.isFinite(value) || value < 0) {
    throw new RangeError(`${name} must be a finite, non-negative number of milliseconds`);
  }
  const ms = Math.round(value);
  if (ms > Number.MAX_SAFE_INTEGER) {
    throw new RangeError(`${name} is too large`);
  }
  return ms;
}

/** `millis`, with null as the C ABI's none (-1, R7). */
function optionalMillis(name, value) {
  return value == null ? -1 : millis(name, value);
}

/** A duration checked as `millis` checks it and kept as the caller wrote
 * it; null for none. */
function duration(name, value) {
  if (value == null) {
    return null;
  }
  millis(name, value);
  return value;
}

/** An integer within a C type's range: a number, or a BigInt where the
 * type is wider than a safe integer. */
function integer(name, value, max, min = 0) {
  if (typeof value === "bigint") {
    if (value < BigInt(min) || value > BigInt(max)) {
      throw new RangeError(`${name} is ${min} to ${max}, not ${value}`);
    }
    return value;
  }
  if (typeof value !== "number" || !Number.isInteger(value)) {
    throw new TypeError(`${name} is an integer, not ${describe(value)}`);
  }
  if (value < min || value > max) {
    throw new RangeError(`${name} is ${min} to ${max}, not ${value}`);
  }
  if (value > Number.MAX_SAFE_INTEGER) {
    throw new RangeError(`${name} is past Number.MAX_SAFE_INTEGER: pass a BigInt`);
  }
  return value;
}

function optionalInteger(name, value, max, min = 0) {
  return value == null ? null : integer(name, value, max, min);
}

function qosOf(value) {
  if (typeof value !== "number" || !Number.isInteger(value)) {
    throw new TypeError(`qos is an integer, not ${describe(value)}`);
  }
  if (value !== 0 && value !== 1 && value !== 2) {
    throw new RangeError(`QoS is 0, 1 or 2; ${value} is not one ([MQTT-3.3.1-4])`);
  }
  return value;
}

/** A list of `[name, value]` pairs: a list and not an object, because the
 * same name may appear more than once and order is kept ([MQTT-3.3.2-17]). */
function pairs(name, value) {
  if (value == null) {
    return Object.freeze([]);
  }
  if (typeof value === "string" || typeof value[Symbol.iterator] !== "function") {
    throw new TypeError(`${name} is an array of [name, value] pairs`);
  }
  return Object.freeze(
    Array.from(value, (item) => {
      if (!Array.isArray(item) || item.length !== 2) {
        throw new TypeError(`${name} is an array of [name, value] pairs`);
      }
      return Object.freeze([text(name, item[0]), text(name, item[1])]);
    }),
  );
}

/** The options object of a constructor or call, its keys checked. */
function optionsOf(value, known, what) {
  if (value == null) {
    return {};
  }
  if (typeof value !== "object") {
    throw new TypeError(`the options of ${what} are an object`);
  }
  for (const key of Object.keys(value)) {
    if (!known.includes(key)) {
      throw new TypeError(`unknown ${what} option: ${key}`);
    }
  }
  return value;
}

/** Whether `value` is an instance of `node:crypto`'s export `name`. */
function isCrypto(value, name) {
  const Class = nodeCrypto[name];
  return typeof Class === "function" && value instanceof Class;
}

/** A C builder handle of `value` for the length of `use`. */
function withBuilt(build, value, use) {
  const handle = build(value);
  try {
    return use(handle);
  } finally {
    native.drop(handle);
  }
}

/** Runs `settings(handle)`, dropping the handle when a setter fails. */
function configured(handle, settings) {
  try {
    settings(handle);
  } catch (error) {
    native.drop(handle);
    throw error;
  }
  return handle;
}

// ---- values a caller builds ----

const MESSAGE_OPTIONS = [
  "qos",
  "retain",
  "contentType",
  "responseTopic",
  "correlationData",
  "messageExpiryMs",
  "payloadFormatUtf8",
  "userProperties",
];

/**
 * One Application Message to publish, immutable. `topic` is a Topic Name
 * and never a filter: `+` and `#` are refused when the message is
 * published, because a name is not a pattern ([MQTT-3.3.2-2]). `payload` is
 * bytes, empty by default; a string is refused. The Uint8Array given is
 * kept, not copied, and read when the message is published.
 */
export class Message {
  constructor(topic, payload = null, options = {}) {
    const o = optionsOf(options, MESSAGE_OPTIONS, "Message");
    this.topic = text("topic", topic);
    this.payload = payload == null ? new Uint8Array(0) : bytes("payload", payload);
    this.qos = qosOf(o.qos ?? 0);
    this.retain = Boolean(o.retain);
    this.contentType = optionalText("contentType", o.contentType);
    this.responseTopic = optionalText("responseTopic", o.responseTopic);
    this.correlationData = optionalBytes("correlationData", o.correlationData);
    this.messageExpiryMs = duration("messageExpiryMs", o.messageExpiryMs);
    this.payloadFormatUtf8 = Boolean(o.payloadFormatUtf8);
    this.userProperties = pairs("userProperties", o.userProperties);
    Object.freeze(this);
  }

  /** The delete of a topic's retained message: RETAIN 1 and an empty
   * payload, which removes the retained message, is delivered to current
   * subscribers as a normal message, and is itself not stored
   * ([MQTT-3.3.1-6]). */
  static deleteRetained(topic, { qos = 0 } = {}) {
    return new Message(topic, null, { qos, retain: true });
  }
}

function buildMessage(m) {
  return configured(native.messageNew(m.topic, m.payload), (h) => {
    native.messageSetQos(h, m.qos);
    native.messageSetRetain(h, m.retain);
    if (m.payloadFormatUtf8) {
      native.messageSetPayloadFormat(h, constant("PAYLOAD_FORMAT_UTF8"));
    }
    native.messageSetMessageExpiryMs(h, optionalMillis("messageExpiryMs", m.messageExpiryMs));
    native.messageSetContentType(h, m.contentType);
    native.messageSetResponseTopic(h, m.responseTopic);
    if (m.correlationData !== null) {
      native.messageSetCorrelationData(h, m.correlationData);
    }
    for (const [key, value] of m.userProperties) {
      native.messageAddUserProperty(h, key, value);
    }
  });
}

/**
 * One Topic Filter and its options (3.8.3.1), immutable. `retainHandling`
 * is 0 (send retained messages at subscribe), 1 (only if the subscription
 * did not already exist) or 2 (never); 3 is a Protocol Error to send and
 * refused here.
 */
export class Subscription {
  constructor(filter, options = {}) {
    const o = optionsOf(options, ["qos", "noLocal", "retainAsPublished", "retainHandling"], "Subscription");
    const retainHandling = o.retainHandling ?? 0;
    if (typeof retainHandling !== "number" || !Number.isInteger(retainHandling)) {
      throw new TypeError(`retainHandling is an integer, not ${describe(retainHandling)}`);
    }
    if (retainHandling === 3) {
      throw new RangeError(
        "Retain Handling 3 is a Protocol Error to send (3.8.3.1); the values are 0, 1 and 2",
      );
    }
    if (retainHandling < 0 || retainHandling > 2) {
      throw new RangeError(`Retain Handling is 0, 1 or 2; ${retainHandling} is not one (3.8.3.1)`);
    }
    this.filter = text("filter", filter);
    this.qos = qosOf(o.qos ?? 0);
    this.noLocal = Boolean(o.noLocal);
    this.retainAsPublished = Boolean(o.retainAsPublished);
    this.retainHandling = retainHandling;
    Object.freeze(this);
  }

  /** Whether this is a Shared Subscription (`$share/{ShareName}/{filter}`),
   * as the library reads the filter. */
  get shared() {
    return withBuilt(buildSubscription, this, (h) => native.subscriptionIsShared(h));
  }
}

function buildSubscription(s) {
  return configured(native.subscriptionNew(s.filter, s.qos), (h) => {
    native.subscriptionSetNoLocal(h, s.noLocal);
    native.subscriptionSetRetainAsPublished(h, s.retainAsPublished);
    native.subscriptionSetRetainHandling(h, s.retainHandling);
  });
}

const WILL_OPTIONS = [
  "qos",
  "retain",
  "delayMs",
  "messageExpiryMs",
  "contentType",
  "responseTopic",
  "correlationData",
];

/**
 * The message the server publishes when a connection ends abnormally
 * (3.1.2.5), immutable. It is declared in CONNECT and kept by the server,
 * which is why it is configuration rather than a call. `delayMs` is the
 * Will Delay Interval: the server publishes the Will after it or at session
 * end, whichever is first, and not at all if a new connection to that
 * session arrives first ([MQTT-3.1.3-9]); null means immediately.
 */
export class Will {
  constructor(topic, payload = null, options = {}) {
    const o = optionsOf(options, WILL_OPTIONS, "Will");
    this.topic = text("topic", topic);
    this.payload = payload == null ? new Uint8Array(0) : bytes("payload", payload);
    this.qos = qosOf(o.qos ?? 0);
    this.retain = Boolean(o.retain);
    this.delayMs = duration("delayMs", o.delayMs);
    this.messageExpiryMs = duration("messageExpiryMs", o.messageExpiryMs);
    this.contentType = optionalText("contentType", o.contentType);
    this.responseTopic = optionalText("responseTopic", o.responseTopic);
    this.correlationData = optionalBytes("correlationData", o.correlationData);
    Object.freeze(this);
  }
}

function buildWill(w) {
  return configured(native.willNew(), (h) => {
    native.willSetTopic(h, w.topic);
    native.willSetPayload(h, w.payload);
    native.willSetQos(h, w.qos);
    native.willSetRetain(h, w.retain);
    native.willSetDelayMs(h, optionalMillis("delayMs", w.delayMs));
    native.willSetMessageExpiryMs(h, optionalMillis("messageExpiryMs", w.messageExpiryMs));
    native.willSetContentType(h, w.contentType);
    native.willSetResponseTopic(h, w.responseTopic);
    if (w.correlationData !== null) {
      native.willSetCorrelationData(h, w.correlationData);
    }
  });
}

function isAnchor(value) {
  return (
    value instanceof Uint8Array ||
    typeof value === "string" ||
    value instanceof URL ||
    isCrypto(value, "X509Certificate")
  );
}

/** A certificate chain as PEM bytes: bytes, an X509Certificate or an array
 * of them. */
function certPem(cert) {
  if (isCrypto(cert, "X509Certificate")) {
    return encoder.encode(cert.toString());
  }
  if (Array.isArray(cert) && cert.length > 0 && cert.every((c) => isCrypto(c, "X509Certificate"))) {
    return encoder.encode(cert.map((c) => c.toString()).join("\n"));
  }
  if (cert instanceof Uint8Array) {
    return cert;
  }
  throw new TypeError("identity.cert is PEM bytes, an X509Certificate or an array of them");
}

/** A private key as PEM bytes: bytes or a private KeyObject (as PKCS#8). */
function keyPem(key) {
  if (isCrypto(key, "KeyObject")) {
    if (key.type !== "private") {
      throw new TypeError("identity.key is a private KeyObject");
    }
    return encoder.encode(key.export({ type: "pkcs8", format: "pem" }));
  }
  if (key instanceof Uint8Array) {
    return key;
  }
  throw new TypeError("identity.key is PEM bytes or a private KeyObject");
}

/**
 * The client side of TLS for a connection (`mqtts`), immutable. `ca` is
 * what the server's certificate must chain to: PEM bytes, an
 * X509Certificate, the path of a PEM file (a string or a file: URL, read
 * when the options are built, which is at construction and again at the
 * connect), or an array of those. `identity` is an optional client
 * certificate `{ cert, key }`: `cert` PEM bytes, an X509Certificate or an
 * array of them, `key` PEM bytes or a private KeyObject. `serverName` is the
 * name the certificate must carry, the host of the address by default.
 * `verify: false` skips the certificate check entirely, for a test against
 * a throwaway certificate. Verifying with no `ca` is refused where the
 * options are built: it could only fail every handshake.
 */
export class Tls {
  constructor(options = {}) {
    const o = optionsOf(options, ["ca", "identity", "serverName", "verify"], "Tls");
    const ca = o.ca == null ? [] : Array.isArray(o.ca) ? o.ca : [o.ca];
    for (const anchor of ca) {
      if (!isAnchor(anchor)) {
        throw new TypeError("ca is PEM bytes, an X509Certificate, a path, or an array of those");
      }
      if (typeof anchor === "string") {
        text("ca", anchor);
      } else if (anchor instanceof URL) {
        fileURLToPath(anchor);
      }
    }
    let identity = null;
    if (o.identity != null) {
      if (typeof o.identity !== "object" || isBytes(o.identity) || Array.isArray(o.identity)) {
        throw new TypeError("identity is { cert, key }");
      }
      const { cert, key } = optionsOf(o.identity, ["cert", "key"], "identity");
      certPem(cert);
      keyPem(key);
      identity = Object.freeze({ cert, key });
    }
    this.ca = Object.freeze([...ca]);
    this.identity = identity;
    this.serverName = optionalText("serverName", o.serverName);
    this.verify = o.verify === undefined ? true : Boolean(o.verify);
    Object.freeze(this);
  }
}

function buildTls(t) {
  return configured(native.tlsClientNew(), (h) => {
    for (const anchor of t.ca) {
      if (typeof anchor === "string") {
        native.tlsClientAddAnchorsPath(h, anchor);
      } else if (anchor instanceof URL) {
        native.tlsClientAddAnchorsPath(h, fileURLToPath(anchor));
      } else {
        native.tlsClientAddAnchorsPem(h, certPem(anchor));
      }
    }
    if (t.identity !== null) {
      native.tlsClientSetIdentityPem(h, certPem(t.identity.cert), keyPem(t.identity.key));
    }
    if (t.serverName !== null) {
      native.tlsClientSetServerName(h, t.serverName);
    }
    native.tlsClientSetVerify(h, t.verify ? constant("TLS_VERIFY_PEER") : constant("TLS_VERIFY_NONE"));
  });
}

// [option, setter of weida_mqtt_limits, largest value]
const LIMITS = [
  ["receiveMaximum", native.limitsSetReceiveMaximum, U16],
  ["maximumPacketSize", native.limitsSetMaximumPacketSize, U32],
  ["topicAliasMaximum", native.limitsSetTopicAliasMaximum, U16],
  ["maxSubscriptionIds", native.limitsSetMaxSubscriptionIdentifiers, U64],
  ["maxUserProperties", native.limitsSetMaxUserProperties, U64],
  ["incomingQueue", native.limitsSetIncomingQueue, U64],
  ["incomingQueueBytes", native.limitsSetIncomingQueueBytes, U64],
  ["maxInflight", native.limitsSetMaxInflight, U64],
  ["maxInflightBytes", native.limitsSetMaxInflightBytes, U64],
  ["maxAliasBytes", native.limitsSetMaxAliasBytes, U64],
  ["maxAddresses", native.limitsSetMaxAddresses, U64],
];

const CONNECT_OPTIONS = [
  "clientId",
  "cleanStart",
  "keepAliveMs",
  "sessionExpiryMs",
  "userName",
  "password",
  "will",
  "userProperties",
  ...LIMITS.map(([key]) => key),
  "connectTimeoutMs",
  "pingTimeoutMs",
  "writeTimeoutMs",
  "requestResponseInformation",
  "requestProblemInformation",
  "authenticationMethod",
  "authenticationData",
  "tls",
];

/**
 * Everything a CONNECT declares, immutable; every option is read back as a
 * field. An empty `clientId` asks the server to assign one ([MQTT-3.1.3-6]),
 * readable afterwards as `Client.clientId`. `keepAliveMs` 0 disables the
 * mechanism, and with it the server's liveness detection (3.1.2.10).
 * `receiveMaximum` is what the server may have in flight toward this
 * client, a different number from the server's own, which bounds this
 * client's publishes. The rest of the limits (`maxSubscriptionIds`,
 * `maxUserProperties`, `incomingQueue`, `incomingQueueBytes`, `maxInflight`,
 * `maxInflightBytes`, `maxAliasBytes`, `maxAddresses`) are the bounds the
 * protocol does not supply; null is the library's default.
 *
 * Every refusal happens at construction: the library validates the options,
 * and its refusal is the MqttError thrown there, naming the option.
 */
export class ConnectOptions {
  constructor(options = {}) {
    const o = optionsOf(options, CONNECT_OPTIONS, "ConnectOptions");
    this.clientId = text("clientId", o.clientId ?? "");
    this.cleanStart = o.cleanStart === undefined ? true : Boolean(o.cleanStart);
    this.keepAliveMs = duration("keepAliveMs", o.keepAliveMs === undefined ? 60_000 : o.keepAliveMs) ?? 60_000;
    this.sessionExpiryMs = duration("sessionExpiryMs", o.sessionExpiryMs);
    this.userName = optionalText("userName", o.userName);
    this.password = optionalBytes("password", o.password);
    if (o.will != null && !(o.will instanceof Will)) {
      throw new TypeError("will is a Will");
    }
    this.will = o.will ?? null;
    this.userProperties = pairs("userProperties", o.userProperties);
    for (const [key, , max] of LIMITS) {
      this[key] = optionalInteger(key, o[key], max);
    }
    this.connectTimeoutMs = duration("connectTimeoutMs", o.connectTimeoutMs);
    this.pingTimeoutMs = duration("pingTimeoutMs", o.pingTimeoutMs);
    this.writeTimeoutMs = duration("writeTimeoutMs", o.writeTimeoutMs);
    this.requestResponseInformation = Boolean(o.requestResponseInformation);
    this.requestProblemInformation =
      o.requestProblemInformation === undefined ? true : Boolean(o.requestProblemInformation);
    this.authenticationMethod = optionalText("authenticationMethod", o.authenticationMethod);
    this.authenticationData = optionalBytes("authenticationData", o.authenticationData);
    if (o.tls != null && !(o.tls instanceof Tls)) {
      throw new TypeError("tls is a Tls");
    }
    this.tls = o.tls ?? null;
    Object.freeze(this);
    // Building the C options runs every setter (the TLS terms included) and
    // validating them runs the library's own checks.
    withBuilt(buildOptions, this, (h) => native.connectOptionsValidate(h));
  }
}

function buildLimits(o) {
  return configured(native.limitsNew(), (h) => {
    for (const [key, setter] of LIMITS) {
      if (o[key] !== null) {
        setter(h, o[key]);
      }
    }
  });
}

function buildOptions(o) {
  return configured(native.connectOptionsNew(o.clientId), (h) => {
    native.connectOptionsSetCleanStart(h, o.cleanStart);
    native.connectOptionsSetKeepAliveMs(h, millis("keepAliveMs", o.keepAliveMs));
    native.connectOptionsSetSessionExpiryMs(h, optionalMillis("sessionExpiryMs", o.sessionExpiryMs));
    native.connectOptionsSetRequestResponseInformation(h, o.requestResponseInformation);
    native.connectOptionsSetRequestProblemInformation(h, o.requestProblemInformation);
    native.connectOptionsSetUserName(h, o.userName);
    if (o.password !== null) {
      native.connectOptionsSetPassword(h, o.password);
    }
    native.connectOptionsSetAuthenticationMethod(h, o.authenticationMethod);
    if (o.authenticationData !== null) {
      native.connectOptionsSetAuthenticationData(h, o.authenticationData);
    }
    for (const [key, value] of o.userProperties) {
      native.connectOptionsAddUserProperty(h, key, value);
    }
    if (o.will !== null) {
      withBuilt(buildWill, o.will, (w) => native.connectOptionsSetWill(h, w));
    }
    if (o.tls !== null) {
      withBuilt(buildTls, o.tls, (t) => native.connectOptionsSetTls(h, t));
    }
    withBuilt(buildLimits, o, (l) => native.connectOptionsSetLimits(h, l));
    if (o.connectTimeoutMs !== null) {
      native.connectOptionsSetConnectTimeoutMs(h, millis("connectTimeoutMs", o.connectTimeoutMs));
    }
    native.connectOptionsSetPingTimeoutMs(h, optionalMillis("pingTimeoutMs", o.pingTimeoutMs));
    if (o.writeTimeoutMs !== null) {
      native.connectOptionsSetWriteTimeoutMs(h, millis("writeTimeoutMs", o.writeTimeoutMs));
    }
  });
}

// ---- values a caller reads ----

const COMPLETIONS = new Map([
  [constant("COMPLETION_SENT"), "sent"],
  [constant("COMPLETION_ACKNOWLEDGED"), "acknowledged"],
  [constant("COMPLETION_COMPLETE"), "complete"],
  [constant("COMPLETION_REFUSED"), "refused"],
]);
const COMPLETION_KINDS = [...COMPLETIONS.values()];

/**
 * What a publish's hop certified, and nothing more, immutable: `"sent"` at
 * QoS 0 (the bytes left this process), `"acknowledged"` on a PUBACK,
 * `"complete"` on a PUBCOMP and `"refused"` on a PUBREC of 0x80 or above.
 * None of them means durability or delivery to a subscriber. `reasonCode`
 * is the acknowledgement's, null at QoS 0.
 */
export class Completion {
  constructor(kind, reasonCode = null) {
    if (!COMPLETION_KINDS.includes(kind)) {
      throw new RangeError(
        `a completion is one of ${COMPLETION_KINDS.join(", ")}, not ${JSON.stringify(kind)}`,
      );
    }
    this.kind = kind;
    this.reasonCode = reasonCode == null ? null : integer("reasonCode", reasonCode, 255);
    Object.freeze(this);
  }

  /** Whether the hop accepted the message. A `"refused"` completion is not
   * a failure of the call: the exchange ended the way the protocol says it
   * should and the message must not be retransmitted ([MQTT-4.4.0-2]). */
  get accepted() {
    return this.kind !== "refused";
  }

  /** Whether the hop's reason code is a failure (the 0x80 line of 2.4);
   * 0x10, no matching subscribers, is a success. */
  get isError() {
    return native.completionIsError(this.reasonCode ?? -1);
  }
}

function completion(raw) {
  return new Completion(COMPLETIONS.get(raw.kind), raw.reason < 0 ? null : raw.reason);
}

const ORIGIN = Symbol("weida-mqtt.origin");
const ORIGINS = new Map([
  [constant("ORIGIN_RETAINED"), "retained"],
  [constant("ORIGIN_LIVE"), "live"],
  [constant("ORIGIN_UNKNOWABLE"), "unknowable"],
]);

/**
 * One Application Message the server delivered, copied out when it
 * arrived, so holding one pins nothing of the connection; immutable.
 * `topic` is always the Topic Name: a Topic Alias is resolved before a
 * delivery reaches here. `qos` is the QoS it was delivered at.
 * `subscriptionIds` are the Subscription Identifiers it was caused by
 * ([MQTT-3.3.4-4]), empty where the server sent none. `properties` is every
 * property the PUBLISH carried: `payloadFormatUtf8`, `messageExpiryMs`,
 * `contentType`, `responseTopic`, `correlationData`, `userProperties`
 * (pairs, in order), `subscriptionIds` and `truncated` (the PUBLISH carried
 * more pairs or identifiers than the library keeps; the first are kept).
 */
export class Delivery {
  constructor() {
    noConstructor("Delivery", "a connection's Events");
  }

  /** Where this delivery came from, as far as the protocol can say:
   * `"retained"`, `"live"` or `"unknowable"`. `retainAsPublished` is the
   * option of the subscription that matched: under false, the default, the
   * RETAIN flag is the answer ([MQTT-3.3.1-8], [MQTT-3.3.1-12]); under true
   * it is the publisher's ([MQTT-3.3.1-13]) and a cached copy cannot be
   * told from a live one. */
  origin(retainAsPublished = false) {
    return this[ORIGIN][retainAsPublished ? 1 : 0];
  }
}

function delivery(raw) {
  const d = Object.create(Delivery.prototype);
  const subscriptionIds = Object.freeze(raw.subscriptionIds);
  Object.defineProperty(d, ORIGIN, {
    value: Object.freeze(raw.origins.map((o) => ORIGINS.get(o))),
  });
  d.topic = raw.topic;
  d.payload = raw.payload;
  d.qos = raw.qos;
  d.retain = raw.retain;
  d.dup = raw.dup;
  d.packetId = raw.packetId;
  d.subscriptionIds = subscriptionIds;
  d.properties = Object.freeze({
    payloadFormatUtf8: raw.payloadFormat === constant("PAYLOAD_FORMAT_UTF8"),
    messageExpiryMs: raw.messageExpiryUs === null ? null : Math.floor(raw.messageExpiryUs / 1000),
    contentType: raw.contentType,
    responseTopic: raw.responseTopic,
    correlationData: raw.correlationData,
    userProperties: Object.freeze(raw.userProperties.map((pair) => Object.freeze(pair))),
    subscriptionIds,
    truncated: raw.truncated,
  });
  return Object.freeze(d);
}

/** One entry of a subscriptions mirror. */
function subscriptionRecord(raw) {
  return Object.freeze({
    filter: raw.filter,
    maximumQos: raw.maximumQos,
    noLocal: raw.noLocal,
    retainAsPublished: raw.retainAsPublished,
    retainHandling: raw.retainHandling,
    subscriptionId: raw.identifier,
    granted: raw.granted,
  });
}

// ---- topics ----

/**
 * Whether `filter` selects `topic`, by MQTT's own rules: `+` matches
 * exactly one level and `#` the parent level and every level below it, so
 * `sport/#` matches bare `sport`; a filter beginning with a wildcard never
 * matches a `$`-prefixed topic ([MQTT-4.7.2-1]); `$share/` and a ShareName
 * are not considered. Matching is the server's job; this is for telling
 * which of a client's own filters caused a delivery where the server sends
 * no Subscription Identifier.
 */
export function matches(filter, topic) {
  return native.matches(text("filter", filter), text("topic", topic));
}

/** Throws MqttError `WEIDA_MQTT_EINVALID_TOPIC` (kind "InvalidTopic",
 * `condition` the rule) where `filter` is not a legal Topic Filter by the
 * grammar of 4.7.1, `$share/` split off first. */
export function checkTopicFilter(filter) {
  native.checkTopicFilter(text("filter", filter));
}

/** Throws MqttError `WEIDA_MQTT_EINVALID_TOPIC` where `topic` is not a legal
 * Topic Name: a name is not a pattern ([MQTT-3.3.2-2]), and a zero-length
 * name is legal only with an established Topic Alias (3.3.2.1), which
 * `allowEmpty` says there is. */
export function checkTopicName(topic, { allowEmpty = false } = {}) {
  native.checkTopicName(text("topic", topic), Boolean(allowEmpty));
}

/** The parts of a Shared Subscription's filter, `{ name, filter }` (the
 * ShareName and the filter it shares), or null for a filter that is not
 * shared. */
export function splitShared(filter) {
  const parts = native.splitShared(text("filter", filter));
  return parts === null ? null : Object.freeze(parts);
}

// ---- the session ----

/**
 * The client half of an MQTT session, keyed by `clientId`, held by the
 * caller so that it outlives every connection made on it: hand it to
 * `Context.connectSession` again and a reconnect is a resumption. It is in
 * memory: a process that exits loses it. `options` supplies the limits the
 * session starts from; pass the options the connections will use.
 */
export class Session extends Handle {
  constructor(clientId, options = null) {
    super();
    text("clientId", clientId);
    if (options === null || options === undefined) {
      options = new ConnectOptions({ clientId });
    } else if (!(options instanceof ConnectOptions)) {
      throw new TypeError("options is a ConnectOptions");
    }
    init(this, withBuilt(buildLimits, options, (l) => native.sessionNew(clientId, l)));
  }

  /** The Client Identifier this session is keyed by. */
  get clientId() {
    return native.sessionClientId(this[HANDLE]) ?? "";
  }

  /** Unacknowledged QoS 1 and 2 exchanges: the whole of 4.1's client-side
   * session state. */
  get inFlight() {
    return native.sessionInFlight(this[HANDLE]);
  }

  /** Received QoS 2 identifiers awaiting their PUBREL. */
  get awaitingPubrel() {
    return native.sessionAwaitingPubrel(this[HANDLE]);
  }

  /** Whether there is nothing to resume. */
  get isEmpty() {
    return native.sessionIsEmpty(this[HANDLE]);
  }

  /** This client's own declared `Receive Maximum`, a different number from
   * `sendQuota` (3.1.2.11.3 against 3.2.2.3.3). */
  get receiveMaximum() {
    return native.sessionReceiveMaximum(this[HANDLE]);
  }

  /** How many more QoS 1 or 2 publishes may be in flight before the next
   * one stalls: the smaller of the server's `Receive Maximum` (this
   * client's own until a CONNACK declared one) and the library's in-flight
   * ceiling (`maxInflight`), minus what is outstanding. */
  get sendQuota() {
    return native.sessionSendQuota(this[HANDLE]);
  }

  /** The filters this session believes it is subscribed to, a frozen array
   * of frozen `{ filter, maximumQos, noLocal, retainAsPublished,
   * retainHandling, subscriptionId, granted }` (`granted` the SUBACK byte,
   * `subscriptionId` null when none). A mirror of the server's state and
   * not an authority. */
  get subscriptions() {
    return Object.freeze(native.sessionSubscriptions(this[HANDLE]).map(subscriptionRecord));
  }

  /** Which of this session's filters select `topic`: MQTT's matcher, run
   * locally, for a server that sends no Subscription Identifiers. */
  matching(topic) {
    text("topic", topic);
    return this.subscriptions.filter((s) => matches(s.filter, topic)).map((s) => s.filter);
  }

  /** Throws the whole session away, as Clean Start 1 does before
   * connecting. */
  clear() {
    native.sessionClear(this[HANDLE]);
  }
}

// ---- enhanced authentication (4.12) ----

/** How long a request waits for its answer before the library refuses it.
 * The connect itself is bounded by `connectTimeoutMs`, which ends the
 * exchange first unless it was raised. */
const BOUND_MS = 30_000;

const ANSWERED = Symbol("weida-mqtt.answered");
const AUTHENTICATOR = Symbol("weida-mqtt.authenticator");
const FAILURE = Symbol("weida-mqtt.failure");

/**
 * One AUTH round the server asked the client to answer. `kind` is
 * `"challenge"` (the answer becomes the client's Authentication Data) or
 * `"finish"` (the server's final data, which the client verifies: any
 * answer accepts the server, `refuse()` refuses it). `data` is the server's
 * Authentication Data, or null when it sent none: the first request of a
 * re-authentication is a `"challenge"` with null data, because the client
 * speaks first. The request is valid while the authenticator runs.
 */
export class AuthRequest extends Handle {
  constructor() {
    super();
    noConstructor("AuthRequest", "an authenticator's argument");
  }

  get kind() {
    return native.authRequestKind(this[HANDLE]) === constant("AUTH_CHALLENGE") ? "challenge" : "finish";
  }

  get data() {
    return native.authRequestData(this[HANDLE]);
  }

  /** Answers, once; throws WEIDA_MQTT_ECLOSED where the request was already
   * answered or its bound expired. */
  respond(data = new Uint8Array(0)) {
    native.authRequestAnswer(this[HANDLE], bytes("data", data));
    this[ANSWERED] = true;
  }

  /** Refuses: the connect (or the re-authentication) fails with
   * WEIDA_MQTT_EAUTHENTICATION_FAILED. */
  refuse() {
    native.authRequestRefuse(this[HANDLE]);
    this[ANSWERED] = true;
  }
}

/** The authentication queue of one connection and the authenticator that
 * answers it. It serves its connection for as long as the connection lives,
 * because `reauthenticate` asks it again, so a Client keeps it. */
class AuthQueue extends Handle {}

function authQueue(authenticator) {
  const queue = adopt(AuthQueue, native.authQueueNew(BOUND_MS));
  queue[AUTHENTICATOR] = authenticator;
  queue[FAILURE] = undefined;
  return queue;
}

/** Answers one request with what the authenticator returned (bytes answer,
 * anything else refuses) unless it answered itself; a throw or rejection
 * refuses, and the operation's failure is chained to it. */
async function answer(queue, request) {
  try {
    const result = await queue[AUTHENTICATOR](request);
    if (!request[ANSWERED]) {
      if (isBytes(result)) {
        request.respond(result);
      } else {
        request.refuse();
      }
    }
  } catch (failure) {
    queue[FAILURE] = failure;
    if (!request[ANSWERED]) {
      try {
        request.refuse();
      } catch {
        // The bound expired first: the library refused it already.
      }
    }
  } finally {
    request.drop();
  }
}

/** Takes and answers the queue's requests until `signal` aborts or the
 * queue is dropped. */
async function serve(queue, signal) {
  const handle = queue[HANDLE];
  for (;;) {
    let request;
    try {
      request = await call(
        queue,
        () => native.authQueueRecv(handle),
        () => native.authQueueFd(handle),
        signal,
      );
    } catch {
      return;
    }
    await answer(queue, adopt(AuthRequest, request));
  }
}

/** Runs the operation `run` starts while `queue` (or none) is served, as
 * docs/c/mqtt.md requires: a connect that only waited on its own descriptor
 * would deadlock until the queue's bound refused the request. A failure of
 * the operation is chained (`cause`) to what the authenticator threw. */
async function served(queue, run) {
  if (queue === null) {
    return run();
  }
  const stop = new AbortController();
  queue[FAILURE] = undefined;
  void serve(queue, stop.signal);
  try {
    return await run();
  } catch (error) {
    if (error instanceof MqttError && queue[FAILURE] !== undefined && error.cause === undefined) {
      Object.defineProperty(error, "cause", {
        value: queue[FAILURE],
        writable: true,
        configurable: true,
      });
    }
    throw error;
  } finally {
    stop.abort();
  }
}

// ---- the context, the client and the events ----

const SESSION = Symbol("weida-mqtt.session");
const SERVING = Symbol("weida-mqtt.serving");

function defaultThreads() {
  const n = globalThis.navigator?.hardwareConcurrency;
  if (Number.isInteger(n) && n > 0) {
    return n;
  }
  try {
    return os.availableParallelism?.() ?? os.cpus().length ?? 1;
  } catch {
    return 1;
  }
}

/**
 * A context owning a reactor of `workerThreads` threads (one per core by
 * default). The reactor is the library's: no JavaScript event loop drives
 * it. It shuts down in the background once the context and every client,
 * events and operation made from it are gone, so dropping the context first
 * is fine.
 */
export class Context extends Handle {
  constructor(options = {}) {
    super();
    const o = optionsOf(options, ["workerThreads"], "Context");
    const threads =
      o.workerThreads == null ? defaultThreads() : integer("workerThreads", o.workerThreads, U64, 1);
    init(this, native.contextOwned(threads));
  }

  /** The same as the constructor, named. */
  static owned(workerThreads = null) {
    return new Context({ workerThreads });
  }

  /** Always throws MqttError `WEIDA_MQTT_ERUNTIME`: libweida_mqtt owns its
   * reactor and has no constructor that joins an ambient one. Kept so a
   * caller that tried it learns why. */
  static current() {
    throw native.errorWith(
      constant("ERUNTIME"),
      null,
      "there is no ambient reactor: a Context owns its own",
      null,
      0,
    );
  }

  /** A second context on `other`'s reactor (dropping either drops it). */
  static sharing(other) {
    return init(Object.create(Context.prototype), handleOf(other, Context));
  }

  /**
   * Connects to `address` (`host:port` or `[v6]:port`) and resolves on the
   * CONNACK with a frozen `{ client, events }`. The session is created here
   * and dies with the client, so this connection cannot be resumed:
   * `connectSession` is the one that can. `authenticator` answers the
   * server's AUTH rounds when `options` name an `authenticationMethod`
   * (see AuthRequest): a function taking an AuthRequest that returns, or
   * resolves with, the bytes to send (an empty Uint8Array accepts a
   * `"finish"`), answers the request itself, or refuses by returning
   * nothing, calling `refuse()` or throwing; the connect then rejects with
   * kind "AuthenticationFailed", its `cause` what was thrown.
   */
  async connect(address, options = null, { authenticator = null, signal } = {}) {
    return connecting(this, address, null, options, authenticator, signal);
  }

  /**
   * Connects on a Session the caller holds, which is what makes a later
   * reconnect a resumption: the unacknowledged QoS 1 and 2 exchanges are the
   * session's, so they survive the connection and are retransmitted on the
   * next one, once, just after a CONNACK with `Session Present` 1
   * ([MQTT-4.4.0-1]). There is no retry timer.
   */
  async connectSession(address, session, options = null, { authenticator = null, signal } = {}) {
    if (!(session instanceof Session)) {
      throw new TypeError("session is a Session");
    }
    return connecting(this, address, session, options, authenticator, signal);
  }
}

async function connecting(context, address, session, options, authenticator, signal) {
  text("address", address);
  if (options === null || options === undefined) {
    options = new ConnectOptions();
  } else if (!(options instanceof ConnectOptions)) {
    throw new TypeError("options is a ConnectOptions");
  }
  if (authenticator !== null && authenticator !== undefined && typeof authenticator !== "function") {
    throw new TypeError("authenticator is a function taking an AuthRequest");
  }
  signal?.throwIfAborted();
  const queue = authenticator ? authQueue(authenticator) : null;
  let connected;
  try {
    connected = await served(queue, () =>
      op(
        context,
        () =>
          withBuilt(buildOptions, options, (o) =>
            native.clientConnectFull(
              context[HANDLE],
              address,
              o,
              session === null ? null : session[HANDLE],
              queue === null ? null : queue[HANDLE],
            ),
          ),
        native.clientConnectOpWait,
        native.clientConnectOpFd,
        signal,
      ),
    );
  } catch (error) {
    queue?.drop();
    throw error;
  }
  const client = adopt(Client, connected.client);
  client[SESSION] = session;
  client[SERVING] = queue;
  return Object.freeze({ client, events: adopt(Events, connected.events) });
}

const DISCONNECT_CODES = new Set(
  Object.entries(C)
    .filter(([name]) => name.startsWith("WEIDA_MQTT_DISCONNECT_"))
    .map(([, value]) => value),
);

const RESUMPTIONS = new Map([
  [constant("RESUMPTION_RESUMED"), "resumed"],
  [constant("RESUMPTION_FRESH"), "fresh"],
  [constant("RESUMPTION_DISCARDED"), "discarded"],
]);

/** The application's end of one connection; every operation returns a
 * Promise that resolves when it finished. */
export class Client extends Handle {
  constructor() {
    super();
    noConstructor("Client", "Context.connect()");
  }

  /**
   * Publishes `message`, resolving with the Completion the hop certified:
   * QoS 0 at once, QoS 1 on the PUBACK, QoS 2 on the PUBCOMP, or early on a
   * PUBREC of 0x80 or above. A spent send quota stalls this call rather than
   * being exceeded ([MQTT-4.9.0-2]); QoS 0 is never counted.
   */
  async publish(message, { signal } = {}) {
    if (!(message instanceof Message)) {
      throw new TypeError("message is a Message");
    }
    const done = await op(
      this,
      () => withBuilt(buildMessage, message, (m) => native.clientPublish(this[HANDLE], m)),
      native.clientPublishOpWait,
      native.clientPublishOpFd,
      signal,
    );
    return completion(done);
  }

  /**
   * Subscribes, resolving on the SUBACK with one granted code per filter, in
   * the order the filters were sent ([MQTT-3.9.3-1]). A failure code for one
   * filter leaves the others granted, so this does not reject when one
   * filter is refused: 0, 1 and 2 are the granted maximum QoS, which may be
   * less than asked for, and 0x80 or above a failure for that filter.
   * `subscriptionId` (1 to 268,435,455) comes back on every delivery the
   * subscription causes.
   */
  async subscribe(subscriptions, { subscriptionId = null, signal } = {}) {
    if (typeof subscriptions?.[Symbol.iterator] !== "function") {
      throw new TypeError("subscriptions is an array of Subscription");
    }
    const list = Array.from(subscriptions);
    for (const s of list) {
      if (!(s instanceof Subscription)) {
        throw new TypeError("subscriptions is an array of Subscription");
      }
    }
    const id = subscriptionId == null ? -1 : integer("subscriptionId", subscriptionId, I64);
    return op(
      this,
      () => {
        const handles = [];
        try {
          for (const s of list) {
            handles.push(buildSubscription(s));
          }
          return native.clientSubscribeWith(this[HANDLE], handles, id);
        } finally {
          for (const h of handles) {
            native.drop(h);
          }
        }
      },
      native.clientSubscribeOpWait,
      native.clientSubscribeOpFd,
      signal,
    );
  }

  /** Unsubscribes, resolving on the UNSUBACK with one code per filter. 0x11
   * `No subscription existed` is a success: the end state asked for holds
   * either way. */
  async unsubscribe(filters, { signal } = {}) {
    if (typeof filters === "string" || typeof filters?.[Symbol.iterator] !== "function") {
      throw new TypeError("filters is an array of strings, not one string");
    }
    const list = Array.from(filters, (f) => text("filter", f));
    return op(
      this,
      () => native.clientUnsubscribe(this[HANDLE], list),
      native.clientUnsubscribeOpWait,
      native.clientUnsubscribeOpFd,
      signal,
    );
  }

  /**
   * Sends DISCONNECT and closes. `reasonCode` 0x00 (NORMAL_DISCONNECTION)
   * tells the server to discard the Will ([MQTT-3.14.4-3]); 0x04
   * (DISCONNECT_WITH_WILL_MESSAGE) asks for it anyway. `sessionExpiryMs`
   * revises the interval at close (3.14.2.2.2); 0 is what a client that is
   * finished should say.
   */
  async disconnect({ reasonCode = NORMAL_DISCONNECTION, sessionExpiryMs = null, signal } = {}) {
    integer("reasonCode", reasonCode, 255);
    if (!DISCONNECT_CODES.has(reasonCode)) {
      throw new RangeError(
        `0x${reasonCode.toString(16).toUpperCase().padStart(2, "0")} is not a DISCONNECT reason code (3.14.2.1)`,
      );
    }
    const expiry = optionalMillis("sessionExpiryMs", sessionExpiryMs);
    await op(
      this,
      () => native.clientDisconnectWith(this[HANDLE], reasonCode, expiry),
      native.clientDisconnectOpWait,
      native.clientDisconnectOpFd,
      signal,
    );
  }

  /** Sends PINGREQ now, whatever the keep-alive timer thinks. */
  async ping({ signal } = {}) {
    await op(
      this,
      () => native.clientPing(this[HANDLE]),
      native.clientPingOpWait,
      native.clientPingOpFd,
      signal,
    );
  }

  /** Re-authenticates on the live connection ([MQTT-4.12.1-1]), asking the
   * authenticator the connection was made with. Rejects with kind
   * "Configuration" where the connection named no Authentication Method. */
  async reauthenticate({ signal } = {}) {
    await served(this[SERVING] ?? null, () =>
      op(
        this,
        () => native.clientReauthenticate(this[HANDLE]),
        native.clientReauthenticateOpWait,
        native.clientReauthenticateOpFd,
        signal,
      ),
    );
  }

  /** The Client Identifier in force: the one sent, or the one the server
   * assigned to an empty request ([MQTT-3.1.3-6]). */
  get clientId() {
    return native.clientClientId(this[HANDLE]) ?? "";
  }

  /** `Session Present` from CONNACK. */
  get sessionPresent() {
    return native.clientSessionPresent(this[HANDLE]);
  }

  /** What `Session Present` obliged the client to do: `"resumed"` (the
   * session's exchanges went back on the wire), `"fresh"` (neither side had
   * anything) or `"discarded"` (the server had no session and the client's
   * state was discarded). */
  get resumption() {
    return RESUMPTIONS.get(native.clientResumption(this[HANDLE])) ?? null;
  }

  /** Whether the transport is encrypted (a Tls was given): the User Name,
   * the Password and the Authentication Data travel in the CONNECT. */
  get isEncrypted() {
    return native.clientIsEncrypted(this[HANDLE]);
  }

  /** The keep-alive interval in force: the client's, or the server's
   * `Server Keep Alive` where it sent one ([MQTT-3.2.2-21]); null when the
   * mechanism is off. */
  get keepAliveMs() {
    const us = native.clientKeepAliveUs(this[HANDLE]);
    return us === null ? null : us / 1000;
  }

  /** `Response Information` from CONNACK, where the server offered one. */
  get responseInformation() {
    return native.clientResponseInformation(this[HANDLE]);
  }

  /** A Response Topic under the namespace the server offered, or null where
   * it offered none: without `Response Information` there is no
   * protocol-level way to learn which topics this client may reply on. */
  responseTopic(suffix = "") {
    return native.clientResponseTopic(this[HANDLE], text("suffix", suffix));
  }

  /** Everything the server declared in CONNACK, a frozen object of 15
   * keys with the protocol's defaults applied to what it left out. */
  get server() {
    const raw = native.clientServerLimits(this[HANDLE]);
    return Object.freeze({
      maximumQos: raw.maximumQos,
      retainAvailable: raw.retainAvailable,
      receiveMaximum: raw.receiveMaximum,
      maximumPacketSize: raw.maximumPacketSize,
      topicAliasMaximum: raw.topicAliasMaximum,
      wildcardSubscriptionAvailable: raw.wildcardSubscriptionAvailable,
      subscriptionIdentifiersAvailable: raw.subscriptionIdentifiersAvailable,
      sharedSubscriptionAvailable: raw.sharedSubscriptionAvailable,
      serverKeepAliveMs: raw.serverKeepAliveUs === null ? null : raw.serverKeepAliveUs / 1000,
      sessionExpiryIntervalMs:
        raw.sessionExpiryIntervalUs === null ? null : raw.sessionExpiryIntervalUs / 1000,
      assignedClientIdentifier: raw.assignedClientIdentifier,
      responseInformation: raw.responseInformation,
      serverReference: raw.serverReference,
      reasonString: raw.reasonString,
      sendPacketCeiling: raw.sendPacketCeiling,
    });
  }

  /** The Session this connection runs on: the one given to `connectSession`,
   * or, for `connect`, the connection's own, a handle sharing its state
   * that a later `connectSession` resumes. */
  get session() {
    if (this[SESSION] == null) {
      this[SESSION] = adopt(Session, native.clientSession(this[HANDLE]));
    }
    return this[SESSION];
  }

  /** The client's mirror of what it is subscribed to, as
   * `Session.subscriptions` (also for a connection without a Session of
   * the caller's). */
  get subscriptions() {
    return Object.freeze(native.clientSubscriptions(this[HANDLE]).map(subscriptionRecord));
  }

  /** Releases the client and its authentication queue now; say goodbye with
   * `disconnect` first. */
  drop() {
    super.drop();
    this[SERVING]?.drop();
  }
}

/** The next event of any kind as the addon decodes it, or null once the
 * connection task finished and every event was taken. */
function take(events, signal) {
  const handle = events[HANDLE];
  return call(
    events,
    () => native.eventsNext(handle),
    () => native.eventsFd(handle),
    signal,
  );
}

/**
 * The stream of what arrived on one connection. `for await (const delivery
 * of events)` and `recv()` yield deliveries and nothing else: the
 * connection ending in order ends them, and ending because the server said
 * why throws the MqttError of its reason code. A resumed exchange
 * completing and a stored message the library gave up on are skipped there
 * and returned by `nextEvent()`. Leaving a loop early leaves the stream
 * usable; aborting a receive loses nothing: the next one gets the delivery.
 */
export class Events extends Handle {
  constructor() {
    super();
    noConstructor("Events", "Context.connect()");
  }

  /** The next Delivery, or null once the connection ended in order. */
  async recv({ signal } = {}) {
    for (;;) {
      const event = await take(this, signal);
      if (event === null) {
        return null;
      }
      if (event.kind === "delivered") {
        return delivery(event.delivery);
      }
      if (event.kind === "disconnected") {
        if (event.error.kind === "NotConnected") {
          return null;
        }
        throw event.error;
      }
    }
  }

  /**
   * The next event of any kind, frozen: `{ kind: "delivered", delivery }`,
   * `{ kind: "completed", packetId, completion }` (an exchange that outlived
   * the connection it started on), or `{ kind: "abandoned", packetId, cause
   * }` (a message the session held from an earlier connection that no
   * longer fits what the server accepts); null once the connection task has
   * finished and every event has been taken. The connection ending throws,
   * as in `recv`, and an orderly end throws kind "NotConnected".
   */
  async nextEvent({ signal } = {}) {
    const event = await take(this, signal);
    if (event === null) {
      return null;
    }
    switch (event.kind) {
      case "delivered":
        return Object.freeze({ kind: "delivered", delivery: delivery(event.delivery) });
      case "completed":
        return Object.freeze({
          kind: "completed",
          packetId: event.packetId,
          completion: completion(event.completion),
        });
      case "abandoned":
        return Object.freeze({ kind: "abandoned", packetId: event.packetId, cause: event.cause });
      default:
        throw event.error;
    }
  }

  async *[Symbol.asyncIterator]() {
    for (let d = await this.recv(); d !== null; d = await this.recv()) {
      yield d;
    }
  }
}
