// What crosses the boundary (the Python package's weida_amqp/_values.py): a
// message out, a delivery in, a terminus, an outcome, the TLS terms, and the
// read-only snapshots (Windows, Credit, Negotiated).
//
// Every class is an immutable value. The ones a caller builds (Message,
// Source, Target, TlsClient) check their arguments where they are written
// and become a C builder only for the call that needs one; the ones a caller
// reads (Delivery, Outcome, Windows, Credit, Negotiated) are copied out of
// the library's handle when they arrive, so holding one pins nothing of the
// connection.
//
// A delivery's sections are decoded on demand, not on arrival: `payload` is
// the message's octets as they arrived, and the header, properties,
// annotations, application properties, footer and body are decoded the
// first time one is asked for, once. A forwarder that never looks pays
// nothing, and the octets stay the message's identity (Part 3: the bare
// message MUST NOT be modified, so the octets are what a signature covers).
import { fileURLToPath } from "node:url";

import { AmqpSymbol, Described, Uuid, decode, encode, encodeMap } from "./amqp-value.js";
import { configuration } from "./errors.js";
import native from "./native.js";
import {
  bytes,
  certPem,
  configured,
  describe,
  duration,
  integer,
  isAnchor,
  isBytes,
  keyPem,
  millis,
  optionalBytes,
  optionalInteger,
  optionalText,
  optionsOf,
  text,
  withBuilt,
} from "./shared/convert.js";
import { noConstructor } from "./shared/handle.js";

const C = native.CONSTANTS;
const constant = (name) => C[`WEIDA_AMQP_${name}`];

export const U16 = 0xffff;
export const U32 = 0xffffffff;
export const U64 = 2n ** 64n - 1n;
export const I64 = 2n ** 63n - 1n;

// ---- names: every enumeration of the C ABI as the specification's names ----

const names = (pairs) => Object.freeze(Object.fromEntries(pairs.map(([n, c]) => [n, constant(c)])));

export const SENDER_SETTLE_MODES = names([
  ["unsettled", "SND_SETTLE_MODE_UNSETTLED"],
  ["settled", "SND_SETTLE_MODE_SETTLED"],
  ["mixed", "SND_SETTLE_MODE_MIXED"],
]);
export const RECEIVER_SETTLE_MODES = names([
  ["first", "RCV_SETTLE_MODE_FIRST"],
  ["second", "RCV_SETTLE_MODE_SECOND"],
]);
export const DURABILITIES = names([
  ["none", "DURABILITY_NONE"],
  ["configuration", "DURABILITY_CONFIGURATION"],
  ["unsettled-state", "DURABILITY_UNSETTLED_STATE"],
]);
export const EXPIRY_POLICIES = names([
  ["link-detach", "EXPIRY_POLICY_LINK_DETACH"],
  ["session-end", "EXPIRY_POLICY_SESSION_END"],
  ["connection-close", "EXPIRY_POLICY_CONNECTION_CLOSE"],
  ["never", "EXPIRY_POLICY_NEVER"],
]);
export const DISTRIBUTION_MODES = names([
  ["move", "DISTRIBUTION_MODE_MOVE"],
  ["copy", "DISTRIBUTION_MODE_COPY"],
]);
export const OUTCOMES = names([
  ["accepted", "OUTCOME_ACCEPTED"],
  ["rejected", "OUTCOME_REJECTED"],
  ["released", "OUTCOME_RELEASED"],
  ["modified", "OUTCOME_MODIFIED"],
]);
export const TLS_MODES = names([
  ["layered", "TLS_MODE_LAYERED"],
  ["direct", "TLS_MODE_DIRECT"],
]);
export const ROLES = names([
  ["sender", "ROLE_SENDER"],
  ["receiver", "ROLE_RECEIVER"],
]);
export const CONNECTION_STATES = names([
  ["open", "CONNECTION_STATE_OPEN"],
  ["closing", "CONNECTION_STATE_CLOSING"],
  ["closed", "CONNECTION_STATE_CLOSED"],
  ["failed", "CONNECTION_STATE_FAILED"],
]);
export const SESSION_STATES = names([
  ["beginning", "SESSION_STATE_BEGINNING"],
  ["begun", "SESSION_STATE_BEGUN"],
  ["ending", "SESSION_STATE_ENDING"],
  ["discarding", "SESSION_STATE_DISCARDING"],
  ["ended", "SESSION_STATE_ENDED"],
]);
export const LINK_STATES = names([
  ["attaching", "LINK_STATE_ATTACHING"],
  ["attached", "LINK_STATE_ATTACHED"],
  ["detaching", "LINK_STATE_DETACHING"],
  ["detached", "LINK_STATE_DETACHED"],
]);

function shown(value) {
  return typeof value === "string" ? JSON.stringify(value) : String(value);
}

/** The constant of a name from `table`; a name outside the set is refused
 * (kind "Configuration", the names listed), never defaulted. */
export function choice(what, table, value) {
  if (typeof value !== "string" || !Object.hasOwn(table, value)) {
    throw configuration(`${shown(value)} is not ${what}; the names are: ${Object.keys(table).join(", ")}`);
  }
  return table[value];
}

/** The name of the constant `value` in `table`, or `unknown-<value>`. */
export function nameOf(table, value) {
  for (const [name, number] of Object.entries(table)) {
    if (number === value) {
      return name;
    }
  }
  return `unknown-${value}`;
}

export function senderSettleMode(name) {
  if (typeof name !== "string" || !Object.hasOwn(SENDER_SETTLE_MODES, name)) {
    throw configuration(
      `${shown(name)} is not a snd-settle-mode; Part 2 section 2.7.3 names three: unsettled, settled, mixed`,
    );
  }
  return SENDER_SETTLE_MODES[name];
}

export function receiverSettleMode(name) {
  if (typeof name !== "string" || !Object.hasOwn(RECEIVER_SETTLE_MODES, name)) {
    throw configuration(`${shown(name)} is not a rcv-settle-mode; Part 2 section 2.7.3 names two: first, second`);
  }
  return RECEIVER_SETTLE_MODES[name];
}

/** A list of strings (capabilities, outcome symbols), frozen; one string is
 * refused, not taken as a list of its characters. */
export function strings(name, value) {
  if (value == null) {
    return Object.freeze([]);
  }
  if (typeof value === "string" || typeof value[Symbol.iterator] !== "function") {
    throw new TypeError(`${name} is an array of strings, not ${describe(value)}`);
  }
  return Object.freeze(Array.from(value, (item) => text(name, item)));
}

/** A tri-state flag as the ABI takes it: null is none (-1), not false. */
function tristate(value) {
  return value == null ? -1 : value ? 1 : 0;
}

/** A 64-bit integer the addon read as a BigInt, as a number where safe. */
function integer64(value) {
  return typeof value === "bigint" && value <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(value) : value;
}

function decodedOrNull(octets) {
  return octets === null ? null : decode(octets);
}

// ---- TLS ----

const TLS_OPTIONS = ["ca", "identity", "serverName", "verify"];

/**
 * The client side of TLS for a connection (`amqps`), immutable. `ca` is
 * what the server's certificate must chain to: PEM bytes, an
 * X509Certificate, the path of a PEM file (a string or a file: URL, read
 * when the connection is configured), or an array of those. `identity` is
 * an optional client certificate `{ cert, key }` (`cert` PEM bytes, an
 * X509Certificate or an array of them, `key` PEM bytes or a private
 * KeyObject), which is what SASL EXTERNAL takes its identity from.
 * `serverName` is the name the certificate must carry, the host of the
 * connection by default. `verify: false` skips the certificate check
 * entirely, for a test against a throwaway certificate and nothing else.
 * Verifying with no `ca` is refused where the connection is configured: it
 * could only fail every handshake.
 */
export class TlsClient {
  constructor(options = {}) {
    const o = optionsOf(options, TLS_OPTIONS, "TlsClient");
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

export function buildTls(t) {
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

// ---- termini ----

const TERMINUS_OPTIONS = ["durable", "expiryPolicy", "timeoutSeconds", "dynamic", "dynamicNodeProperties", "capabilities"];
const SOURCE_OPTIONS = [...TERMINUS_OPTIONS, "distributionMode", "filter", "defaultOutcome", "outcomes"];

/** What a Source and a Target share: every option that is null is left to
 * the library's default. */
function fillTerminus(self, address, o) {
  if (o.durable != null) {
    choice("a terminus durability", DURABILITIES, o.durable);
  }
  if (o.expiryPolicy != null) {
    choice("an expiry policy", EXPIRY_POLICIES, o.expiryPolicy);
  }
  if (o.dynamicNodeProperties != null) {
    encodeMap("dynamicNodeProperties", o.dynamicNodeProperties);
  }
  self.address = optionalText("address", address);
  self.durable = o.durable ?? null;
  self.expiryPolicy = o.expiryPolicy ?? null;
  self.timeoutSeconds = optionalInteger("timeoutSeconds", o.timeoutSeconds, U32);
  self.dynamic = Boolean(o.dynamic);
  self.dynamicNodeProperties = o.dynamicNodeProperties ?? null;
  self.capabilities = strings("capabilities", o.capabilities);
}

/** The setters a Source and a Target share, on the builder `h` of `kind`
 * ("source" or "target"). */
function terminusSetters(kind, h, t) {
  const setter = (name) => native[`${kind}${name}`];
  if (t.address !== null) {
    setter("SetAddress")(h, t.address);
  }
  if (t.durable !== null) {
    setter("SetDurable")(h, DURABILITIES[t.durable]);
  }
  if (t.expiryPolicy !== null) {
    setter("SetExpiryPolicy")(h, EXPIRY_POLICIES[t.expiryPolicy]);
  }
  if (t.timeoutSeconds !== null) {
    setter("SetTimeout")(h, t.timeoutSeconds);
  }
  if (t.dynamic) {
    setter("SetDynamic")(h, true);
  }
  if (t.dynamicNodeProperties !== null) {
    setter("SetDynamicNodeProperties")(h, encodeMap("dynamicNodeProperties", t.dynamicNodeProperties));
  }
  for (const capability of t.capabilities) {
    setter("AddCapability")(h, capability);
  }
}

/** The fields a Source and a Target share, from what the addon copied out:
 * every field has a value, the library's default where nothing was set. */
function readTerminus(self, raw) {
  self.address = raw.address;
  self.durable = nameOf(DURABILITIES, raw.durable);
  self.expiryPolicy = nameOf(EXPIRY_POLICIES, raw.expiryPolicy);
  self.timeoutSeconds = raw.timeout;
  self.dynamic = raw.dynamic;
  self.dynamicNodeProperties = decodedOrNull(raw.dynamicNodeProperties);
  self.capabilities = Object.freeze(raw.capabilities);
}

/**
 * The source terminus of a link: where messages come from, immutable.
 * `address` names the node; `dynamic: true` asks the peer to create one and
 * report its address (read from `negotiated().remoteSource`). `durable` is
 * "none", "configuration" or "unsettled-state"; `expiryPolicy` is
 * "link-detach", "session-end", "connection-close" or "never";
 * `timeoutSeconds` is the whole seconds the terminus outlives its expiry
 * policy (the protocol counts seconds). `distributionMode` is "move" or
 * "copy". `filter` is a map (string keys are symbols), for instance of a
 * Described selector; `defaultOutcome` is one value (a Described outcome);
 * `outcomes` lists the outcome symbols the source supports. The library
 * validates and carries these and interprets none of them.
 */
export class Source {
  constructor(address = null, options = {}) {
    const o = optionsOf(options, SOURCE_OPTIONS, "Source");
    if (o.distributionMode != null) {
      choice("a distribution mode", DISTRIBUTION_MODES, o.distributionMode);
    }
    if (o.filter != null) {
      encodeMap("filter", o.filter);
    }
    if (o.defaultOutcome != null) {
      encode(o.defaultOutcome);
    }
    fillTerminus(this, address, o);
    this.distributionMode = o.distributionMode ?? null;
    this.filter = o.filter ?? null;
    this.defaultOutcome = o.defaultOutcome ?? null;
    this.outcomes = strings("outcomes", o.outcomes);
    Object.freeze(this);
  }

  /** The source's encoding (`to_value`), as an `attach` carries it. */
  encode() {
    return withBuilt(buildSource, this, (h) => native.sourceEncode(h));
  }

  /** The source an encoding describes (`from_value`), every field read
   * back. */
  static decode(octets) {
    return sourceFrom(native.sourceDecode(bytes("octets", octets)));
  }
}

export function buildSource(s) {
  return configured(native.sourceNew(), (h) => {
    terminusSetters("source", h, s);
    if (s.distributionMode !== null) {
      native.sourceSetDistributionMode(h, DISTRIBUTION_MODES[s.distributionMode]);
    }
    if (s.filter !== null) {
      native.sourceSetFilter(h, encodeMap("filter", s.filter));
    }
    if (s.defaultOutcome !== null) {
      native.sourceSetDefaultOutcome(h, encode(s.defaultOutcome));
    }
    for (const outcome of s.outcomes) {
      native.sourceAddOutcome(h, outcome);
    }
  });
}

export function sourceFrom(raw) {
  const s = Object.create(Source.prototype);
  readTerminus(s, raw);
  s.distributionMode = raw.distributionMode < 0 ? null : nameOf(DISTRIBUTION_MODES, raw.distributionMode);
  s.filter = decodedOrNull(raw.filter);
  s.defaultOutcome = decodedOrNull(raw.defaultOutcome);
  s.outcomes = Object.freeze(raw.outcomes);
  return Object.freeze(s);
}

/** The target terminus of a link: where messages go, immutable. `address`,
 * `durable`, `expiryPolicy`, `timeoutSeconds`, `dynamic`,
 * `dynamicNodeProperties` and `capabilities` are those of Source; an
 * anonymous target is `new Target()`. */
export class Target {
  constructor(address = null, options = {}) {
    fillTerminus(this, address, optionsOf(options, TERMINUS_OPTIONS, "Target"));
    Object.freeze(this);
  }

  /** The target's encoding (`to_value`). */
  encode() {
    return withBuilt(buildTarget, this, (h) => native.targetEncode(h));
  }

  /** The target an encoding describes (`from_value`). */
  static decode(octets) {
    return targetFrom(native.targetDecode(bytes("octets", octets)));
  }
}

export function buildTarget(t) {
  return configured(native.targetNew(), (h) => terminusSetters("target", h, t));
}

export function targetFrom(raw) {
  const t = Object.create(Target.prototype);
  readTerminus(t, raw);
  return Object.freeze(t);
}

// ---- the message ----

const MESSAGE_OPTIONS = [
  "text",
  "value",
  "durable",
  "priority",
  "ttlMs",
  "firstAcquirer",
  "deliveryCount",
  "messageId",
  "correlationId",
  "userId",
  "to",
  "subject",
  "replyTo",
  "contentType",
  "contentEncoding",
  "groupId",
  "replyToGroupId",
  "groupSequence",
  "absoluteExpiryTime",
  "creationTime",
  "applicationProperties",
  "messageAnnotations",
  "deliveryAnnotations",
  "footer",
];

const PROPERTY_TEXTS = ["to", "subject", "replyTo", "contentType", "contentEncoding", "groupId", "replyToGroupId"];

/** A message-id or correlation-id: a string, an integer (ulong: a number or
 * a BigInt), bytes or a Uuid. */
function identifier(name, value) {
  if (typeof value === "string") {
    return text(name, value);
  }
  if (typeof value === "number" || typeof value === "bigint") {
    return integer(name, value, U64);
  }
  if (value instanceof Uuid) {
    return value;
  }
  if (isBytes(value)) {
    return bytes(name, value);
  }
  throw new TypeError(`${name} is a string, an integer (ulong), bytes or a Uuid, not ${describe(value)}`);
}

/** A point in time as milliseconds since the epoch: a Date, or the
 * milliseconds (a number or a BigInt). */
function timestamp(name, value) {
  if (value instanceof Date) {
    const ms = value.getTime();
    if (Number.isNaN(ms)) {
      throw new RangeError(`${name} is an invalid Date`);
    }
    return ms;
  }
  return integer(name, value, I64, -I64 - 1n);
}

/** An application-properties map as a frozen object of string keys, every
 * value checked to have an encoding. */
function applicationProperties(value) {
  if (value == null) {
    return null;
  }
  let entries;
  if (value instanceof Map) {
    entries = [...value.entries()];
  } else if (typeof value === "object" && !Array.isArray(value) && !isBytes(value)) {
    entries = Object.entries(value);
  } else {
    throw new TypeError("applicationProperties is a map: a plain object or a Map of string keys");
  }
  const out = {};
  for (const [key, item] of entries) {
    if (typeof key !== "string") {
      throw new TypeError(`applicationProperties keys are strings, not ${describe(key)}`);
    }
    text("applicationProperties key", key);
    encode(item);
    Object.defineProperty(out, key, { value: item, enumerable: true });
  }
  return Object.freeze(out);
}

/**
 * One message to send: the body, and the sections around it; immutable,
 * built once and sent as often as wanted.
 *
 * `body` is bytes and becomes one `data` section, which is what a payload
 * is. A string is refused unless `text: true`, which sends it as an
 * `amqp-value` of a string (what every broker's own example sends):
 * choosing a section for somebody else's wire format is not this library's
 * to choose. `value` sends any value `encode` spells as an `amqp-value`
 * instead (`body` is then null). The Uint8Array given is kept, not copied.
 *
 * The options are the fields of Part 3 section 3.2's sections:
 * - header: `durable` (a demand, not a hint: a target that cannot honour it
 *   MUST refuse the message), `priority`, `ttlMs`, `firstAcquirer`,
 *   `deliveryCount`;
 * - properties: `messageId` and `correlationId` (a string, an integer as
 *   ulong, bytes or a Uuid), `userId` (bytes), `to`, `subject`, `replyTo`,
 *   `contentType`, `contentEncoding`, `groupId`, `replyToGroupId`,
 *   `groupSequence`, and `absoluteExpiryTime` and `creationTime`
 *   (milliseconds since the epoch, or a Date);
 * - `applicationProperties` (a map of string keys to simple values),
 *   `messageAnnotations`, `deliveryAnnotations` and `footer` (maps, string
 *   keys as symbols).
 */
export class Message {
  constructor(body = null, options = {}) {
    const o = optionsOf(options, MESSAGE_OPTIONS, "Message");
    let kind;
    let content;
    if (Object.hasOwn(o, "value")) {
      if (body != null) {
        throw new TypeError("a message has a body or a value, not both");
      }
      encode(o.value);
      kind = "value";
      content = o.value;
    } else if (body == null) {
      throw new TypeError("a message needs a body: bytes, a string with text: true, or a value");
    } else if (o.text) {
      if (typeof body !== "string") {
        throw new TypeError(`body is a string with text: true, not ${describe(body)}`);
      }
      kind = "text";
      content = text("body", body);
    } else if (typeof body === "string") {
      throw new TypeError("body is bytes (a Uint8Array), not a string; text: true sends a string as an amqp-value");
    } else {
      kind = "data";
      content = bytes("body", body);
    }
    for (const name of PROPERTY_TEXTS) {
      optionalText(name, o[name]);
    }
    for (const name of ["messageAnnotations", "deliveryAnnotations", "footer"]) {
      if (o[name] != null) {
        encodeMap(name, o[name]);
      }
    }
    this.body = content;
    this.kind = kind;
    this.durable = Boolean(o.durable);
    this.priority = optionalInteger("priority", o.priority, 255);
    this.ttlMs = duration("ttlMs", o.ttlMs);
    this.firstAcquirer = o.firstAcquirer == null ? null : Boolean(o.firstAcquirer);
    this.deliveryCount = optionalInteger("deliveryCount", o.deliveryCount, U32);
    this.messageId = o.messageId == null ? null : identifier("messageId", o.messageId);
    this.correlationId = o.correlationId == null ? null : identifier("correlationId", o.correlationId);
    this.userId = optionalBytes("userId", o.userId);
    for (const name of PROPERTY_TEXTS) {
      this[name] = o[name] ?? null;
    }
    this.groupSequence = optionalInteger("groupSequence", o.groupSequence, U32);
    this.absoluteExpiryTime =
      o.absoluteExpiryTime == null ? null : timestamp("absoluteExpiryTime", o.absoluteExpiryTime);
    this.creationTime = o.creationTime == null ? null : timestamp("creationTime", o.creationTime);
    this.applicationProperties = applicationProperties(o.applicationProperties);
    this.messageAnnotations = o.messageAnnotations ?? null;
    this.deliveryAnnotations = o.deliveryAnnotations ?? null;
    this.footer = o.footer ?? null;
    Object.freeze(this);
  }

  /** The octets the library encodes this message as: what a send puts on
   * the wire and a receiver's delivery carries as its payload. */
  encode() {
    return withBuilt(buildMessage, this, (h) => native.messageEncode(h));
  }
}

function setIdentifier(h, which, value) {
  if (typeof value === "string") {
    native[`messageSet${which}String`](h, value);
  } else if (value instanceof Uuid) {
    native[`messageSet${which}Uuid`](h, value.bytes);
  } else if (typeof value === "number" || typeof value === "bigint") {
    native[`messageSet${which}Ulong`](h, value);
  } else {
    native[`messageSet${which}Binary`](h, value);
  }
}

export function buildMessage(m) {
  const h =
    m.kind === "data" ? native.messageNewData(m.body) : native.messageNewValue(encode(m.body));
  return configured(h, () => {
    if (m.durable || m.priority !== null || m.ttlMs !== null || m.firstAcquirer !== null || m.deliveryCount !== null) {
      native.messageSetDurable(h, m.durable);
    }
    if (m.priority !== null) {
      native.messageSetPriority(h, m.priority);
    }
    if (m.ttlMs !== null) {
      native.messageSetTtlMs(h, millis("ttlMs", m.ttlMs));
    }
    if (m.firstAcquirer !== null) {
      native.messageSetFirstAcquirer(h, m.firstAcquirer);
    }
    if (m.deliveryCount !== null) {
      native.messageSetDeliveryCount(h, m.deliveryCount);
    }
    for (const name of PROPERTY_TEXTS) {
      if (m[name] !== null) {
        native[`messageSet${name[0].toUpperCase()}${name.slice(1)}`](h, m[name]);
      }
    }
    if (m.messageId !== null) {
      setIdentifier(h, "MessageId", m.messageId);
    }
    if (m.correlationId !== null) {
      setIdentifier(h, "CorrelationId", m.correlationId);
    }
    if (m.userId !== null) {
      native.messageSetUserId(h, m.userId);
    }
    if (m.groupSequence !== null) {
      native.messageSetGroupSequence(h, m.groupSequence);
    }
    if (m.absoluteExpiryTime !== null) {
      native.messageSetAbsoluteExpiryTime(h, m.absoluteExpiryTime);
    }
    if (m.creationTime !== null) {
      native.messageSetCreationTime(h, m.creationTime);
    }
    for (const [key, item] of Object.entries(m.applicationProperties ?? {})) {
      native.messageSetPropertyEncoded(h, key, encode(item));
    }
    if (m.messageAnnotations !== null) {
      native.messageSetMessageAnnotations(h, encodeMap("messageAnnotations", m.messageAnnotations));
    }
    if (m.deliveryAnnotations !== null) {
      native.messageSetDeliveryAnnotations(h, encodeMap("deliveryAnnotations", m.deliveryAnnotations));
    }
    if (m.footer !== null) {
      native.messageSetFooter(h, encodeMap("footer", m.footer));
    }
  });
}

// ---- the sections of a message that arrived ----

function identifierOf(raw) {
  if (raw.kind === constant("MESSAGE_ID_ULONG")) {
    return integer64(raw.value);
  }
  if (raw.kind === constant("MESSAGE_ID_UUID")) {
    return new Uuid(raw.value);
  }
  return raw.value;
}

function concat(parts) {
  if (parts.length === 1) {
    return parts[0];
  }
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
  let at = 0;
  for (const part of parts) {
    out.set(part, at);
    at += part.length;
  }
  return out;
}

/**
 * The sections of the message the octets `payload` encode, decoded and
 * frozen: `header` (`durable`, `priority`, `ttlMs`, `firstAcquirer`,
 * `deliveryCount`) or null without a header section; `properties` (the
 * fields present, camelCase) or null for none; `applicationProperties`,
 * `messageAnnotations`, `deliveryAnnotations` and `footer` as maps or null;
 * `body` (bytes for one or more `data` sections, joined; the value of an
 * `amqp-value`; an array of the lists of `amqp-sequence` sections; null for
 * no body section, which Part 3 does not permit and a peer may still send);
 * and `bareMessage`, the octets of the bare message, exactly as they
 * arrived: what a signature covers. Throws AmqpError kind "Decode" where the
 * octets are not a message.
 */
export function decodeMessage(payload) {
  const octets = bytes("payload", payload);
  const raw = native.messageDecode(octets);
  let properties = null;
  if (Object.keys(raw.properties).length > 0) {
    properties = { ...raw.properties };
    for (const which of ["messageId", "correlationId"]) {
      if (Object.hasOwn(properties, which)) {
        properties[which] = identifierOf(properties[which]);
      }
    }
    properties = Object.freeze(properties);
  }
  let application = null;
  if (raw.applicationProperties !== null) {
    application = {};
    for (const [key, encoded] of raw.applicationProperties) {
      Object.defineProperty(application, key, {
        value: encoded === null ? null : decode(encoded),
        enumerable: true,
      });
    }
    application = Object.freeze(application);
  }
  let body = null;
  const sections = raw.body.sections;
  if (raw.body.kind === constant("BODY_DATA")) {
    body = concat(sections);
  } else if (raw.body.kind === constant("BODY_VALUE")) {
    body = decode(sections[0]);
  } else if (raw.body.kind === constant("BODY_SEQUENCE")) {
    // One entry per amqp-sequence section, each itself a list: flattening
    // them would lose the boundaries the sender chose.
    body = Object.freeze(sections.map((s) => decode(s)));
  }
  return Object.freeze({
    header: raw.header === null ? null : Object.freeze(raw.header),
    properties,
    applicationProperties: application,
    messageAnnotations: decodedOrNull(raw.messageAnnotations),
    deliveryAnnotations: decodedOrNull(raw.deliveryAnnotations),
    footer: decodedOrNull(raw.footer),
    body,
    bareMessage: octets.subarray(raw.bareOffset, raw.bareOffset + raw.bareLength),
  });
}

// ---- the delivery ----

const SECTIONS = new WeakMap();

function sectionsOf(delivery) {
  let sections = SECTIONS.get(delivery);
  if (sections === undefined) {
    // A message that does not decode is not kept: the next access throws
    // again.
    sections = decodeMessage(delivery.payload);
    SECTIONS.set(delivery, sections);
  }
  return sections;
}

/**
 * One message the peer sent, however many frames it took; immutable.
 * `deliveryId` is the session-scoped id a disposition names and the number
 * every settle call takes; `deliveryTag` is the sender's tag; `settled` says
 * whether the sender settled as it sent (no disposition is expected:
 * settling it writes nothing); `handle` is this end's handle of the link it
 * arrived on; `payload` is the message's octets, every section, exactly as
 * they arrived.
 *
 * The sections are read through methods and decoded once, on the first
 * one; the objects built are kept, so `d.body() === d.body()`. A message
 * that does not decode throws AmqpError kind "Decode" from every section
 * method and stays settleable.
 */
export class Delivery {
  constructor() {
    noConstructor("Delivery", "a receiving link's nextDelivery()");
  }

  /** The body, decoded (see decodeMessage). */
  body() {
    return sectionsOf(this).body;
  }

  /** `header`: `{ durable, priority, ttlMs, firstAcquirer, deliveryCount }`,
   * or null without a header section. */
  header() {
    return sectionsOf(this).header;
  }

  /** `properties`: the fields that were present, or null for none. */
  properties() {
    return sectionsOf(this).properties;
  }

  /** `application-properties`: the section Part 3 restricts to simple
   * values, which is what makes it the one an intermediary filters on. */
  applicationProperties() {
    return sectionsOf(this).applicationProperties;
  }

  /** `message-annotations`: what travels with the message indefinitely. */
  messageAnnotations() {
    return sectionsOf(this).messageAnnotations;
  }

  /** `delivery-annotations`: one hop only, sender to receiver. */
  deliveryAnnotations() {
    return sectionsOf(this).deliveryAnnotations;
  }

  /** `footer`: the values computable only once the whole bare message is
   * seen. */
  footer() {
    return sectionsOf(this).footer;
  }

  /** The octets of the bare message within `payload`: what a signature
   * covers. */
  bareMessage() {
    return sectionsOf(this).bareMessage;
  }
}

export function deliveryFrom(raw) {
  const d = Object.create(Delivery.prototype);
  d.deliveryId = raw.deliveryId;
  d.deliveryTag = raw.deliveryTag;
  d.messageFormat = raw.messageFormat;
  d.settled = raw.settled;
  d.handle = raw.handle;
  d.payload = raw.payload;
  return Object.freeze(d);
}

// ---- the outcome ----

/**
 * What the peer committed to: `name` is "accepted", "rejected", "released"
 * or "modified", as the specification spells them (and `String(outcome)`).
 * `mayBeRedelivered` answers whether the message may reach a consumer again
 * (accepted and rejected end its life at this node, released and modified
 * put it back); `incrementsDeliveryCount` whether this attempt counts
 * against a redelivery limit. `error` is the `{ condition, description }` a
 * rejection carried, or null; `deliveryFailed` and `undeliverableHere` are
 * the flags of a modification, null where the peer left them unset (unset
 * is not false: it leaves the node's own policy in charge);
 * `messageAnnotations` are the annotations a modification carried.
 */
export class Outcome {
  constructor() {
    noConstructor("Outcome", "a send, settled() or a link event");
  }

  toString() {
    return this.name;
  }
}

export function outcomeFrom(raw) {
  const o = Object.create(Outcome.prototype);
  o.name = raw.name;
  o.mayBeRedelivered = raw.mayBeRedelivered;
  o.incrementsDeliveryCount = raw.incrementsDeliveryCount;
  o.error =
    raw.error === null ? null : Object.freeze({ condition: raw.error.name, description: raw.error.description });
  o.deliveryFailed = raw.deliveryFailed;
  o.undeliverableHere = raw.undeliverableHere;
  o.messageAnnotations = decodedOrNull(raw.messageAnnotations);
  return Object.freeze(o);
}

const OUTCOME_OPTIONS = ["condition", "description", "deliveryFailed", "undeliverableHere", "messageAnnotations"];

/** A C outcome handle of a terminal state, for a settle: the four names and
 * nothing else. "received" is not an outcome, and a name outside the set is
 * refused rather than defaulted, because defaulting a misspelled
 * "acccepted" to accepted would settle a delivery the caller meant to
 * reject. */
export function buildOutcome(name, options = {}) {
  const o = optionsOf(options, OUTCOME_OPTIONS, "an outcome");
  if (name === "received") {
    throw configuration(
      "received is not an outcome: it is the one non-terminal delivery state and describes how far a partial " +
        "body got, so settling with it would be settling on a progress report",
    );
  }
  if (typeof name !== "string" || !Object.hasOwn(OUTCOMES, name)) {
    throw configuration(
      `${shown(name)} is not a delivery outcome; Part 3 section 3.4 names four: accepted, rejected, released, modified`,
    );
  }
  const condition = optionalText("condition", o.condition);
  const description = optionalText("description", o.description);
  if (o.messageAnnotations != null) {
    encodeMap("messageAnnotations", o.messageAnnotations);
  }
  return configured(native.outcomeNew(OUTCOMES[name]), (h) => {
    if (name === "rejected" && condition !== null) {
      native.outcomeSetError(h, condition, description);
    }
    if (name === "modified") {
      native.outcomeSetDeliveryFailed(h, tristate(o.deliveryFailed));
      native.outcomeSetUndeliverableHere(h, tristate(o.undeliverableHere));
      if (o.messageAnnotations != null) {
        native.outcomeSetMessageAnnotations(h, encodeMap("messageAnnotations", o.messageAnnotations));
      }
    }
  });
}

// ---- snapshots ----

/**
 * The flow-control variables of a session (Part 2 section 2.5.6), frozen.
 * `remoteIncomingWindow` at zero is what a stalled sender is waiting for,
 * however much link credit it holds. Beside the six: `seenRemoteBegin`,
 * `maySend` (one more transfer frame fits the peer's window) and
 * `wireNextIncomingId` (the next-incoming-id a flow may carry, null before
 * the peer's begin).
 */
export class Windows {
  constructor() {
    noConstructor("Windows", "Session.windows()");
  }
}

export function windowsFrom(raw) {
  return Object.freeze(Object.assign(Object.create(Windows.prototype), raw));
}

/**
 * One link's credit, counted in messages, frozen: `deliveryCount` is where
 * the sequence has reached (an RFC 1982 serial number, not a count),
 * `linkCredit` how many more messages may be sent (zero is a stall, not an
 * error), `available` the sender's backlog and `drain` whether the receiver
 * asked the sender to drain; `role` is the link's ("sender", "receiver"),
 * `deliveryLimit` the absolute limit both ends agree on and `maySend`
 * whether one more message may be sent as far as credit goes.
 */
export class Credit {
  constructor() {
    noConstructor("Credit", "Link.credit()");
  }
}

export function creditFrom(raw) {
  const c = Object.create(Credit.prototype);
  c.deliveryCount = raw.deliveryCount;
  c.linkCredit = raw.linkCredit;
  c.available = raw.available;
  c.drain = raw.drain;
  c.role = nameOf(ROLES, raw.role);
  c.deliveryLimit = raw.deliveryLimit;
  c.maySend = raw.maySend;
  return Object.freeze(c);
}

/**
 * What the answering attach reported, frozen: the settle modes actually in
 * force and the termini the peer actually created, worth reading rather
 * than assuming (a broker may narrow rcv-settle-mode from "second" to
 * "first", and a caller that did not look would believe it had a guarantee
 * it does not have). `sourceAddress` and `targetAddress` are the addresses
 * the peer says the termini have, null where it refused to provide one
 * (after which it MUST detach); `remoteSource` and `remoteTarget` are the
 * whole termini; `maxMessageSize` is the peer's limit, null for none.
 */
export class Negotiated {
  constructor() {
    noConstructor("Negotiated", "Link.negotiated()");
  }
}

export function negotiatedFrom(raw) {
  const n = Object.create(Negotiated.prototype);
  const source = raw.remoteSource === null ? null : sourceFrom(raw.remoteSource);
  const target = raw.remoteTarget === null ? null : targetFrom(raw.remoteTarget);
  n.sndSettleMode = nameOf(SENDER_SETTLE_MODES, raw.sndSettleMode);
  n.rcvSettleMode = nameOf(RECEIVER_SETTLE_MODES, raw.rcvSettleMode);
  n.sourceAddress = source === null ? null : source.address;
  n.targetAddress = target === null ? null : target.address;
  n.remoteSource = source;
  n.remoteTarget = target;
  n.maxMessageSize = raw.maxMessageSize;
  n.offeredCapabilities = Object.freeze(raw.offeredCapabilities);
  return Object.freeze(n);
}

// ---- link options ----

export const ATTACH_OPTIONS = [
  "sndSettleMode",
  "rcvSettleMode",
  "maxMessageSize",
  "dynamic",
  "source",
  "target",
  "initialDeliveryCount",
  "offeredCapabilities",
  "desiredCapabilities",
];

/**
 * The C link options of an attach, validated. `role` decides which terminus
 * the address goes in, and that is not a convenience: "the link is always
 * considered to be between the source as described by the sender and the
 * target as described by the receiver", so a sender names a target and a
 * receiver names a source. The terminus of the other end is the library's
 * default unless one is given.
 */
export function linkOptions(name, role, address, options = {}) {
  const o = optionsOf(options, ATTACH_OPTIONS, "attach");
  text("name", name);
  if (typeof role !== "string" || !Object.hasOwn(ROLES, role)) {
    throw configuration(`${shown(role)} is not a role; Part 2 section 2.7.3 names two: sender, receiver`);
  }
  optionalText("address", address);
  if (o.source != null && !(o.source instanceof Source)) {
    throw new TypeError("source is a Source");
  }
  if (o.target != null && !(o.target instanceof Target)) {
    throw new TypeError("target is a Target");
  }
  const sending = role === "sender";
  const own = (sending ? o.target : o.source) ?? null;
  const other = (sending ? o.source : o.target) ?? null;
  if (own !== null && (address != null || o.dynamic)) {
    throw new RangeError("address and dynamic name the terminus of this end, which was given as a terminus too");
  }
  // A dynamic terminus asks the peer to create a node and report its
  // address, so an address given is not the one it will use.
  const node = own ?? (sending ? new Target(o.dynamic ? null : address, { dynamic: o.dynamic }) : new Source(o.dynamic ? null : address, { dynamic: o.dynamic }));
  const snd = o.sndSettleMode == null ? null : senderSettleMode(o.sndSettleMode);
  const rcv = o.rcvSettleMode == null ? null : receiverSettleMode(o.rcvSettleMode);
  const size = optionalInteger("maxMessageSize", o.maxMessageSize, I64);
  const initial = optionalInteger("initialDeliveryCount", o.initialDeliveryCount, U32);
  const offered = strings("offeredCapabilities", o.offeredCapabilities);
  const desired = strings("desiredCapabilities", o.desiredCapabilities);
  const handle = sending
    ? withBuilt(buildTarget, node, (t) => native.linkOptionsSender(name, t))
    : withBuilt(buildSource, node, (s) => native.linkOptionsReceiver(name, s));
  return configured(handle, (h) => {
    if (other !== null) {
      if (sending) {
        withBuilt(buildSource, other, (s) => native.linkOptionsSetSource(h, s));
      } else {
        withBuilt(buildTarget, other, (t) => native.linkOptionsSetTarget(h, t));
      }
    }
    if (snd !== null) {
      native.linkOptionsSetSndSettleMode(h, snd);
    }
    if (rcv !== null) {
      native.linkOptionsSetRcvSettleMode(h, rcv);
    }
    if (size !== null) {
      native.linkOptionsSetMaxMessageSize(h, size);
    }
    if (initial !== null) {
      native.linkOptionsSetInitialDeliveryCount(h, initial);
    }
    for (const capability of offered) {
      native.linkOptionsAddOfferedCapability(h, capability);
    }
    for (const capability of desired) {
      native.linkOptionsAddDesiredCapability(h, capability);
    }
    native.linkOptionsValidate(h);
  });
}

export { AmqpSymbol, Described, Uuid };
