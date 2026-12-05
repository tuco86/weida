// weida-zmq: ZeroMQ (ZMTP 3.1) for JavaScript, with no libzmq, over the
// Node-API addon of libweida_zmq, the C ABI of the Rust `weida-zmq` library
// (docs/libraries/zmq-js.md). The API is the Python package `weida_zmq`'s in
// JavaScript idiom: a Context, eleven socket classes and the ten halves
// `split()` makes, options set by libzmq's own names, a Multipart message
// value, the three ZeroMQ identities, the monitor, the devices, and one
// error class, ZmqError, whose `kind` is the Python class's name.
//
// Every method that waits returns a Promise and takes an optional last
// `{ signal }`; a receive and a blocking send also take `timeoutMs`, whose
// expiry is ZmqError kind "EAGAIN" with `expired` true. Aborting an
// operation drops it: a receive leaves the message queued for the next one,
// a send that has not left is not sent. A dropped object throws kind
// "Closed" without calling C; a socket that was split throws kind
// "ENOTSOCK". Durations are milliseconds, as in libzmq's own option units.
import native, { libraryPath as LIBRARY_PATH } from "./native.js";
import { ZmqError } from "./errors.js";
import { bytes, describe, integer, isBytes, millis, optionsOf, text, withBuilt } from "./shared/convert.js";
import { HANDLE, Handle, adopt, consume, handleOf, init, noConstructor } from "./shared/handle.js";
import { call, op } from "./shared/wait.js";

export { ZmqError };

const C = native.CONSTANTS;
const constant = (name) => C[`WEIDA_ZMQ_${name}`];
const encoder = new TextEncoder();
const decoder = new TextDecoder();
const U64 = 2n ** 64n - 1n;

/** Every constant of weida_zmq.h by name (`WEIDA_ZMQ_EVENT_CONNECTED`, ...),
 * frozen. */
export const CONSTANTS = C;
/** ZMQ_LINGER as a finite budget, in milliseconds, where libzmq's is
 * infinite. */
export const DEFAULT_CLOSE_BUDGET_MS = constant("DEFAULT_CLOSE_BUDGET_MS");
/** ZMQ_MAXMSGSIZE's default, in bytes, where libzmq's is "no limit". */
export const DEFAULT_MAX_MESSAGE_SIZE = constant("DEFAULT_MAX_MESSAGE_SIZE");
/** ZMQ_MAX_SOCKETS's default. */
export const DEFAULT_MAX_SOCKETS = constant("DEFAULT_MAX_SOCKETS");
/** Where a ZAP handler binds its REP socket (27/ZAP). */
export const ZAP_ENDPOINT = native.zapEndpoint();

/** The control words of `proxySteerable`, libzmq's own octets, each one
 * frame to send on the control socket. */
export const CONTROL_PAUSE = encoder.encode(native.steerCommand(constant("STEER_PAUSE")));
export const CONTROL_RESUME = encoder.encode(native.steerCommand(constant("STEER_RESUME")));
export const CONTROL_TERMINATE = encoder.encode(native.steerCommand(constant("STEER_TERMINATE")));
export const CONTROL_STATISTICS = encoder.encode(native.steerCommand(constant("STEER_STATISTICS")));

/** The version of the native library this package opened, which is the
 * package's own (the loader refuses a library of another version). */
export function version() {
  return native.version();
}

/** The absolute path of the native library this package opened: the
 * libweida_full of weida-native-full when that is installed at this
 * package's version (and then the same file `weida` opened), else the
 * libweida_zmq the package carries. */
export function libraryPath() {
  return LIBRARY_PATH;
}

/** The description of a status code, either sign; "unknown error" for one
 * libweida_zmq does not define. */
export function strerror(code) {
  return native.strerror(code);
}

// ---- errors the package finds itself ----

// The library code of each errno name the package raises itself.
const CODES = {
  EAGAIN: constant("EAGAIN"),
  EINVAL: constant("EINVALID_VALUE"),
  EMTHREAD: constant("EMTHREAD"),
  ENOTSOCK: constant("ENOTSOCK"),
};

/** The ZmqError of libzmq's errno `name`, which this package found rather
 * than the library: an option value it cannot take, a split socket. */
function fail(name, message) {
  return native.errorWith(CODES[name], message, name);
}

/** The EAGAIN of the caller's own wait giving up (`timeoutMs`, R4), as
 * opposed to the library's, which ZMQ_SNDTIMEO and ZMQ_RCVTIMEO raise. */
function expired() {
  return native.errorWith(CODES.EAGAIN, "the call's timeout ran out", null);
}

/** What a `Nowait` call answers where it would have to wait: libzmq's
 * EAGAIN under ZMQ_DONTWAIT. */
function wouldBlock(why) {
  return fail("EAGAIN", why);
}

/** `result`, unless it is AGAIN: then the EAGAIN of a call that was told
 * not to wait. */
function now(result, why) {
  if (result === native.AGAIN) {
    throw wouldBlock(why);
  }
  return result;
}

// ---- waiting ----

// setTimeout's longest delay; a longer bound is run as a chain of them.
const MAX_TIMER_MS = 0x7fffffff;

/** Calls `fire` after `ms`; returns the function that cancels it. */
function after(ms, fire) {
  let timer;
  const arm = (left) => {
    timer = setTimeout(() => (left > MAX_TIMER_MS ? arm(left - MAX_TIMER_MS) : fire()), Math.min(left, MAX_TIMER_MS));
  };
  arm(ms);
  return () => clearTimeout(timer);
}

/** Resolves after `ms`, or rejects with `signal.reason` when it aborts. */
function pause(ms, signal) {
  return new Promise((resolve, reject) => {
    const abort = () => {
      clearTimeout(timer);
      reject(signal.reason);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", abort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", abort, { once: true });
  });
}

/**
 * Calls `attempt` until it answers something other than AGAIN. A plain call
 * on a socket answers AGAIN while an op in flight holds the socket (a send
 * that waits for room, a device, `servePair`; docs/c/zmq.md, "Sockets and
 * threads"), and nothing signals its release, so the call is repeated after
 * a pause that grows from 1 to 10 ms, as the Python package does.
 */
async function ready(attempt, signal) {
  signal?.throwIfAborted();
  let delay = 0;
  for (;;) {
    const result = attempt();
    if (result !== native.AGAIN) {
      return result;
    }
    delay = Math.min(Math.max(delay * 2, 1), 10);
    await pause(delay, signal);
  }
}

// The ops in flight that `owner` started (a send, a bind, a device), which a
// split lets finish before it consumes the socket.
const OPS = Symbol("weida-zmq.ops");

/** `op` of an operation whose start may find the socket held (`ready`). */
async function started(owner, start, waitOf, fdOf, signal) {
  const handle = await ready(start, signal);
  if (signal?.aborted) {
    native.drop(handle);
    throw signal.reason;
  }
  const running = op(owner, () => handle, waitOf, fdOf, signal);
  const ops = (owner[OPS] ??= new Set());
  ops.add(running);
  try {
    return await running;
  } finally {
    ops.delete(running);
  }
}

/** Runs `run(signal)` bounded by `timeoutMs` (none for null): past it the
 * signal aborts with the EAGAIN of an expired wait. `signal` aborting ends
 * it as well. */
async function bounded(timeoutMs, signal, run) {
  if (timeoutMs == null) {
    return run(signal);
  }
  const ms = millis("timeoutMs", timeoutMs);
  signal?.throwIfAborted();
  const controller = new AbortController();
  const forward = () => controller.abort(signal.reason);
  signal?.addEventListener("abort", forward, { once: true });
  const cancel = after(ms, () => controller.abort(expired()));
  try {
    return await run(controller.signal);
  } finally {
    cancel();
    signal?.removeEventListener("abort", forward);
  }
}

// ---- messages and what a send reports ----

/** One frame: bytes, never a string. */
function frame(value) {
  if (typeof value === "string") {
    throw new TypeError("a frame is bytes, not a string: encode it first");
  }
  return bytes("a frame", value);
}

/**
 * One ZeroMQ message: one or more frames, sent and received atomically,
 * immutable. `new Multipart(a, b)` or `new Multipart([a, b])`, each frame a
 * Uint8Array (kept, not copied), another ArrayBuffer view or an
 * ArrayBuffer. A message of no frames does not exist in ZMTP (the smallest
 * is one empty frame, the envelope delimiter), so an empty one is kind
 * "EINVAL" here rather than a failure on the wire.
 */
export class Multipart {
  constructor(...frames) {
    let list = frames;
    const [only] = frames;
    if (
      frames.length === 1 &&
      !isBytes(only) &&
      typeof only !== "string" &&
      typeof only?.[Symbol.iterator] === "function"
    ) {
      list = Array.from(only);
    }
    const collected = list.map(frame);
    if (collected.length === 0) {
      throw fail("EINVAL", "a message has at least one frame; the smallest one is a single empty frame");
    }
    this.frames = Object.freeze(collected);
    Object.freeze(this);
  }

  /** The number of frames. */
  get length() {
    return this.frames.length;
  }

  /** The frame at `index` (negative counts from the end), or undefined. */
  at(index) {
    return this.frames.at(index);
  }

  [Symbol.iterator]() {
    return this.frames[Symbol.iterator]();
  }

  /** Whether `other` (a Multipart, or an array of bytes) has the same
   * frames, octet for octet. */
  equals(other) {
    const theirs = other instanceof Multipart ? other.frames : other;
    if (!Array.isArray(theirs) || theirs.length !== this.frames.length) {
      return false;
    }
    return theirs.every((f, i) => isBytes(f) && sameBytes(bytes("a frame", f), this.frames[i]));
  }

  toString() {
    return `Multipart(${this.frames.length} frame(s), bytes: [${this.frames.map((f) => f.length).join(", ")}])`;
  }
}

function sameBytes(a, b) {
  if (a.length !== b.length) {
    return false;
  }
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) {
      return false;
    }
  }
  return true;
}

/** The frames of a message: a Multipart, one frame of bytes, or an
 * iterable of frames. */
function framesOf(message) {
  if (message instanceof Multipart) {
    return message.frames;
  }
  if (isBytes(message)) {
    return [bytes("a message", message)];
  }
  if (typeof message === "string") {
    throw new TypeError("a message is bytes, not a string: encode it first");
  }
  if (typeof message?.[Symbol.iterator] !== "function") {
    throw new TypeError(`a message is a Multipart, bytes or an iterable of bytes, not ${describe(message)}`);
  }
  return new Multipart(message).frames;
}

/** A Multipart of frames the library produced, checked already. */
function received(frames) {
  const message = Object.create(Multipart.prototype);
  message.frames = Object.freeze(frames);
  return Object.freeze(message);
}

/** What a send did on a socket type that drops rather than blocks (REP,
 * ROUTER): `queued`, or `dropped` because the queue was full or the peer
 * gone, which libzmq reports as success. Nothing retries a dropped one. */
export class Sent {
  constructor(queued) {
    this.queued = Boolean(queued);
    Object.freeze(this);
  }

  get dropped() {
    return !this.queued;
  }
}

/** What a publish reached: `delivered` (subscribers whose queue took a
 * copy), `dropped` (matched, queue full: a publisher never blocks) and
 * `unmatched` (peers whose subscriptions did not match). */
export class Published {
  constructor(delivered, dropped, unmatched = 0) {
    this.delivered = delivered;
    this.dropped = dropped;
    this.unmatched = unmatched;
    Object.freeze(this);
  }
}

/** What a `disconnect` threw away, in messages: `outgoing` (queued for
 * the peer, never sent) and `incoming` (received, never read). */
export class Discarded {
  constructor(outgoing, incoming) {
    this.outgoing = outgoing;
    this.incoming = incoming;
    Object.freeze(this);
  }
}

/** The counters of a device, libzmq's eight of `zmq_proxy_steerable`'s
 * STATISTICS (`frontendMessagesIn`, `frontendBytesIn`,
 * `frontendMessagesOut`, `frontendBytesOut` and the four of the backend)
 * and `refused`, frozen. */
export class ProxyStatistics {
  constructor() {
    noConstructor("ProxyStatistics", "a device, or ProxyStatistics.decode(),");
  }

  /** The counters of the reply to CONTROL_STATISTICS, the eight frames a
   * steerable proxy answers with. */
  static decode(message) {
    return statistics(native.proxyStatisticsDecode(framesOf(message)));
  }
}

function statistics(raw) {
  return Object.freeze(Object.assign(Object.create(ProxyStatistics.prototype), raw));
}

// libzmq's name of each event bit, without the `ZMQ_EVENT_` prefix.
const EVENT_NAMES = new Map(
  Object.entries(C)
    .filter(([name]) => name.startsWith("WEIDA_ZMQ_EVENT_"))
    .map(([name, value]) => [value, name.slice("WEIDA_ZMQ_EVENT_".length)]),
);

/** One `ZMQ_EVENT_*`, typed and frozen: `id` (the bit), `endpoint` (as the
 * application named it), `reason` (why it failed, in words, for the events
 * that are failures; empty otherwise), `value` (the retry interval in
 * milliseconds of CONNECT_RETRIED, zero elsewhere) and `name`. */
export class MonitorEvent {
  constructor(id, endpoint, reason, value) {
    this.id = id;
    this.endpoint = endpoint;
    this.reason = reason;
    this.value = value;
    Object.freeze(this);
  }

  /** libzmq's name without the prefix: "CONNECTED", "ACCEPTED", ... */
  get name() {
    return EVENT_NAMES.get(this.id) ?? `EVENT_0x${this.id.toString(16)}`;
  }

  /** An event read back from libzmq's two-frame form, what `servePair`
   * writes. */
  static decode(message) {
    return event(native.monitorEventDecode(framesOf(message)));
  }
}

function event(raw) {
  return new MonitorEvent(raw.id, raw.endpoint, raw.reason, raw.value);
}

// ---- the three identities ----

const INSPECT = Symbol.for("nodejs.util.inspect.custom");
const DENO_INSPECT = Symbol.for("Deno.customInspect");
const REDACTED = "CurveKey(redacted)";

/**
 * A CURVE key: 32 octets, given as bytes or as 40 characters of Z85 (a
 * string or its bytes). One type for both halves of a pair, as libzmq has
 * one option type for the public, secret and server key, so it treats every
 * key as a secret: `toString()`, `toJSON()` and the inspection of Node, Bun
 * and Deno name the type and show no octet (`bytes` and `z85` are the
 * deliberate ways to write a key down), and `equals` compares every octet
 * however early two keys differ.
 */
export class CurveKey {
  #octets;

  constructor(value) {
    if (value instanceof CurveKey) {
      this.#octets = value.#octets;
    } else {
      const given = typeof value === "string" ? encoder.encode(value) : bytes("a CURVE key", value);
      this.#octets = native.curvePublicKeyParse(given);
    }
    Object.freeze(this);
  }

  /** The 32 octets, a copy. */
  get bytes() {
    return this.#octets.slice();
  }

  /** The 40-character Z85 form, which is what a configuration file holds. */
  get z85() {
    return native.curvePublicKeyToZ85(this.#octets);
  }

  /** The public key these octets derive, treating them as a secret key:
   * X25519 derives a public key from a secret one, which is why a CURVE
   * server need not be told its own. */
  publicKey() {
    return new CurveKey(native.curveSecretKeyPublicKey(this.#octets));
  }

  /** Whether `other` is a CurveKey of the same octets. */
  equals(other) {
    if (!(other instanceof CurveKey)) {
      return false;
    }
    const a = this.#octets;
    const b = other.#octets;
    let differ = 0;
    for (let i = 0; i < a.length; i++) {
      differ |= a[i] ^ b[i];
    }
    return differ === 0;
  }

  toString() {
    return REDACTED;
  }

  toJSON() {
    return REDACTED;
  }

  [INSPECT]() {
    return REDACTED;
  }

  [DENO_INSPECT]() {
    return REDACTED;
  }
}

/** A fresh CURVE key pair, `{ publicKey, secretKey }` (`zmq_curve_keypair`),
 * frozen. */
export function curveKeypair() {
  const [publicKey, secretKey] = native.curveKeypair();
  return Object.freeze({ publicKey: new CurveKey(publicKey), secretKey: new CurveKey(secretKey) });
}

const MAX_ROUTING_ID_BYTES = constant("MAX_ROUTING_ID_BYTES");
// What a peer announced, which the library checked already (or generated).
const ANNOUNCED = Symbol("weida-zmq.announced");

/** ZMQ_ROUTING_ID: 1 to 255 octets a socket asserts about itself, the first
 * of them not zero (libzmq generates those itself); never authenticated. */
export class RoutingId {
  #octets;

  constructor(value, announced = undefined) {
    if (value instanceof RoutingId) {
      this.#octets = value.#octets;
    } else if (announced === ANNOUNCED) {
      this.#octets = value;
    } else {
      const octets = bytes("a routing id", value).slice();
      if (octets.length < 1 || octets.length > MAX_ROUTING_ID_BYTES) {
        throw fail("EINVAL", `a routing id is 1 to ${MAX_ROUTING_ID_BYTES} octets, not ${octets.length}`);
      }
      if (octets[0] === 0) {
        throw fail("EINVAL", "a routing id may not start with a zero octet: libzmq generates those itself");
      }
      this.#octets = octets;
    }
    Object.freeze(this);
  }

  /** The octets, as they go on the wire, a copy. */
  get bytes() {
    return this.#octets.slice();
  }

  /** Whether `other` (a RoutingId or bytes) has the same octets. */
  equals(other) {
    if (other instanceof RoutingId) {
      return sameBytes(this.#octets, other.#octets);
    }
    return isBytes(other) && sameBytes(this.#octets, bytes("a routing id", other));
  }

  toString() {
    return `RoutingId(${decoder.decode(this.#octets)})`;
  }
}

/** The user id a ZAP handler returned with a 200: a string the handler
 * chose, proving that that handler said yes and nothing else. */
export class ZapUserId {
  constructor(value) {
    if (typeof value !== "string") {
      throw new TypeError(`a ZAP user id is a string, not ${describe(value)}`);
    }
    this.text = value;
    Object.freeze(this);
  }

  /** Whether `other` (a ZapUserId or a string) is the same text. */
  equals(other) {
    return other instanceof ZapUserId ? other.text === this.text : other === this.text;
  }

  toString() {
    return this.text;
  }
}

/**
 * One of a socket's peers, as a snapshot, frozen: `id`, `connected`,
 * `announced` (the handshake finished), `attempts` (connect attempts, a
 * reconnect loop made visible), `endpoint` (the one this socket dialled, null
 * for a peer that arrived on a bound one), `routingId` (what it announced,
 * a RoutingId or null), `userId` (what a ZAP handler returned, a ZapUserId or
 * null) and `credentials` (`{ uid, gid, pid }` of a local `ipc://` peer, the
 * kernel's statement and never an identity; null elsewhere).
 */
export class Peer {
  constructor() {
    noConstructor("Peer", "a socket's peers()");
  }
}

function peer(raw) {
  const p = Object.create(Peer.prototype);
  p.id = raw.id;
  p.connected = raw.connected;
  p.announced = raw.announced;
  p.attempts = raw.attempts;
  p.endpoint = raw.endpoint;
  p.routingId = raw.identity === null ? null : new RoutingId(raw.identity, ANNOUNCED);
  p.userId = raw.userId === null ? null : new ZapUserId(raw.userId);
  p.credentials = raw.credentials === null ? null : Object.freeze(raw.credentials);
  return Object.freeze(p);
}

// ---- ZAP, read and written by the library ----

/**
 * One ZAP request (27/ZAP) as the library sent it to a handler, read by
 * the library and frozen: `requestId` (bytes, to answer with), `domain`,
 * `address`, `identity` (bytes), `mechanism` ("NULL", "PLAIN" or "CURVE"),
 * `credentials` (the mechanism's frames: PLAIN's username and password,
 * CURVE's long-term public key), `plain` (`{ username, password }` as bytes,
 * or null for another mechanism) and `localPrincipal` (`{ uid, gid, pid }`
 * the kernel attributes to a local `ipc://` peer, or null). A handler may
 * read the frames itself instead, as the Python package's do.
 */
export class ZapRequest {
  constructor() {
    noConstructor("ZapRequest", "ZapRequest.decode()");
  }

  /** The request in the frames a ZAP handler's REP socket received; a
   * message that is not one is kind "ENOCOMPATPROTO". */
  static decode(message) {
    const raw = native.zapRequestDecode(framesOf(message));
    const r = Object.create(ZapRequest.prototype);
    r.requestId = raw.requestId;
    r.domain = raw.domain;
    r.address = raw.address;
    r.identity = raw.identity;
    r.mechanism = raw.mechanism;
    r.credentials = Object.freeze(raw.credentials);
    r.plain = raw.plain === null ? null : Object.freeze(raw.plain);
    r.localPrincipal = raw.localPrincipal === null ? null : Object.freeze(raw.localPrincipal);
    return Object.freeze(r);
  }
}

/**
 * A ZAP handler's answer, written by the library and frozen: `requestId`,
 * `status` (CONSTANTS.WEIDA_ZMQ_ZAP_STATUS_*: 200, 300, 400 or 500),
 * `text`, `userId`, `metadata` (bytes or null) and `frames`, the Multipart
 * the handler sends back on its REP socket.
 */
export class ZapReply {
  constructor() {
    noConstructor("ZapReply", "ZapReply.allowed(), .refused() or .decode()");
  }

  /** A 200 for the request `requestId` names, with the user id the
   * connection is known by (a peer's `userId`) and the ZAP metadata
   * block's bytes, if any. */
  static allowed(requestId, options = {}) {
    const { userId = "", metadata = null } = optionsOf(options, ["userId", "metadata"], "ZapReply.allowed");
    return reply(
      native.zapReplyAllowed(
        bytes("requestId", requestId),
        text("userId", userId),
        metadata === null ? null : bytes("metadata", metadata),
      ),
    );
  }

  /** A refusal of the request `requestId` names: `status` 300 (temporary),
   * 400 (authentication failure) or 500 (internal error), with a text for
   * the logs. */
  static refused(requestId, status, words = "") {
    return reply(native.zapReplyRefused(bytes("requestId", requestId), integer("status", status, 999), text("text", words)));
  }

  /** The reply in a ZAP handler's frames; a message that is not one is kind
   * "ENOCOMPATPROTO". */
  static decode(message) {
    return reply(native.zapReplyDecode(framesOf(message)));
  }

  /** Whether the reply is a 200. */
  get isAllowed() {
    return this.status === constant("ZAP_STATUS_ALLOWED");
  }
}

function reply(raw) {
  const r = Object.create(ZapReply.prototype);
  r.requestId = raw.requestId;
  r.status = raw.status;
  r.text = raw.text;
  r.userId = raw.userId;
  r.metadata = raw.metadata;
  r.frames = received(raw.frames);
  return Object.freeze(r);
}

// ---- the option table ----

const REASONS = new Map([
  [constant("REFUSAL_NO_TRANSPORT"), "no transport"],
  [constant("REFUSAL_DRAFT_ONLY"), "draft only"],
  [constant("REFUSAL_ZAP_INSTEAD"), "deprecated in favour of ZAP"],
  [constant("REFUSAL_RUNTIME_INSTEAD"), "replaced by a weida-runtime construct"],
  [constant("REFUSAL_ABSENT"), "absent"],
]);

/** One row of libzmq's option table and what this library does with it,
 * frozen: `name` (libzmq's, `ZMQ_SNDHWM`), `scope` ("socket" or
 * "context"), `honoured`, `binding` (where an honoured option lives),
 * `reason` (a refused one's tag: "no transport", "draft only", "deprecated
 * in favour of ZAP", "replaced by a weida-runtime construct" or "absent")
 * and `refusal` (the refusal in words, what the error carries). */
export class ZmqOption {
  constructor() {
    noConstructor("ZmqOption", "OPTIONS and option()");
  }
}

function row(index) {
  const r = Object.create(ZmqOption.prototype);
  r.name = native.optionName(index);
  r.scope = native.optionScope(index) === constant("SCOPE_CONTEXT") ? "context" : "socket";
  r.honoured = native.optionHonoured(index) === 1;
  r.binding = r.honoured ? native.optionBinding(index) : null;
  r.reason = r.honoured ? null : REASONS.get(native.optionRefusalKind(index));
  r.refusal = r.honoured ? null : native.optionRefusal(index);
  return Object.freeze(r);
}

/** Every row of the library's option table (98), in its own order: honoured
 * or refused, never silently ignored. */
export const OPTIONS = Object.freeze(Array.from({ length: native.optionCount() }, (_, i) => row(i)));
const BY_NAME = new Map(OPTIONS.map((r) => [r.name, r]));

/** One row by libzmq's name, or null for a name the table does not have,
 * which includes the read-only options, since those are not set in libzmq
 * either. */
export function option(name) {
  return BY_NAME.get(name) ?? null;
}

/** The row of `name`, refusing a name that is unknown, refused or in the
 * other scope, with kind "EINVAL". */
function verdict(name, wanted) {
  if (typeof name !== "string") {
    throw new TypeError(`an option name is a string, not ${describe(name)}`);
  }
  const r = BY_NAME.get(name);
  if (r === undefined) {
    throw fail(
      "EINVAL",
      `${name} is not an option this library records; OPTIONS is the whole table, and libzmq's read-only options are not in it because they are not set`,
    );
  }
  if (!r.honoured) {
    // The library's own answer, which names the option and the reason.
    withBuilt(native.socketOptionsNew, undefined, (h) => native.socketOptionsSet(h, name, 1));
    throw fail("EINVAL", r.refusal ?? name);
  }
  // ZMQ_LINGER is the one honoured row whose scope in libzmq is the socket
  // and whose home here is the context: the close budget spans a context's
  // shutdown, which is what it bounds.
  const scope = r.name === "ZMQ_LINGER" ? "context" : r.scope;
  if (scope !== wanted) {
    throw fail(
      "EINVAL",
      scope === "context"
        ? `${name} is a context option here; set it on ContextOptions and pass that to new Context({ options })`
        : `${name} is a socket option; set it on SocketOptions and pass that to the socket's constructor`,
    );
  }
  return r;
}

function count(name, value) {
  if (typeof value === "bigint" ? value < 0n : !Number.isSafeInteger(value) || value < 0) {
    throw fail("EINVAL", `${name} takes a non-negative whole number`);
  }
  return value;
}

function flag(name, value) {
  if (typeof value !== "boolean") {
    throw fail("EINVAL", `${name} takes true or false`);
  }
  return value ? 1 : 0;
}

/** libzmq's three-valued switch, ZMQ_TCP_KEEPALIVE's: null or -1 leaves it to
 * the operating system, false or 0 is off, true or 1 is on. */
function keepalive(name, value) {
  if (value === null) {
    return -1;
  }
  if (typeof value === "boolean") {
    return value ? 1 : 0;
  }
  if (value === -1 || value === 0 || value === 1) {
    return value;
  }
  throw fail("EINVAL", `${name} takes null or -1, false or 0, true or 1`);
}

/** Milliseconds, null as the row's sentinel `none`. */
function sentinel(none) {
  return (name, value) => {
    if (value === null) {
      return none;
    }
    if (typeof value !== "number" || !Number.isFinite(value) || value < 0 || value > Number.MAX_SAFE_INTEGER) {
      throw fail("EINVAL", `${name} takes a finite, non-negative number of milliseconds, or null`);
    }
    return Math.round(value);
  };
}

/** ZMQ_TCP_KEEPALIVE_IDLE and _INTVL: whole seconds, libzmq's unit for
 * them, null for -1. */
function wholeSeconds(name, value) {
  if (value === null) {
    return -1;
  }
  if (!Number.isSafeInteger(value) || value < 0) {
    throw fail("EINVAL", `${name} takes whole seconds, or null`);
  }
  return value;
}

/** Octets: bytes, the identity type the row is about (CurveKey for the
 * CURVE rows, RoutingId for ZMQ_ROUTING_ID), or a string (a 40-character
 * Z85 key is what a configuration file holds), encoded as UTF-8. */
function octets(name, value) {
  if (value instanceof CurveKey || value instanceof RoutingId) {
    return value.bytes;
  }
  if (typeof value === "string") {
    return encoder.encode(value);
  }
  if (!isBytes(value)) {
    throw fail("EINVAL", `${name} takes bytes`);
  }
  return bytes(name, value);
}

function words(name, value) {
  if (typeof value !== "string") {
    throw fail("EINVAL", `${name} takes a string`);
  }
  return encoder.encode(value);
}

// Each honoured socket row: how its value is converted, and whether the C
// setter takes a number (NUMBERS) or bytes (BYTES). test/unit/options.test.js
// walks every row, so a row the library adds that is missing here fails
// there rather than in a port of a C program.
const NUMBERS = new Map([
  ["ZMQ_SNDHWM", count],
  ["ZMQ_RCVHWM", count],
  ["ZMQ_MAXMSGSIZE", count],
  ["ZMQ_BACKLOG", count],
  ["ZMQ_SNDTIMEO", sentinel(-1)],
  ["ZMQ_RCVTIMEO", sentinel(-1)],
  ["ZMQ_RECONNECT_IVL", sentinel(-1)],
  ["ZMQ_RECONNECT_IVL_MAX", sentinel(0)],
  ["ZMQ_HANDSHAKE_IVL", sentinel(0)],
  ["ZMQ_CONNECT_TIMEOUT", sentinel(0)],
  ["ZMQ_HEARTBEAT_IVL", sentinel(0)],
  ["ZMQ_HEARTBEAT_TIMEOUT", sentinel(0)],
  ["ZMQ_HEARTBEAT_TTL", sentinel(0)],
  ["ZMQ_TCP_KEEPALIVE", keepalive],
  ["ZMQ_TCP_KEEPALIVE_IDLE", wholeSeconds],
  ["ZMQ_TCP_KEEPALIVE_INTVL", wholeSeconds],
  ["ZMQ_TCP_KEEPALIVE_CNT", (name, value) => (value === null ? -1 : count(name, value))],
  ...[
    "ZMQ_IMMEDIATE",
    "ZMQ_ROUTER_MANDATORY",
    "ZMQ_ROUTER_HANDOVER",
    "ZMQ_PROBE_ROUTER",
    "ZMQ_REQ_CORRELATE",
    "ZMQ_REQ_RELAXED",
    "ZMQ_XPUB_VERBOSE",
    "ZMQ_XPUB_VERBOSER",
    "ZMQ_XPUB_MANUAL",
    "ZMQ_PLAIN_SERVER",
    "ZMQ_CURVE_SERVER",
    "ZMQ_ZAP_ENFORCE_DOMAIN",
  ].map((name) => [name, flag]),
]);

const BYTES = new Map([
  ["ZMQ_ROUTING_ID", octets],
  ["ZMQ_IDENTITY", octets],
  ["ZMQ_XPUB_WELCOME_MSG", octets],
  ["ZMQ_CURVE_PUBLICKEY", octets],
  ["ZMQ_CURVE_SECRETKEY", octets],
  ["ZMQ_CURVE_SERVERKEY", octets],
  ["ZMQ_PLAIN_USERNAME", words],
  ["ZMQ_PLAIN_PASSWORD", words],
  ["ZMQ_ZAP_DOMAIN", words],
]);

const SUBSCRIPTIONS = Symbol("weida-zmq.subscriptions");

const SUBSCRIPTION_FORMS = new Map([
  ["commands", constant("SUBSCRIPTION_FORM_COMMANDS")],
  ["legacyMessage", constant("SUBSCRIPTION_FORM_LEGACY_MESSAGE")],
]);

// The library's own options, which libzmq does not have and so have no
// ZMQ_ name: by their field name, each with its C setter and conversion.
const OWN = new Map([
  ["maxMessageFrames", [native.socketOptionsSetMaxMessageFrames, count]],
  ["maxSubscriptions", [native.socketOptionsSetMaxSubscriptions, count]],
  ["maxSubscriptionBytes", [native.socketOptionsSetMaxSubscriptionBytes, count]],
  ["maxPeers", [native.socketOptionsSetMaxPeers, count]],
  ["maxResolvedAddresses", [native.socketOptionsSetMaxResolvedAddresses, count]],
  ["outgoingMaxBytes", [native.socketOptionsSetOutgoingMaxBytes, count]],
  ["incomingMaxBytes", [native.socketOptionsSetIncomingMaxBytes, count]],
  ["routerBindIdentityToUser", [native.socketOptionsSetRouterBindIdentityToUser, (name, v) => flag(name, v) === 1]],
  [
    "subscriptionForm",
    [
      native.socketOptionsSetSubscriptionForm,
      (name, value) => {
        if (!SUBSCRIPTION_FORMS.has(value)) {
          throw fail("EINVAL", `${name} is "commands" or "legacyMessage", not ${describe(value)}`);
        }
        return SUBSCRIPTION_FORMS.get(value);
      },
    ],
  ],
]);

/**
 * What a socket is configured with, set by libzmq's option names in
 * libzmq's units (milliseconds; whole seconds for ZMQ_TCP_KEEPALIVE_IDLE
 * and _INTVL), null for libzmq's sentinels (-1 "wait forever", 0 "no
 * limit"), and the ceilings libzmq does not have by their own names
 * (`maxMessageFrames`, `maxSubscriptions`, `maxSubscriptionBytes`,
 * `maxPeers`, `maxResolvedAddresses`, `outgoingMaxBytes`,
 * `incomingMaxBytes`, `subscriptionForm`, `routerBindIdentityToUser`).
 * Honoured or refused **at the `set` call**, with kind "EINVAL": an option
 * this library does not implement (with the table's reason), a context
 * option, a name libzmq does not have, a value the row cannot take. The
 * object may be changed after a socket was made from it and used for
 * another one: a socket takes a copy.
 */
export class SocketOptions {
  constructor() {
    Object.defineProperty(this, HANDLE, { value: native.socketOptionsNew() });
    this[SUBSCRIPTIONS] = [];
  }

  /** Sets one option by libzmq's name, or one of the library's own by its
   * field name. */
  set(name, value) {
    if (OWN.has(name)) {
      const [setter, convert] = OWN.get(name);
      setter(this[HANDLE], convert(name, value));
      return;
    }
    verdict(name, "socket");
    if (name === "ZMQ_SUBSCRIBE" || name === "ZMQ_UNSUBSCRIBE") {
      this[SUBSCRIPTIONS].push(
        Object.freeze({ prefix: octets(name, value).slice(), subscribe: name === "ZMQ_SUBSCRIBE" }),
      );
    } else if (NUMBERS.has(name)) {
      native.socketOptionsSet(this[HANDLE], name, NUMBERS.get(name)(name, value));
    } else if (BYTES.has(name)) {
      native.socketOptionsSetBytes(this[HANDLE], name, BYTES.get(name)(name, value));
    } else {
      throw fail(
        "EINVAL",
        `${name} is honoured by this library but not through SocketOptions.set; option(${JSON.stringify(name)}).binding names where it lives`,
      );
    }
  }

  /** ZMQ_SUBSCRIBE and ZMQ_UNSUBSCRIBE in the order set, frozen `{ prefix,
   * subscribe }`: applied when a socket is made, and refused there for a
   * socket type that has no subscriptions, as libzmq refuses them. */
  get subscriptions() {
    return Object.freeze([...this[SUBSCRIPTIONS]]);
  }
}

/**
 * What a context is configured with, by libzmq's option names: ZMQ_MAX_SOCKETS,
 * a context option in libzmq too, and ZMQ_LINGER, which libzmq puts on the
 * socket and this library implements as the context's **finite** close
 * budget, in milliseconds (null, libzmq's "wait forever", is refused).
 */
export class ContextOptions {
  constructor() {
    this.maxSockets = null;
    this.closeBudgetMs = null;
  }

  /** Sets one option by libzmq's name, refusing here rather than later. */
  set(name, value) {
    verdict(name, "context");
    if (name === "ZMQ_MAX_SOCKETS") {
      this.maxSockets = count(name, value);
    } else if (name === "ZMQ_LINGER") {
      if (value === null) {
        throw fail(
          "EINVAL",
          "ZMQ_LINGER is finite here: libzmq's -1 (wait forever) is the default this library deliberately changed, so null is not a value it takes",
        );
      }
      this.closeBudgetMs = sentinel(0)(name, value);
    } else {
      throw fail(
        "EINVAL",
        `${name} is honoured by this library but not through ContextOptions.set; option(${JSON.stringify(name)}).binding names where it lives`,
      );
    }
  }
}

// ---- the context ----

const CONTEXT_OPTIONS = ["options", "maxSockets", "workerThreads", "closeBudgetMs"];

/** The settings of a context's C configuration, `[value, setter]` each,
 * converted and checked; empty for the defaults. The option object comes
 * first, the named options over it (the one written at the call site
 * wins). */
function configOf(o) {
  if (o.options != null && !(o.options instanceof ContextOptions)) {
    throw new TypeError("options is a ContextOptions");
  }
  const maxSockets = o.maxSockets ?? o.options?.maxSockets ?? null;
  const closeBudgetMs = o.closeBudgetMs ?? o.options?.closeBudgetMs ?? null;
  const workerThreads = o.workerThreads ?? null;
  return [
    [maxSockets, native.contextConfigSetMaxSockets, (v) => integer("maxSockets", v, U64)],
    [workerThreads, native.contextConfigSetWorkerThreads, (v) => integer("workerThreads", v, U64)],
    [closeBudgetMs, native.contextConfigSetCloseBudgetMs, (v) => millis("closeBudgetMs", v)],
  ]
    .filter(([value]) => value !== null)
    .map(([value, setter, convert]) => [convert(value), setter]);
}

function owned(values) {
  if (values.length === 0) {
    return native.contextOwned(null);
  }
  return withBuilt(
    () => native.contextConfigNew(),
    undefined,
    (config) => {
      for (const [value, setter] of values) {
        setter(config, value);
      }
      return native.contextOwned(config);
    },
  );
}

/**
 * A context that owns its reactor: the `inproc://` namespace, the socket
 * ceiling (`maxSockets`, ZMQ_MAX_SOCKETS) and the threads every socket made
 * on it runs on (`workerThreads`, in place of ZMQ_IO_THREADS). No JavaScript
 * event loop drives it. `closeBudgetMs` is ZMQ_LINGER, **finite by default**
 * (DEFAULT_CLOSE_BUDGET_MS) where libzmq's is infinite. Every value is
 * refused where it is given: `maxSockets: 0` is kind "EINVAL", not a context
 * that holds none. The reactor shuts down in the background once the
 * context and every socket, monitor and operation made from it are gone, so
 * dropping the context first is fine.
 */
export class Context extends Handle {
  constructor(options = {}) {
    super();
    init(this, owned(configOf(optionsOf(options, CONTEXT_OPTIONS, "Context"))));
  }

  /** The same as the constructor, named for a reader who wants to see
   * which of the three constructors is in use. */
  static owned(options = {}) {
    return new Context(options);
  }

  /** Always throws kind "EMTHREAD": a context on the ambient reactor of a
   * Rust host, which a JavaScript process does not have. */
  static current() {
    throw fail(
      "EMTHREAD",
      "there is no ambient reactor in a JavaScript process; a Context owns its own (use new Context() or Context.sharing(other))",
    );
  }

  /** A second context with its own `inproc://` namespace and its own socket
   * ceiling, isolating two subsystems from each other's `inproc://` names.
   * It runs on a reactor of its own with `other`'s worker threads: the C
   * ABI has no constructor that shares a reactor. */
  static sharing(other, options = {}) {
    if (!(other instanceof Context)) {
      throw new TypeError("sharing takes the Context to isolate from");
    }
    const o = optionsOf(options, ["options", "maxSockets", "closeBudgetMs"], "Context.sharing");
    return new Context({ ...o, workerThreads: other.workerThreads });
  }

  /** ZMQ_MAX_SOCKETS: how many sockets this context may hold at once. */
  get maxSockets() {
    return native.contextMaxSockets(this[HANDLE]);
  }

  /** The reactor's worker threads, which replace ZMQ_IO_THREADS. */
  get workerThreads() {
    return native.contextWorkerThreads(this[HANDLE]);
  }

  /** ZMQ_LINGER as a finite budget, in milliseconds. */
  get closeBudgetMs() {
    return native.contextCloseBudgetMs(this[HANDLE]);
  }

  /** Sockets currently open on this context. */
  get socketCount() {
    return native.contextSocketCount(this[HANDLE]);
  }

  /** Whether `shutdown` has begun. */
  get terminated() {
    return native.contextIsTerminated(this[HANDLE]);
  }

  /**
   * `zmq_ctx_term`, with a bound: admits no further socket (kind "ETERM"),
   * then waits at most `closeBudgetMs` for the open ones to be closed, and
   * resolves with how many were still open: a number to log or retry
   * against, not an error. May be called again, to count again, and the
   * context stays readable: the shutdown runs on a clone of the handle,
   * which the C call consumes.
   */
  async shutdown(options = {}) {
    const { signal } = optionsOf(options, ["signal"], "shutdown");
    signal?.throwIfAborted();
    const clone = native.contextClone(this[HANDLE]);
    return op(
      this,
      () => native.contextShutdown(clone),
      native.contextShutdownOpWait,
      native.contextShutdownOpFd,
      signal,
    );
  }
}

// ---- sockets ----

const FN = Symbol("weida-zmq.functions");
const SHAPE = Symbol("weida-zmq.shape");
const RETIRED = Symbol("weida-zmq.retired");

// The C functions a type may have, by the suffix of their JS names.
const SUFFIXES = [
  "New",
  "Bind",
  "BindOpFd",
  "BindOpWait",
  "Connect",
  "Unbind",
  "Disconnect",
  "LastEndpoint",
  "PeerCount",
  "Connections",
  "SocketType",
  "Monitor",
  "Close",
  "Fd",
  "Recv",
  "RecvForwarded",
  "Send",
  "SendOpFd",
  "SendOpWait",
  "TrySend",
  "Publish",
  "SubscriberCount",
  "AnybodyWants",
  "Subscribe",
  "Unsubscribe",
  "Subscriptions",
  "Peers",
  "Split",
  "AsDevice",
  "AwaitingReply",
  "OwesReply",
  "HasPeer",
  "Refuse",
];

/** The addon's functions of the type `stem` (`req_socket`), by method:
 * `{ recv: native.reqSocketRecv, ... }`. */
function functions(stem) {
  const prefix = stem.replace(/_([a-z])/g, (_, c) => c.toUpperCase());
  const table = {};
  for (const suffix of SUFFIXES) {
    const f = native[prefix + suffix];
    if (typeof f === "function") {
      table[suffix[0].toLowerCase() + suffix.slice(1)] = f;
    }
  }
  return Object.freeze(table);
}

/** The handle of a socket or half, refusing one that was split. */
function live(port) {
  const why = port[RETIRED];
  if (why !== undefined) {
    throw fail("ENOTSOCK", why);
  }
  return port[HANDLE];
}

/** What a socket and a half have in common: their C functions, by the
 * shape tables below. */
class Port extends Handle {}

const RECV_OPTIONS = ["timeoutMs", "signal"];

/** A receive and the iteration over receives. */
const Receives = {
  /**
   * Receives the next message, whole, as a Multipart. Bounded by
   * ZMQ_RCVTIMEO, or by `timeoutMs` when one is given; either way the expiry
   * is kind "EAGAIN" (`expired` true for `timeoutMs`). Aborting it leaves
   * the socket usable and the message unread.
   */
  async recv(options = {}) {
    const { timeoutMs, signal } = optionsOf(options, RECV_OPTIONS, "recv");
    const h = live(this);
    const fn = this[FN];
    const frames = await bounded(timeoutMs, signal, (s) =>
      call(
        this,
        () => fn.recv(h),
        () => fn.fd(h),
        s,
      ),
    );
    return received(frames);
  },

  /** ZMQ_DONTWAIT: the message if one is queued, kind "EAGAIN" if not. */
  recvNowait() {
    return received(now(this[FN].recv(live(this)), "no message is queued"));
  },

  /** The messages as they arrive, until the socket is closed or split
   * (ENOTSOCK ends the iteration); leaving the loop early leaves the socket
   * usable. */
  async *[Symbol.asyncIterator]() {
    for (;;) {
      let message;
      try {
        message = await this.recv();
      } catch (error) {
        if (error instanceof ZmqError && error.kind === "ENOTSOCK") {
          return;
        }
        throw error;
      }
      yield message;
    }
  },
};

/** The send of a type that blocks rather than discards: REQ, DEALER, PUSH,
 * PAIR and the sending halves of DEALER and PAIR. */
const Transmits = {
  /**
   * Sends a message: a Multipart, one frame of bytes, or an iterable of
   * frames; all frames or none. This socket type waits rather than
   * discarding, bounded by ZMQ_SNDTIMEO or by `timeoutMs`; the expiry is
   * kind "EAGAIN" and the message is not sent. Aborting a send that has not
   * left withdraws it.
   */
  async send(message, options = {}) {
    const { timeoutMs, signal } = optionsOf(options, RECV_OPTIONS, "send");
    const h = live(this);
    const fn = this[FN];
    const frames = framesOf(message);
    await bounded(timeoutMs, signal, (s) =>
      started(this, () => fn.send(h, frames), fn.sendOpWait, fn.sendOpFd, s),
    );
  },

  /** ZMQ_DONTWAIT: queues the message or throws kind "EAGAIN". */
  sendNowait(message) {
    now(this[FN].trySend(live(this), framesOf(message)), "another call holds the socket");
  },
};

/** The send of a type whose mute action is to drop, and say so: REP,
 * ROUTER and ROUTER's sending half. */
const Reports = {
  /** Sends a message and resolves with a Sent saying what became of it: a
   * full queue, a peer that is gone or an unknown routing id is `dropped`,
   * where libzmq reports success. With ZMQ_ROUTER_MANDATORY an unroutable
   * message is kind "EHOSTUNREACH" instead. */
  async send(message, options = {}) {
    const { signal } = optionsOf(options, ["signal"], "send");
    const h = live(this);
    const fn = this[FN];
    const frames = framesOf(message);
    return new Sent(await started(this, () => fn.send(h, frames), fn.sendOpWait, fn.sendOpFd, signal));
  },
};

/** ZMQ_DONTWAIT's form of a reporting send (ROUTER, not REP: a reply is
 * delivered to the peer that asked or discarded because it is gone, so it
 * never waits for room). */
const ReportsNow = {
  /** The same report, without waiting for the socket. */
  sendNowait(message) {
    return new Sent(now(this[FN].trySend(live(this), framesOf(message)), "another call holds the socket"));
  },
};

/** The send of a publisher: PUB, XPUB, XSUB (its upstream messages) and their
 * sending halves. */
const Publishes = {
  /** Publishes a message to every subscriber whose subscription matches its
   * first frame. A publisher never blocks: the answer is a Published,
   * the only place those numbers exist. */
  async send(message, options = {}) {
    const { signal } = optionsOf(options, ["signal"], "send");
    const h = live(this);
    const publish = this[FN][this[SHAPE].publishesAs];
    const frames = framesOf(message);
    const raw = await ready(() => publish(h, frames), signal);
    return new Published(raw.delivered, raw.dropped, raw.unmatched);
  },

  /** The same without waiting for the socket, which a send of another
   * caller may hold (kind "EAGAIN" then). */
  sendNowait(message) {
    const raw = now(this[FN][this[SHAPE].publishesAs](live(this), framesOf(message)), "another call holds the socket");
    return new Published(raw.delivered, raw.dropped, raw.unmatched);
  },
};

/** SUB, XSUB, XPUB and the halves that hold their subscriptions. */
const Subscribes = {
  /** Subscribes to a prefix (bytes); an empty one matches everything.
   * Subscriptions are additive and **not** idempotent (29/PUBSUB): two
   * subscriptions to one prefix need two cancellations. */
  async subscribe(prefix, options = {}) {
    const { signal } = optionsOf(options, ["signal"], "subscribe");
    const h = live(this);
    const p = bytes("prefix", prefix);
    await ready(() => this[FN].subscribe(h, p), signal);
  },

  /** Cancels one subscription to a prefix. */
  async unsubscribe(prefix, options = {}) {
    const { signal } = optionsOf(options, ["signal"], "unsubscribe");
    const h = live(this);
    const p = bytes("prefix", prefix);
    await ready(() => this[FN].unsubscribe(h, p), signal);
  },
};

const SPLIT =
  "this socket was split into a sending and a receiving half; use the halves split() returned";

/** DEALER, ROUTER, PAIR, XPUB and XSUB, whose two directions are
 * independent. */
const Splits = {
  /**
   * Splits the socket into its sending and its receiving half, `[send,
   * recv]`, frozen, usable **at the same time**: a receive parked on one
   * does not hold up the other. The connections stay while either half
   * lives. The object is retired by the call: every later method on it
   * throws kind "ENOTSOCK" naming the split, and a receive parked on it
   * ends with kind "Closed". An op in flight on the socket (a send waiting
   * for room, a device) runs to its end first; the library's split waits
   * for one too, off the JavaScript thread.
   */
  async split() {
    const h = live(this);
    const [First, Second] = this[SHAPE].halves;
    this[RETIRED] = SPLIT;
    await Promise.allSettled([...(this[OPS] ?? [])]);
    consume(this);
    const [first, second] = await this[FN].split(h);
    return Object.freeze([adopt(First, first), adopt(Second, second)]);
  },
};

/** A publisher's view of its subscribers: PUB, XPUB and XPUB's publishing
 * half. */
const Subscribers = {
  /** How many subscribers are connected. */
  async subscriberCount(options = {}) {
    const { signal } = optionsOf(options, ["signal"], "subscriberCount");
    const h = live(this);
    return ready(() => this[FN].subscriberCount(h), signal);
  },

  /** Whether any subscriber's subscriptions match `topic` (bytes), so a
   * publisher can skip building a message nobody takes. */
  async anybodyWants(topic, options = {}) {
    const { signal } = optionsOf(options, ["signal"], "anybodyWants");
    const h = live(this);
    const t = bytes("topic", topic);
    return ready(() => this[FN].anybodyWants(h, t), signal);
  },
};

/** SUB, XSUB and XSUB's sending half: the prefixes subscribed. */
const Subscriptions = {
  /** The prefixes this socket subscribes to, a frozen array of bytes. */
  async subscriptions(options = {}) {
    const { signal } = optionsOf(options, ["signal"], "subscriptions");
    const h = live(this);
    return Object.freeze(await ready(() => this[FN].subscriptions(h), signal));
  },
};

/** ROUTER and its halves: the routing table. */
const RoutingKeys = {
  /** The routing keys of the peers, frozen `{ key, generated }`: `key` the
   * bytes a message's first frame names the peer by, `generated` when the
   * socket made it up because the peer announced no ZMQ_ROUTING_ID. */
  async routingKeys(options = {}) {
    const { signal } = optionsOf(options, ["signal"], "routingKeys");
    const h = live(this);
    const keys = await ready(() => this[FN].peers(h), signal);
    return Object.freeze(keys.map((k) => Object.freeze(k)));
  },
};

/** XPUB and its receiving half, as a forwarding device uses them. */
const Forwards = {
  /** The receive a forwarding device uses: a subscription as it is to be
   * forwarded upstream. */
  async recvForwarded(options = {}) {
    const { timeoutMs, signal } = optionsOf(options, RECV_OPTIONS, "recvForwarded");
    const h = live(this);
    const fn = this[FN];
    const frames = await bounded(timeoutMs, signal, (s) =>
      call(
        this,
        () => fn.recvForwarded(h),
        () => fn.fd(h),
        s,
      ),
    );
    return received(frames);
  },

  /** Refuses the subscription received last (ZMQ_XPUB_MANUAL), with
   * `reason`. */
  async refuse(reason, options = {}) {
    const { signal } = optionsOf(options, ["signal"], "refuse");
    const h = live(this);
    const why = text("reason", reason);
    await ready(() => this[FN].refuse(h, why), signal);
  },
};

/** A flag of the socket's state: PAIR's peer, REQ's and REP's step. */
function flagMethod(fnName, method) {
  return {
    async [method](options = {}) {
      const { signal } = optionsOf(options, ["signal"], method);
      const h = live(this);
      return ready(() => this[FN][fnName](h), signal);
    },
  };
}

/** Installs the methods of `group` on `Class`. */
function install(Class, group) {
  Object.defineProperties(Class.prototype, Object.getOwnPropertyDescriptors(group));
}

const GROUPS = {
  recv: Receives,
  transmit: Transmits,
  report: Reports,
  reportNow: ReportsNow,
  publish: Publishes,
  subscribe: Subscribes,
  split: Splits,
};

/** Gives `Class` the C functions of `stem` and the methods of its flags,
 * and those of the extras its C functions offer. */
function shape(Class, { stem, kind = null, flags, halves = null, device = false, publishesAs = "publish" }) {
  const fn = functions(stem);
  Object.defineProperty(Class.prototype, FN, { value: fn });
  Object.defineProperty(Class.prototype, SHAPE, {
    value: Object.freeze({ kind, flags, halves, device, publishesAs }),
  });
  for (const flag of flags) {
    install(Class, GROUPS[flag]);
  }
  if (fn.subscriberCount) {
    install(Class, Subscribers);
  }
  if (fn.subscriptions) {
    install(Class, Subscriptions);
  }
  if (fn.peers) {
    install(Class, RoutingKeys);
  }
  if (fn.recvForwarded) {
    install(Class, Forwards);
  }
  if (fn.hasPeer) {
    install(Class, flagMethod("hasPeer", "hasPeer"));
  }
  if (fn.awaitingReply) {
    install(Class, flagMethod("awaitingReply", "awaitingReply"));
  }
  if (fn.owesReply) {
    install(Class, flagMethod("owesReply", "owesReply"));
  }
}

/** A half of a split socket: one direction of its connections, with no
 * endpoint surface; made by `split()`. */
class Half extends Port {
  constructor() {
    super();
    noConstructor(new.target.name, "a socket's split()");
  }
}

/** The sending half of a split DealerSocket. */
export class DealerSend extends Half {}
/** The receiving half of a split DealerSocket. */
export class DealerRecv extends Half {}
/** The sending half of a split RouterSocket: the first frame is the routing
 * id. */
export class RouterSend extends Half {}
/** The receiving half of a split RouterSocket: every message carries the
 * peer's routing id. */
export class RouterRecv extends Half {}
/** The sending half of a split PairSocket. */
export class PairSend extends Half {}
/** The receiving half of a split PairSocket. */
export class PairRecv extends Half {}
/** The publishing half of a split XPubSocket. */
export class XPubPublish extends Half {}
/** The receiving half of a split XPubSocket: subscriptions arrive here, and
 * `subscribe` and `unsubscribe` act on the subscriber that spoke last. */
export class XPubRecv extends Half {}
/** The sending half of a split XSubSocket: subscriptions and upstream
 * messages. */
export class XSubSend extends Half {}
/** The receiving half of a split XSubSocket. */
export class XSubRecv extends Half {}

shape(DealerSend, { stem: "dealer_send", flags: ["transmit"] });
shape(DealerRecv, { stem: "dealer_recv", flags: ["recv"] });
shape(RouterSend, { stem: "router_send", flags: ["report", "reportNow"] });
shape(RouterRecv, { stem: "router_recv", flags: ["recv"] });
shape(PairSend, { stem: "pair_send", flags: ["transmit"] });
shape(PairRecv, { stem: "pair_recv", flags: ["recv"] });
shape(XPubPublish, { stem: "xpub_publish", flags: ["publish"] });
shape(XPubRecv, { stem: "xpub_recv", flags: ["recv", "subscribe"] });
shape(XSubSend, { stem: "xsub_send", flags: ["publish", "subscribe"], publishesAs: "send" });
shape(XSubRecv, { stem: "xsub_recv", flags: ["recv"] });

const SUBSCRIBE_REFUSED = (name) =>
  `ZMQ_SUBSCRIBE and ZMQ_UNSUBSCRIBE belong to a subscribing socket; ${name} has no subscriptions, and libzmq refuses them here too`;

/**
 * A socket of one of the eleven types, with the endpoint surface every
 * socket has. `new ReqSocket(context, options?)` opens it on `context`,
 * against its ZMQ_MAX_SOCKETS ceiling; every option is honoured or refused
 * here, where the socket is made.
 */
class Socket extends Port {
  constructor(context, options = null) {
    super();
    if (!(context instanceof Context)) {
      throw new TypeError("a socket is made on a Context");
    }
    if (options !== null && options !== undefined && !(options instanceof SocketOptions)) {
      throw new TypeError("options is a SocketOptions");
    }
    const fn = this[FN];
    init(this, fn.new(handleOf(context, Context), options?.[HANDLE] ?? null));
    const wanted = options?.[SUBSCRIPTIONS] ?? [];
    if (wanted.length > 0) {
      try {
        if (!this[SHAPE].flags.includes("subscribe")) {
          throw fail("EINVAL", SUBSCRIBE_REFUSED(new.target.name));
        }
        for (const { prefix, subscribe } of wanted) {
          now((subscribe ? fn.subscribe : fn.unsubscribe)(this[HANDLE], prefix), "the socket is held");
        }
      } catch (error) {
        this.drop();
        throw error;
      }
    }
  }

  /** The socket type it announces in its ZMTP READY: "REQ", "PUB", ... */
  get socketType() {
    return this[SHAPE].kind;
  }

  /** Binds an endpoint and resolves with the one actually bound:
   * `tcp://127.0.0.1:0` comes back with the port the kernel chose
   * (ZMQ_LAST_ENDPOINT). */
  async bind(endpoint, options = {}) {
    const { signal } = optionsOf(options, ["signal"], "bind");
    const h = live(this);
    const fn = this[FN];
    const where = text("endpoint", endpoint);
    return started(this, () => fn.bind(h, where), fn.bindOpWait, fn.bindOpFd, signal);
  }

  /** Connects an endpoint; resolves as soon as the peer exists, like
   * `zmq_connect`: the queue is there and the dialling happens behind it. */
  async connect(endpoint, options = {}) {
    const { signal } = optionsOf(options, ["signal"], "connect");
    const h = live(this);
    const where = text("endpoint", endpoint);
    await ready(() => this[FN].connect(h, where), signal);
  }

  /** Stops accepting on an endpoint; peers already accepted there keep
   * their connections. */
  async unbind(endpoint, options = {}) {
    const { signal } = optionsOf(options, ["signal"], "unbind");
    const h = live(this);
    const where = text("endpoint", endpoint);
    await ready(() => this[FN].unbind(h, where), signal);
  }

  /** Disconnects an endpoint and resolves with what its queues held. */
  async disconnect(endpoint, options = {}) {
    const { signal } = optionsOf(options, ["signal"], "disconnect");
    const h = live(this);
    const where = text("endpoint", endpoint);
    const raw = await ready(() => this[FN].disconnect(h, where), signal);
    return new Discarded(raw.outgoing, raw.incoming);
  }

  /** ZMQ_LAST_ENDPOINT: the last endpoint bound or connected, or null when
   * there has been neither. */
  async lastEndpoint(options = {}) {
    const { signal } = optionsOf(options, ["signal"], "lastEndpoint");
    const h = live(this);
    return ready(() => this[FN].lastEndpoint(h), signal);
  }

  /** Peers this socket may send to right now. */
  async peerCount(options = {}) {
    const { signal } = optionsOf(options, ["signal"], "peerCount");
    const h = live(this);
    return ready(() => this[FN].peerCount(h), signal);
  }

  /** Every connection this socket has, connected or not, as a frozen
   * array of Peer snapshots. */
  async peers(options = {}) {
    const { signal } = optionsOf(options, ["signal"], "peers");
    const h = live(this);
    const raw = await ready(() => this[FN].connections(h), signal);
    return Object.freeze(raw.map(peer));
  }

  /** `zmq_socket_monitor`: this socket's connection lifecycle as a Monitor
   * of typed events, replacing any monitor installed before. `events` is
   * libzmq's bit mask of ZMQ_EVENT_* (CONSTANTS.WEIDA_ZMQ_EVENT_*), every
   * event by default. */
  async monitor(events = null, options = {}) {
    const { signal } = optionsOf(options, ["signal"], "monitor");
    const mask = events === null ? constant("EVENTS_ALL") : integer("events", events, 0xffff);
    const h = live(this);
    return adopt(Monitor, await ready(() => this[FN].monitor(h, mask), signal));
  }

  /** `zmq_close`: stops accepting and dialling, destroys every queue, and
   * ends a receive parked on the socket with kind "ENOTSOCK". The socket's
   * slot under ZMQ_MAX_SOCKETS is returned when the object is dropped (or
   * collected). */
  async close(options = {}) {
    const { signal } = optionsOf(options, ["signal"], "close");
    const h = live(this);
    await ready(() => this[FN].close(h), signal);
  }
}

/** A REQ socket: one request out, one reply in, in that order (kind "EFSM"
 * otherwise, unless ZMQ_REQ_RELAXED lifts it). */
export class ReqSocket extends Socket {}
/** A REP socket: one request in, one reply out, with the envelope kept
 * between them. */
export class RepSocket extends Socket {}
/** A DEALER socket: request-reply without the lockstep, round-robin out
 * and fair-queued in. */
export class DealerSocket extends Socket {}
/** A ROUTER socket: every message carries the peer's routing id as its
 * first frame. */
export class RouterSocket extends Socket {}
/** A PUB socket: publisher-side prefix matching, and a drop rather than a
 * block at the high-water mark. */
export class PubSocket extends Socket {}
/** A SUB socket: nothing arrives until something is subscribed to. */
export class SubSocket extends Socket {}
/** An XPUB socket: PUB, with its subscribers' subscriptions delivered to
 * the application. */
export class XPubSocket extends Socket {}
/** An XSUB socket: SUB, with subscriptions sent upstream as messages. */
export class XSubSocket extends Socket {}
/** A PUSH socket: round-robin over the workers with room, blocking rather
 * than discarding. */
export class PushSocket extends Socket {}
/** A PULL socket: the fair-queued sink of a pipeline. */
export class PullSocket extends Socket {}
/** A PAIR socket: exactly one peer, no reconnection, no routing. */
export class PairSocket extends Socket {}

shape(ReqSocket, { stem: "req_socket", kind: "REQ", flags: ["transmit", "recv"] });
shape(RepSocket, { stem: "rep_socket", kind: "REP", flags: ["report", "recv"] });
shape(DealerSocket, {
  stem: "dealer_socket",
  kind: "DEALER",
  flags: ["transmit", "recv", "split"],
  halves: [DealerSend, DealerRecv],
  device: true,
});
shape(RouterSocket, {
  stem: "router_socket",
  kind: "ROUTER",
  flags: ["report", "reportNow", "recv", "split"],
  halves: [RouterSend, RouterRecv],
  device: true,
});
shape(PubSocket, { stem: "pub_socket", kind: "PUB", flags: ["publish"], device: true });
shape(SubSocket, { stem: "sub_socket", kind: "SUB", flags: ["recv", "subscribe"], device: true });
shape(XPubSocket, {
  stem: "xpub_socket",
  kind: "XPUB",
  flags: ["publish", "recv", "subscribe", "split"],
  halves: [XPubPublish, XPubRecv],
  device: true,
});
shape(XSubSocket, {
  stem: "xsub_socket",
  kind: "XSUB",
  flags: ["publish", "recv", "subscribe", "split"],
  halves: [XSubSend, XSubRecv],
  device: true,
  publishesAs: "send",
});
shape(PushSocket, { stem: "push_socket", kind: "PUSH", flags: ["transmit"], device: true });
shape(PullSocket, { stem: "pull_socket", kind: "PULL", flags: ["recv"], device: true });
shape(PairSocket, {
  stem: "pair_socket",
  kind: "PAIR",
  flags: ["transmit", "recv", "split"],
  halves: [PairSend, PairRecv],
  device: true,
});

// ---- the monitor ----

/**
 * A socket's connection lifecycle as typed events (`socket.monitor()`).
 * `for await (const event of monitor)` and `recv()` hand out MonitorEvents
 * until the monitored socket is gone, which ends the stream (`recv()`
 * resolves with null) rather than failing. A monitor that was not read fast
 * enough holds CONSTANTS.WEIDA_ZMQ_MONITOR_CAPACITY events and drops the
 * oldest: the receive that finds that throws kind "EAGAIN", and the stream
 * continues.
 */
export class Monitor extends Handle {
  constructor() {
    super();
    noConstructor("Monitor", "a socket's monitor()");
  }

  /** The next event, or null once the monitored socket is gone. */
  async recv(options = {}) {
    const { signal } = optionsOf(options, ["signal"], "recv");
    const h = this[HANDLE];
    const raw = await call(
      this,
      () => native.monitorRecv(h),
      () => native.monitorFd(h),
      signal,
    );
    return raw === null ? null : event(raw);
  }

  /** ZMQ_DONTWAIT: the next event if one is queued (kind "EAGAIN" if not),
   * or null once the monitored socket is gone. */
  recvNowait() {
    const raw = now(native.monitorRecv(this[HANDLE]), "no event is queued");
    return raw === null ? null : event(raw);
  }

  async *[Symbol.asyncIterator]() {
    for (let e = await this.recv(); e !== null; e = await this.recv()) {
      yield e;
    }
  }

  /** A second receiver of the same stream, which sees the events published
   * from now on. */
  resubscribe() {
    return adopt(Monitor, native.monitorResubscribe(this[HANDLE]));
  }

  /**
   * Renders the same events onto the PairSocket `pair` in libzmq's two-frame
   * `inproc://` form, what the zguide's Espresso recipe reads
   * (MonitorEvent.decode reads it back). Resolves when the monitored socket
   * is gone; holds `pair` meanwhile. Aborting it gives `pair` back. It
   * serves the events published from this call onwards.
   */
  async servePair(pair, options = {}) {
    const { signal } = optionsOf(options, ["signal"], "servePair");
    if (!(pair instanceof PairSocket)) {
      throw new TypeError("servePair takes a PairSocket");
    }
    const m = this[HANDLE];
    const p = live(pair);
    await started(
      this,
      () => native.monitorServePair(m, p),
      native.monitorServePairOpWait,
      native.monitorServePairOpFd,
      signal,
    );
  }
}

// ---- devices ----

const NOT_A_DEVICE =
  "a device end is a DealerSocket, RouterSocket, PubSocket, SubSocket, XPubSocket, XSubSocket, PushSocket, PullSocket or PairSocket; REQ and REP drive an alternation only the application can drive, so they are not device ends";

/** The type-erased device end of a socket, which the caller drops. */
async function deviceOf(socket, signal) {
  if (!(socket instanceof Socket) || !socket[SHAPE].device) {
    throw new TypeError(NOT_A_DEVICE);
  }
  const h = live(socket);
  return ready(() => socket[FN].asDevice(h), signal);
}

/** Runs a device over the device ends of `sockets` (null for none), which
 * `start` turns into an op, and drops the ends after. */
async function device(sockets, start, signal) {
  for (const socket of sockets) {
    if (socket !== null && (!(socket instanceof Socket) || !socket[SHAPE].device)) {
      throw new TypeError(NOT_A_DEVICE);
    }
  }
  const ends = [];
  try {
    for (const socket of sockets) {
      ends.push(socket === null ? null : await deviceOf(socket, signal));
    }
    const raw = await started(sockets[0], () => start(ends), native.proxyOpWait, native.proxyOpFd, signal);
    return statistics(raw);
  } finally {
    for (const end of ends) {
      if (end !== null) {
        native.drop(end);
      }
    }
  }
}

/**
 * `zmq_proxy`: forwards between `frontend` and `backend`, both directions,
 * one message at a time, copying every message to `capture` when one is
 * given. Runs until the sockets go away, a device's normal ending, and
 * resolves with the ProxyStatistics it accumulated; aborting `signal` ends it
 * and gives the sockets back. Each socket is held meanwhile: other calls on
 * it wait. REQ and REP are not device ends (TypeError).
 */
export async function proxy(frontend, backend, options = {}) {
  const { capture = null, signal } = optionsOf(options, ["capture", "signal"], "proxy");
  return device([frontend, backend, capture], ([f, b, c]) => native.proxy(f, b, c), signal);
}

/**
 * `zmq_proxy_steerable`: `proxy` with libzmq's control socket. A
 * CONTROL_PAUSE frame on `control` stops reading either side, CONTROL_RESUME
 * starts again, CONTROL_STATISTICS replies there with the eight counters
 * (ProxyStatistics.decode reads them), and CONTROL_TERMINATE ends the proxy,
 * which resolves with its ProxyStatistics.
 */
export async function proxySteerable(frontend, backend, control, options = {}) {
  const { capture = null, signal } = optionsOf(options, ["capture", "signal"], "proxySteerable");
  if (control === null || control === undefined) {
    throw new TypeError("proxySteerable takes a control socket");
  }
  return device(
    [frontend, backend, capture, control],
    ([f, b, c, k]) => native.proxySteerable(f, b, c, k),
    signal,
  );
}
