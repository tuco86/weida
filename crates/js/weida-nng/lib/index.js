// weida-nng: nanomsg/NNG's Scalability Protocols for JavaScript, over the
// Node-API addon of libweida_nng, the C ABI of the Rust `weida-nng` library
// (docs/libraries/nng-js.md). The API is the Python package `weida_nng`'s in
// JavaScript idiom: a context owning the reactor, one class per socket type
// (eleven protocols and a raw socket), a class per kind of `nng_ctx`, the
// pipe-event stream, immutable values a caller builds (SocketOptions,
// EndpointOptions, Tls, Message) and reads (PipeInfo, PipeEvent, Broadcast,
// NngOption), and one error class, NngError, whose `kind` is NNG's errno.
//
// Every method that waits returns a Promise and takes an optional last
// `{ signal }`; `AbortSignal.timeout(ms)` is a timeout of the caller's own,
// beside the socket's `recvTimeoutMs` and `sendTimeoutMs`. Aborting a
// receive loses nothing (the library keeps the take in flight and the next
// receive gets the message); aborting a send drops its op, which withdraws a
// message not yet queued. A dropped object throws NngError kind "Closed"
// without calling C. Durations are milliseconds.
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

import native, { libraryPath as LIBRARY_PATH } from "./native.js";
import { NngError } from "./errors.js";
import {
  bytes,
  certPem,
  configured,
  describe,
  integer,
  isCrypto,
  keyPem,
  millis,
  optionalInteger,
  optionalText,
  optionsOf,
  text,
  withBuilt,
} from "./shared/convert.js";
import { HANDLE, Handle, adopt, consume, init, noConstructor } from "./shared/handle.js";
import { call, op } from "./shared/wait.js";

export { NngError };

const C = native.CONSTANTS;
const constant = (name) => C[`WEIDA_NNG_${name}`];
const encoder = new TextEncoder();

const U32 = 0xffffffff;
const U64 = 2n ** 64n - 1n;
const I64 = 2n ** 63n - 1n;

/** Every constant of weida_nng.h by name (`WEIDA_NNG_PROTOCOL_REQ`,
 * `WEIDA_NNG_DEFAULT_MAX_PIPES`, ...), frozen. */
export const CONSTANTS = C;

// The numbers a caller compares a configuration against, from the library
// rather than retyped here (durations in milliseconds).
export const DEFAULT_MAX_SOCKETS = constant("DEFAULT_MAX_SOCKETS");
export const DEFAULT_MAX_PIPES = constant("DEFAULT_MAX_PIPES");
export const DEFAULT_RECV_MAX_SIZE = constant("DEFAULT_RECV_MAX_SIZE");
export const MAX_QUEUE_DEPTH = constant("MAX_QUEUE_DEPTH");
export const NNG_MAX_TTL = constant("NNG_MAX_TTL");
export const SPEC_MAX_TTL = constant("SPEC_MAX_TTL");
export const NNG_MAXADDRLEN = constant("MAXADDRLEN");
export const DEFAULT_CLOSE_BUDGET_MS = constant("DEFAULT_CLOSE_BUDGET_MS");
export const DEFAULT_SURVEY_TIME_MS = constant("DEFAULT_SURVEY_TIME_MS");
export const DEFAULT_RESEND_TIME_MS = constant("DEFAULT_RESEND_TIME_MS");
export const DEFAULT_HANDSHAKE_TIMEOUT_MS = constant("DEFAULT_HANDSHAKE_TIMEOUT_MS");
/** The unread events a pipe-event queue holds before it drops told ones. */
export const PIPE_QUEUE_CAPACITY = constant("PIPE_QUEUE_CAPACITY");

/** The version of the native library this package opened, which is the
 * package's own (the loader refuses a library of another version). */
export function version() {
  return native.version();
}

/** The absolute path of the native library this package opened: the
 * libweida_full of weida-native-full when that is installed at this
 * package's version (and then the same file `weida` opened), else the
 * libweida_nng the package carries. */
export function libraryPath() {
  return LIBRARY_PATH;
}

/** The description of a status code, either sign; "unknown error" for one
 * libweida_nng does not define. */
export function strerror(code) {
  return native.strerror(code);
}

/** The NngError of the library code `name` (`ESTATE`, ...) with `message`,
 * raised by this package where no C call failed. */
function failure(name, message, condition = null) {
  return native.errorWith(constant(name), message, condition);
}

// ---- protocols ----

/** What this package calls each socket type: the name `socket.protocol`
 * answers and `RawSocket` takes, mapped to the library's protocol constant.
 * NNG's own spelling of PAIR v0 is `pair`; this is `"pair0"`, as the Python
 * package says it. */
export const PROTOCOLS = Object.freeze({
  pair0: constant("PROTOCOL_PAIR0"),
  pair1: constant("PROTOCOL_PAIR1"),
  pub: constant("PROTOCOL_PUB"),
  sub: constant("PROTOCOL_SUB"),
  req: constant("PROTOCOL_REQ"),
  rep: constant("PROTOCOL_REP"),
  push: constant("PROTOCOL_PUSH"),
  pull: constant("PROTOCOL_PULL"),
  surveyor: constant("PROTOCOL_SURVEYOR"),
  respondent: constant("PROTOCOL_RESPONDENT"),
  bus: constant("PROTOCOL_BUS"),
});
const PROTOCOL_NAMES = new Map(Object.entries(PROTOCOLS).map(([name, value]) => [value, name]));

// The library's table and this one name the same protocols: a protocol the
// codec adds fails the import instead of being unreachable.
{
  const table = new Set(native.protocols());
  const ours = new Set(PROTOCOL_NAMES.keys());
  if (table.size !== ours.size || [...table].some((p) => !ours.has(p))) {
    throw new Error(
      `libweida_nng has protocols this package does not name: ${[...table].filter((p) => !ours.has(p))}`,
    );
  }
}

// ---- values a caller builds ----

/** How a TLS peer is authenticated: `NONE` asks for no certificate,
 * `OPTIONAL` verifies one when presented and `REQUIRED` refuses a peer with
 * none (the default of `Tls`). */
export const AuthMode = Object.freeze({
  NONE: constant("TLS_AUTH_MODE_NONE"),
  OPTIONAL: constant("TLS_AUTH_MODE_OPTIONAL"),
  REQUIRED: constant("TLS_AUTH_MODE_REQUIRED"),
});
const AUTH_MODES = Object.values(AuthMode);

/** PEM text from a path: a string or a file: URL, read now, so a missing
 * file fails at the line that named it. */
function readPem(name, path) {
  if (typeof path === "string") {
    text(name, path);
  }
  return new Uint8Array(readFileSync(path instanceof URL ? fileURLToPath(path) : path));
}

/** Certificates as PEM bytes: PEM bytes, a path, an X509Certificate, or an
 * array of those, joined. */
function certificates(name, value) {
  if (value == null) {
    return null;
  }
  const items = Array.isArray(value) ? value : [value];
  if (items.length === 0) {
    throw new TypeError(`${name} is PEM bytes, a path, an X509Certificate or an array of those`);
  }
  const parts = items.map((item) => {
    if (typeof item === "string" || item instanceof URL) {
      return readPem(name, item);
    }
    if (item instanceof Uint8Array || isCrypto(item, "X509Certificate")) {
      return certPem(item);
    }
    throw new TypeError(`${name} is PEM bytes, a path, an X509Certificate or an array of those`);
  });
  if (parts.length === 1) {
    return parts[0];
  }
  return encoder.encode(
    parts.map((part) => new TextDecoder().decode(part)).map((pem) => (pem.endsWith("\n") ? pem : `${pem}\n`)).join(""),
  );
}

/** A private key as PEM bytes: PEM bytes, a path or a private KeyObject. */
function privateKey(value) {
  if (value == null) {
    return null;
  }
  if (typeof value === "string" || value instanceof URL) {
    return readPem("key", value);
  }
  if (value instanceof Uint8Array || isCrypto(value, "KeyObject")) {
    return keyPem(value);
  }
  throw new TypeError("key is PEM bytes, a path or a private KeyObject");
}

const KEYS = new WeakMap();

/**
 * The terms of `tls+tcp://`, for both roles, immutable: a listener needs
 * `cert` and `key`, a dialler needs `ca` (what the peer's certificate must
 * chain to), and `serverName` is the name the server's certificate must
 * carry. `ca` and `cert` are PEM bytes, the path of a PEM file (a string or
 * a file: URL, read at construction), an X509Certificate, or an array of
 * those; `key` is PEM bytes, a path or a private KeyObject. `authMode` is an
 * `AuthMode`, `REQUIRED` by default, which needs a `ca` even on a listener.
 *
 * The key is **write only**, as in the library: nothing reads it back
 * (`hasKey` says one was given), and the library's copy is wiped when it is
 * dropped. A CA that holds no PEM certificate is refused here (kind
 * "EINVAL"); which of the three a socket needs is judged when it dials or
 * listens, because the same value serves both roles.
 */
export class Tls {
  constructor(options = {}) {
    const o = optionsOf(options, ["ca", "cert", "key", "serverName", "authMode"], "Tls");
    const mode = o.authMode ?? AuthMode.REQUIRED;
    if (!AUTH_MODES.includes(mode)) {
      throw new RangeError(`authMode is an AuthMode (${AUTH_MODES.join(", ")}), not ${String(mode)}`);
    }
    this.authMode = mode;
    this.ca = certificates("ca", o.ca);
    this.cert = certificates("cert", o.cert);
    this.serverName = optionalText("serverName", o.serverName);
    KEYS.set(this, privateKey(o.key));
    Object.freeze(this);
    // Refused here, where it is written: the library checks a CA when it is
    // set.
    withBuilt(buildTls, this, () => {});
  }

  /** Whether a key was given. The key itself is write only. */
  get hasKey() {
    return KEYS.get(this) !== null;
  }
}

function buildTls(t) {
  return configured(native.tlsConfigNew(), (h) => {
    native.tlsConfigSetAuthMode(h, t.authMode);
    if (t.ca !== null) {
      native.tlsConfigSetCaPem(h, t.ca);
    }
    if (t.cert !== null) {
      native.tlsConfigSetCertPem(h, t.cert);
    }
    const key = KEYS.get(t);
    if (key !== null) {
      native.tlsConfigSetKeyPem(h, key);
    }
    native.tlsConfigSetServerName(h, t.serverName);
  });
}

/**
 * What one dialler or listener is configured with beyond its socket's
 * options, immutable: the receive limit of that endpoint (`recvMaxSize`,
 * bytes, 0 unlimited; null is the socket's). NNG says "set before endpoint
 * creation, ideally per listener".
 */
export class EndpointOptions {
  constructor(options = {}) {
    const o = optionsOf(options, ["recvMaxSize"], "EndpointOptions");
    this.recvMaxSize = optionalInteger("recvMaxSize", o.recvMaxSize, I64);
    Object.freeze(this);
  }
}

function buildEndpoint(e) {
  return configured(native.endpointOptionsNew(), (h) => {
    if (e.recvMaxSize !== null) {
      native.endpointOptionsSetRecvMaxSize(h, e.recvMaxSize);
    }
  });
}

// [option, setter, largest value]: the counts; and the durations, whose
// setter takes milliseconds.
const COUNTS = [
  ["recvMaxSize", native.socketOptionsSetRecvMaxSize, U64],
  ["sendDepth", native.socketOptionsSetSendDepth, I64],
  ["recvDepth", native.socketOptionsSetRecvDepth, I64],
  ["maxPipes", native.socketOptionsSetMaxPipes, U64],
  ["maxAddresses", native.socketOptionsSetMaxAddresses, U64],
  ["maxPipesPerPeer", native.socketOptionsSetMaxPipesPerPeer, U64],
  ["maxTlsHandshakes", native.socketOptionsSetMaxTlsHandshakes, U64],
  ["maxTtl", native.socketOptionsSetMaxTtl, U64],
];
const DURATIONS = [
  ["sendTimeoutMs", native.socketOptionsSetSendTimeoutMs],
  ["recvTimeoutMs", native.socketOptionsSetRecvTimeoutMs],
  ["reconnectMinMs", native.socketOptionsSetReconnectMinMs],
  ["reconnectMaxMs", native.socketOptionsSetReconnectMaxMs],
  ["handshakeTimeoutMs", native.socketOptionsSetHandshakeTimeoutMs],
  ["messageTimeoutMs", native.socketOptionsSetMessageTimeoutMs],
  ["idleTimeoutMs", native.socketOptionsSetIdleTimeoutMs],
  ["resendTimeMs", native.socketOptionsSetResendTimeMs],
  ["surveyTimeMs", native.socketOptionsSetSurveyTimeMs],
];
const SOCKET_OPTIONS = [
  ...COUNTS.map(([key]) => key),
  ...DURATIONS.map(([key]) => key),
  "subPreferNew",
  "subscribe",
  "tls",
];

/** One subscription prefix, or an iterable of them, as a frozen array of
 * Uint8Arrays. */
function prefixes(value) {
  if (value == null) {
    return Object.freeze([]);
  }
  if (typeof value === "string") {
    throw new TypeError("subscribe is a bytes prefix or an array of them, not a string");
  }
  if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) {
    return Object.freeze([bytes("subscribe", value)]);
  }
  if (typeof value[Symbol.iterator] !== "function") {
    throw new TypeError(`subscribe is a bytes prefix or an array of them, not ${describe(value)}`);
  }
  return Object.freeze(Array.from(value, (item) => bytes("subscribe", item)));
}

const GIVEN = new WeakMap();
const microsToMillis = (us) => (us === null ? null : Number(us) / 1000);

/**
 * What a socket is opened with, immutable. Every option is named in one
 * object, an omitted one is the library's default (and reads back as such),
 * and the whole set is validated at construction by the library: a depth
 * past `MAX_QUEUE_DEPTH`, a `maxTtl` of 0 or a zero handshake timeout throws
 * NngError kind "EINVAL" here, not at the first send. Every field is the
 * library's value, read back. Durations are milliseconds, with null for
 * NNG's "wait forever" where the option has one. A socket type that does not
 * support an option refuses it when the socket is opened (a `sendDepth` on
 * REQ, a `subscribe` on anything but SUB), by name.
 *
 * `tls` is the `Tls` a `tls+tcp://` endpoint of this socket uses; without it
 * such an endpoint is refused.
 */
export class SocketOptions {
  constructor(options = {}) {
    const o = optionsOf(options, SOCKET_OPTIONS, "SocketOptions");
    const given = {};
    for (const [key, , max] of COUNTS) {
      given[key] = optionalInteger(key, o[key], max);
    }
    for (const [key] of DURATIONS) {
      given[key] = o[key] == null ? null : millis(key, o[key]);
    }
    given.subPreferNew = o.subPreferNew == null ? null : Boolean(o.subPreferNew);
    if (o.tls != null && !(o.tls instanceof Tls)) {
      throw new TypeError("tls is a Tls");
    }
    given.tls = o.tls ?? null;
    const subscribe = prefixes(o.subscribe);
    GIVEN.set(this, given);
    // Refused here, at configuration time: the library validates the whole
    // set, and what it accepted is read back, which is where the defaults
    // come from.
    const read = withBuilt(buildOptions, this, (h) => {
      native.socketOptionsValidate(h);
      return native.socketOptionsRead(h);
    });
    this.recvMaxSize = read.recvMaxSize;
    this.sendDepth = read.sendDepth;
    this.recvDepth = read.recvDepth;
    this.sendTimeoutMs = microsToMillis(read.sendTimeoutUs);
    this.recvTimeoutMs = microsToMillis(read.recvTimeoutUs);
    this.reconnectMinMs = microsToMillis(read.reconnectMinUs);
    this.reconnectMaxMs = microsToMillis(read.reconnectMaxUs);
    this.maxPipes = read.maxPipes;
    this.handshakeTimeoutMs = microsToMillis(read.handshakeTimeoutUs);
    this.maxAddresses = read.maxAddresses;
    this.maxPipesPerPeer = read.maxPipesPerPeer;
    this.maxTlsHandshakes = read.maxTlsHandshakes;
    this.messageTimeoutMs = microsToMillis(read.messageTimeoutUs);
    this.idleTimeoutMs = microsToMillis(read.idleTimeoutUs);
    this.subPreferNew = read.subPreferNew;
    this.resendTimeMs = microsToMillis(read.resendTimeUs);
    this.maxTtl = read.maxTtl;
    this.surveyTimeMs = microsToMillis(read.surveyTimeUs);
    this.subscribe = subscribe;
    this.tls = given.tls;
    Object.freeze(this);
  }
}

function buildOptions(o) {
  const given = GIVEN.get(o);
  return configured(native.socketOptionsNew(), (h) => {
    for (const [key, setter] of [...COUNTS, ...DURATIONS]) {
      if (given[key] !== null) {
        setter(h, given[key]);
      }
    }
    if (given.subPreferNew !== null) {
      native.socketOptionsSetSubPreferNew(h, given.subPreferNew);
    }
    if (given.tls !== null) {
      withBuilt(buildTls, given.tls, (t) => native.socketOptionsSetTls(h, t));
    }
  });
}

/**
 * A message as a raw socket sees it, immutable: a `header` and a `body`
 * (Uint8Arrays), which go out in that order. The eleven socket classes take
 * and give the body alone as a Uint8Array; `Message` is `RawSocket`'s, where
 * the protocol's header words are the application's: a raw receive returns
 * the message exactly as it arrived, the protocol's header words (a request
 * id, a tag stack, a hop count) at the front of the `body` and the `header`
 * empty, and a raw send takes them either in front of the body or as
 * `header`.
 */
export class Message {
  constructor(body = null, { header = null } = {}) {
    this.header = header == null ? new Uint8Array(0) : bytes("header", header);
    this.body = body == null ? new Uint8Array(0) : bytes("body", body);
    Object.freeze(this);
  }
}

function messageOf(value) {
  if (!(value instanceof Message)) {
    throw new TypeError("message is a Message");
  }
  return value;
}

// ---- values a caller reads ----

/**
 * What a broadcast became, immutable: how many peers took a copy (`queued`)
 * and how many could not (`dropped`). PUB, BUS and SURVEYOR are best effort
 * and NNG's own send reports success either way; this is the only place the
 * second number exists.
 */
export class Broadcast {
  constructor(queued, dropped) {
    this.queued = integer("queued", queued, Number.MAX_SAFE_INTEGER);
    this.dropped = integer("dropped", dropped, Number.MAX_SAFE_INTEGER);
    Object.freeze(this);
  }
}

function broadcast(raw) {
  return new Broadcast(raw.queued, raw.dropped);
}

const SCOPES = new Map([
  [constant("SCOPE_SOCKET"), "socket"],
  [constant("SCOPE_DIALER"), "dialer"],
  [constant("SCOPE_LISTENER"), "listener"],
  [constant("SCOPE_PIPE"), "pipe"],
  [constant("SCOPE_TRANSPORT"), "transport"],
]);

/**
 * One row of `nng_options(5)` as this library answers it, immutable: the
 * `name` NNG uses (what a ported program greps for), the `scope`
 * (`"socket"`, `"dialer"`, `"listener"`, `"pipe"` or `"transport"`), whether
 * it is `honoured`, a `note` (what honours it, or what is missing),
 * `honouredBy` (the Rust item that carries it, null when refused) and the
 * `refusal`: why it is refused, null when it is honoured.
 */
export class NngOption {
  constructor() {
    noConstructor("NngOption", "OPTIONS and option(name)");
  }
}

function optionRow(raw, index) {
  let refusal = null;
  if (!raw.honoured) {
    try {
      native.optionCheck(index);
    } catch (refused) {
      refusal = refused.message;
    }
  }
  return Object.freeze(
    Object.assign(Object.create(NngOption.prototype), {
      name: raw.name,
      scope: SCOPES.get(raw.scope),
      honoured: raw.honoured,
      note: raw.note,
      refusal,
      honouredBy: raw.honouredBy,
    }),
  );
}

/** All 50 rows of `nng_options(5)`, as the library answers them. */
export const OPTIONS = Object.freeze(native.optionRows().map(optionRow));
const OPTIONS_BY_NAME = new Map(OPTIONS.map((row) => [row.name, row]));

/** `option("NNG_OPT_RECVMAXSZ")`: one row of `nng_options(5)`, or null for a
 * name NNG does not have. */
export function option(name) {
  return OPTIONS_BY_NAME.get(text("name", name)) ?? null;
}

const ROLES = new Map([
  [constant("ROLE_DIAL"), "dial"],
  [constant("ROLE_LISTEN"), "listen"],
]);

/**
 * What is known of one pipe, copied out of the library when it was asked
 * for, immutable. `id` names the pipe; `role` is `"dial"` or `"listen"`;
 * `peer` is the peer's protocol name where the handshake told it; `url` is
 * the endpoint the pipe belongs to; `localAddr` and `remoteAddr` are the
 * transport's own addresses where it has them. `uid` and `gid` are what the
 * kernel said about the peer of an `ipc://` pipe at connect time (what an
 * allow-list authorizes on) and `pid` the peer process, **an observation,
 * never a basis for authorization**; all three are null on any other
 * transport. On a `tls+tcp://` pipe `tlsVerified` says whether the peer
 * presented a certificate that validated (null on any other transport), and
 * `tlsCommonName` and `tlsAltNames` are what it carried, **for display, not
 * for matching**. No field is a sender identity: SP has none.
 */
export class PipeInfo {
  constructor() {
    noConstructor("PipeInfo", "socket.pipes() and a PipeEvent");
  }
}

function pipeInfo(raw) {
  return Object.freeze(
    Object.assign(Object.create(PipeInfo.prototype), {
      id: raw.id,
      role: ROLES.get(raw.role) ?? null,
      peer: raw.peer === null ? null : (PROTOCOL_NAMES.get(raw.peer) ?? null),
      url: raw.url,
      localAddr: raw.localAddr,
      remoteAddr: raw.remoteAddr,
      uid: raw.uid,
      gid: raw.gid,
      pid: raw.pid,
      tlsVerified: raw.tlsVerified,
      tlsCommonName: raw.tlsCommonName,
      tlsAltNames: Object.freeze(raw.tlsAltNames),
    }),
  );
}

const EVENT_KINDS = new Map([
  [constant("PIPE_EV_ADD_PRE"), "addPre"],
  [constant("PIPE_EV_ADD_POST"), "addPost"],
  [constant("PIPE_EV_REM_POST"), "remPost"],
]);
const QUESTIONS = new WeakMap();

/**
 * One event of a socket's pipes. `kind` is `"addPre"` (a connection wants to
 * become a pipe: **answer it**), `"addPost"` (the pipe is in the socket) or
 * `"remPost"` (it is gone, for a pipe that was admitted); `pipe` is its
 * `PipeInfo`.
 *
 * An `"addPre"` event is answered once, by `accept()` or `reject(cause)`.
 * Letting it go unanswered (the event collected, or its queue's bound
 * running out) rejects the pipe: a gate that cannot answer fails closed.
 */
export class PipeEvent {
  constructor() {
    noConstructor("PipeEvent", "PipeEvents");
  }

  /** Whether this event needs no more answer: not an `"addPre"`, or
   * answered. */
  get answered() {
    return !QUESTIONS.has(this);
  }

  /** Lets the pipe into the socket. NngError kind "Closed" where the event
   * was answered already, asks no question, or its bound expired. */
  accept() {
    answer(this, (h) => native.pipeEventAccept(h));
  }

  /** Closes the connection, telling the peer nothing (SP has no way to say
   * more). `cause` becomes the text of the EPEERAUTH the failed dial or
   * listen reports. */
  reject(cause = null) {
    const why = optionalText("cause", cause);
    answer(this, (h) => native.pipeEventReject(h, why));
  }
}

function answer(event, how) {
  const handle = QUESTIONS.get(event);
  if (handle === undefined) {
    throw failure("ECLOSED", "the event was answered already, or asks no question");
  }
  QUESTIONS.delete(event);
  try {
    how(handle);
  } finally {
    native.drop(handle);
  }
}

function pipeEvent(raw) {
  const event = Object.freeze(
    Object.assign(Object.create(PipeEvent.prototype), {
      kind: EVENT_KINDS.get(raw.kind) ?? "unknown",
      pipe: pipeInfo(raw.pipe),
    }),
  );
  if (raw.event !== null) {
    QUESTIONS.set(event, raw.event);
  }
  return event;
}

// ---- the context ----

function buildContextConfig({ maxSockets, workerThreads, budget }) {
  return configured(native.contextConfigNew(), (c) => {
    if (maxSockets !== null) {
      native.contextConfigSetMaxSockets(c, maxSockets);
    }
    if (workerThreads !== null) {
      native.contextConfigSetWorkerThreads(c, workerThreads);
    }
    if (budget !== null) {
      native.contextConfigSetCloseBudgetMs(c, budget);
    }
  });
}

const SHUT = Symbol("weida-nng.shut");
const OUTSTANDING = Symbol("weida-nng.outstanding");
const CONFIG = Symbol("weida-nng.config");

/**
 * A context owning a reactor, the `inproc://` namespace and the socket
 * ceiling. The reactor is the library's: no JavaScript event loop drives it.
 * It shuts down in the background once the context and every socket,
 * context and operation made from it are gone, so dropping the context
 * first is fine.
 *
 * `maxSockets` is how many sockets the context admits at once,
 * `workerThreads` the reactor's threads (the library's default when
 * omitted) and `closeBudgetMs` how long `shutdown` waits for the open
 * sockets (finite by default, where `nng_close` waits for its own drain).
 */
export class Context extends Handle {
  constructor(options = {}) {
    super();
    const o = optionsOf(options, ["maxSockets", "workerThreads", "closeBudgetMs"], "Context");
    const maxSockets = optionalInteger("maxSockets", o.maxSockets, U64);
    const workerThreads = optionalInteger("workerThreads", o.workerThreads, U64);
    const budget = o.closeBudgetMs == null ? null : millis("closeBudgetMs", o.closeBudgetMs);
    const handle = withBuilt(buildContextConfig, { maxSockets, workerThreads, budget }, (c) =>
      native.contextOwnedWith(c),
    );
    init(this, handle);
    this[SHUT] = false;
    this[OUTSTANDING] = null;
    this[CONFIG] = Object.freeze({
      maxSockets: native.contextMaxSockets(handle),
      workerThreads: native.contextWorkerThreads(handle),
      closeBudgetMs: native.contextCloseBudgetUs(handle) / 1000,
      maxInprocNameBytes: native.contextMaxInprocNameBytes(handle),
    });
  }

  /** The same as the constructor, named for a reader who wants to see which
   * of NNG's contexts is in use. */
  static owned(options = {}) {
    return new Context(options);
  }

  /** Always throws NngError kind "ESTATE": libweida_nng owns its reactor and
   * has no constructor that joins an ambient one. Kept so a caller that
   * tried it learns why. */
  static current() {
    throw failure("ESTATE", "there is no ambient reactor: a Context owns its own");
  }

  /** Always throws NngError kind "ENOTSUP": a second context on `other`'s
   * reactor, with its own `inproc://` namespace and ceiling, is a
   * constructor the C ABI does not have (one reactor per context). */
  static sharing(other) {
    void other;
    throw failure(
      "ENOTSUP",
      "libweida_nng has no constructor that shares another context's reactor: a Context owns its own",
    );
  }

  /** How many sockets this context may hold at once. */
  get maxSockets() {
    return this[CONFIG].maxSockets;
  }

  /** The reactor's worker threads. */
  get workerThreads() {
    return this[CONFIG].workerThreads;
  }

  /** How long `shutdown` waits, in milliseconds. */
  get closeBudgetMs() {
    return this[CONFIG].closeBudgetMs;
  }

  /** The longest `inproc://` name this context binds, in bytes. */
  get maxInprocNameBytes() {
    return this[CONFIG].maxInprocNameBytes;
  }

  /** Sockets currently open on this context. */
  get socketCount() {
    return native.contextSocketCount(this[HANDLE]);
  }

  /** Whether `shutdown` has begun. */
  get closed() {
    return this[SHUT] || native.contextIsClosed(this[HANDLE]);
  }

  /**
   * Admits no further socket, then waits at most `closeBudgetMs` for the
   * open ones to be closed, and resolves with how many were still open when
   * the budget ran out: a number to log or retry against, not an error,
   * because a peer that will not go away is not this call's failure. It
   * consumes the context's handle (R6); a second call answers the first's
   * number, and a socket made afterwards is refused with kind "ECLOSED".
   */
  async shutdown({ signal } = {}) {
    if (this[SHUT]) {
      if (this[OUTSTANDING] === null) {
        throw failure("ECLOSED", "the context is shutting down");
      }
      return this[OUTSTANDING];
    }
    signal?.throwIfAborted();
    this[SHUT] = true;
    const handle = consume(this);
    this[OUTSTANDING] = await op(
      this,
      () => native.contextShutdown(handle),
      native.contextShutdownOpWait,
      native.contextShutdownOpFd,
      signal,
    );
    return this[OUTSTANDING];
  }
}

/** The C context of `context` for a socket to be made on; kind "ECLOSED"
 * once it was shut down. */
function openContext(context) {
  if (!(context instanceof Context)) {
    throw new TypeError("context is a Context");
  }
  if (context[SHUT]) {
    throw failure("EOBJECT_CLOSED", "this context has been shut down");
  }
  return context[HANDLE];
}

// ---- the sockets ----

const TYPE = Symbol("weida-nng.type");
const NATIVE = Symbol("weida-nng.native");
const GATE = Symbol("weida-nng.gate");
const SOCKET = Symbol("weida-nng.socket");
const PARENT = Symbol("weida-nng.parent");

/** Copies `parts`' properties (methods, getters) onto `Class`'s prototype:
 * the socket classes are choices from the capabilities below, as the
 * eleven types of NNG are in docs/c/nng.md. */
function mix(Class, ...parts) {
  for (const part of parts) {
    for (const key of Reflect.ownKeys(part)) {
      Object.defineProperty(Class.prototype, key, Object.getOwnPropertyDescriptor(part, key));
    }
  }
}

function endpoint(socket, which, url, options, signal) {
  text("url", url);
  if (options != null && !(options instanceof EndpointOptions)) {
    throw new TypeError("options is an EndpointOptions");
  }
  const type = socket[NATIVE];
  const handle = socket[HANDLE];
  return op(
    socket,
    () =>
      options == null
        ? type[which](handle, url, null)
        : withBuilt(buildEndpoint, options, (e) => type[which](handle, url, e)),
    type[`${which}OpWait`],
    type[`${which}OpFd`],
    signal,
  );
}

/**
 * The surface every socket has: opening it on a context, dialling and
 * listening, its pipes, its pipe-event stream and its close. Not
 * constructed itself: a socket is one of the eleven protocol classes or a
 * `RawSocket`.
 */
class Socket extends Handle {
  constructor(context, options = null, protocol = undefined) {
    super();
    const raw = new.target === RawSocket;
    const type = new.target[TYPE];
    if (type === undefined) {
      throw new TypeError("a socket is one of the protocol classes or a RawSocket");
    }
    const ctx = openContext(context);
    if (options != null && !(options instanceof SocketOptions)) {
      throw new TypeError("options is a SocketOptions");
    }
    if (options != null && options.subscribe.length > 0 && new.target !== SubSocket) {
      throw failure(
        "ENOTSUP",
        `NNG_OPT_SUB_SUBSCRIBE is a SUB option and a ${new.target.name} has no subscriptions`,
      );
    }
    const open = (o) => (raw ? type.open(ctx, protocol, o) : type.new(ctx, o));
    init(this, options == null ? open(null) : withBuilt(buildOptions, options, open));
    this[NATIVE] = type;
    this[GATE] = null;
    if (options != null && options.subscribe.length > 0) {
      try {
        for (const prefix of options.subscribe) {
          type.subscribe(this[HANDLE], prefix);
        }
      } catch (error) {
        this.drop();
        throw error;
      }
    }
  }

  /** The SP protocol this socket speaks, as this package names it
   * (`"req"`, `"pair0"`, ...; `PROTOCOLS`). */
  get protocol() {
    return PROTOCOL_NAMES.get(this[NATIVE].protocol(this[HANDLE]));
  }

  /** Pipes this socket can talk to right now. */
  get pipeCount() {
    return this[NATIVE].pipeCount(this[HANDLE]);
  }

  /** A snapshot of this socket's pipes, in id order, as frozen PipeInfo. */
  pipes() {
    return Object.freeze(this[NATIVE].pipeInfos(this[HANDLE]).map(pipeInfo));
  }

  /** `nng_close`: stops dialling and accepting, closes every pipe and
   * discards what is queued. Idempotent. Every wait on the socket ends with
   * kind "ECLOSED". */
  close() {
    this[NATIVE].close(this[HANDLE]);
  }

  /**
   * Dials `url` and resolves once the peer's protocol header has arrived,
   * which is what NNG's synchronous `nng_dial` does, with the URL. The wait
   * costs no thread and is bounded by the socket's handshake timeout.
   * `options` (an `EndpointOptions`) configure this dialler only.
   */
  async dial(url, options = null, { signal } = {}) {
    return endpoint(this, "dial", url, options, signal);
  }

  /** Listens on `url` and resolves with the endpoint actually bound, which
   * is the only way to learn a wildcard port. `options` (an
   * `EndpointOptions`) configure this listener only. */
  async listen(url, options = null, { signal } = {}) {
    return endpoint(this, "listen", url, options, signal);
  }

  /** `NNG_FLAG_NONBLOCK`: creates the dialler, returns its URL at once and
   * retries in the background with the reconnect backoff. */
  dialNowait(url) {
    return this[NATIVE].dialNonblocking(this[HANDLE], text("url", url));
  }

  /**
   * Installs a pipe-event queue on this socket and returns it: the stream of
   * `"addPre"` events (a connection wants to become a pipe: answer it with
   * `accept()` or `reject()`), `"addPost"` and `"remPost"`, as `PipeEvent`.
   *
   * `boundMs` is how long an unanswered question waits before the library
   * rejects the pipe (the handshake timeout's default). **Iterate the stream
   * while the dial or listen that needs it is awaited**: start the `for
   * await` loop before awaiting the dial, as its own async function. Both
   * waits are then on the addon's waiter thread at once, the stream's
   * descriptor beside the op's, which is the C library's rule; a dial
   * awaited before the stream is iterated waits until the bound rejects its
   * pipe. NngError kind "ESTATE" where this socket has a stream already:
   * `close()` it first.
   */
  pipeEvents(options = {}) {
    const o = optionsOf(options, ["boundMs"], "pipeEvents");
    const bound = millis("boundMs", o.boundMs ?? DEFAULT_HANDSHAKE_TIMEOUT_MS);
    if (this[GATE] !== null) {
      throw failure("ESTATE", "this socket has a pipe-event queue already: close() it first");
    }
    const events = adopt(PipeEvents, native.pipeQueueNew(bound));
    try {
      this[NATIVE].notify(this[HANDLE], events[HANDLE]);
    } catch (error) {
      events.drop();
      throw error;
    }
    events[SOCKET] = this;
    this[GATE] = events;
    return events;
  }

  /** Releases the socket now: its pipe-event stream is closed first (a
   * queue dropped while installed would reject every new pipe), then every
   * pending wait ends with kind "Closed". Dropping the last reference
   * closes the socket after the messages already queued were written. */
  drop() {
    this[GATE]?.close();
    super.drop();
  }
}

/**
 * The stream of a socket's pipe events, from `socket.pipeEvents()`.
 * `for await (const event of events)` yields every `PipeEvent` and ends when
 * `close()` is called; `nextEvent()` takes one. Aborting a wait loses
 * nothing. `dropped` counts the told events (`"addPost"`, `"remPost"`) a full
 * queue (`PIPE_QUEUE_CAPACITY` unread) did not keep.
 */
export class PipeEvents extends Handle {
  constructor() {
    super();
    noConstructor("PipeEvents", "socket.pipeEvents()");
  }

  /** The next event; NngError kind "Closed" once the stream was closed. */
  async nextEvent({ signal } = {}) {
    const handle = this[HANDLE];
    const raw = await call(
      this,
      () => native.pipeQueueRecv(handle),
      () => native.pipeQueueFd(handle),
      signal,
    );
    return pipeEvent(raw);
  }

  /** The told events not queued because the queue was full. */
  get dropped() {
    return native.pipeQueueDropped(this[HANDLE]);
  }

  /** Removes the gate from its socket, then drops the queue, ending a
   * waiting iteration. Idempotent. */
  close() {
    const socket = this[SOCKET];
    this[SOCKET] = null;
    if (socket != null && socket[GATE] === this) {
      socket[GATE] = null;
      socket[NATIVE].notify(socket[HANDLE], null);
    }
    this.drop();
  }

  async *[Symbol.asyncIterator]() {
    for (;;) {
      let event;
      try {
        event = await this.nextEvent();
      } catch (error) {
        if (error instanceof NngError && error.kind === "Closed") {
          return;
        }
        throw error;
      }
      yield event;
    }
  }
}

// ---- what a protocol can do ----

/** A protocol whose send waits for room: REQ, REP, PUSH, PAIR, SURVEYOR and
 * RESPONDENT. */
const Sends = {
  /** Sends one message, whole. Bounded by `sendTimeoutMs`, whose expiry is
   * kind "ETIMEDOUT" with the message still the caller's. Aborting it
   * leaves the socket usable and withdraws a message not yet queued. */
  async send(body, { signal } = {}) {
    const data = bytes("body", body);
    const type = this[NATIVE];
    const handle = this[HANDLE];
    await op(this, () => type.send(handle, data), type.sendOpWait, type.sendOpFd, signal);
  },
};

/** PUSH and PAIR: a send that says no at once. */
const TrySends = {
  /** Queues the message if a peer can take it now, and throws kind
   * "ETIMEDOUT" if none can: NNG's own answer to a non-blocking send with no
   * eligible peer. */
  sendNowait(body) {
    this[NATIVE].trySend(this[HANDLE], bytes("body", body));
  },
};

/** PUB and BUS: never wait, and report what became of the copies. */
const Broadcasts = {
  /** Sends one copy to every connected peer and resolves with the
   * `Broadcast`: a peer whose queue is full has its copy discarded and the
   * send still succeeds, so the answer counts both. */
  async send(body, { signal } = {}) {
    signal?.throwIfAborted();
    return broadcast(this[NATIVE].send(this[HANDLE], bytes("body", body)));
  },

  /** The same as `send`, without the Promise, since a broadcast never
   * waits. */
  sendNowait(body) {
    return broadcast(this[NATIVE].send(this[HANDLE], bytes("body", body)));
  },
};

/** A protocol that receives. */
const Receives = {
  /** Receives the next message body, whole, as a Uint8Array. Bounded by
   * `recvTimeoutMs`, whose expiry is kind "ETIMEDOUT". Aborting it loses
   * nothing: the library keeps the take in flight, and the next receive
   * gets the message. */
  async recv({ signal } = {}) {
    const type = this[NATIVE];
    const handle = this[HANDLE];
    return call(
      this,
      () => type.recv(handle),
      () => type.recvFd(handle),
      signal,
    );
  },
};

/** PULL, SUB, PAIR v0 and BUS: a receive that says no at once. */
const TryReceives = {
  /** The message if one is queued; kind "EAGAIN" if none is. */
  recvNowait() {
    const body = this[NATIVE].recv(this[HANDLE]);
    if (body === native.AGAIN) {
      throw failure("EWOULD_BLOCK", "the operation would block", "NNG_EAGAIN");
    }
    return body;
  },
};

/** SUB: filtering at the receiver, where SP puts it. */
const Subscribes = {
  /** Subscribes to a byte prefix; the empty prefix admits everything. The
   * match happens here, at the receiver: a publisher sends every
   * publication to every subscriber and this socket drops what it did not
   * ask for. */
  subscribe(prefix) {
    this[NATIVE].subscribe(this[HANDLE], bytes("prefix", prefix));
  },

  /** Cancels one subscription; kind "ENOENT" if it was never made. */
  unsubscribe(prefix) {
    this[NATIVE].unsubscribe(this[HANDLE], bytes("prefix", prefix));
  },

  /** Every prefix this socket holds, a frozen array of Uint8Arrays. */
  get subscriptions() {
    return Object.freeze(this[NATIVE].subscriptions(this[HANDLE]));
  },

  /** Publications this socket threw away: filtered out, or dropped because
   * its queue was full. */
  get discarded() {
    return this[NATIVE].discarded(this[HANDLE]);
  },
};

/** REP and RESPONDENT: requests or surveys the socket discarded. */
const DropsRequests = {
  /** Requests (surveys) this socket received and had to discard. */
  get dropped() {
    return this[NATIVE].dropped(this[HANDLE]);
  },
};

/** A transaction of its own on REQ, REP, SURVEYOR and RESPONDENT. */
function withContexts(Class) {
  return {
    /** `nng_ctx_open`: a transaction of its own on this socket. The
     * socket's bare `send` and `recv` are one implicit context, as NNG's
     * are; this is how a caller gets a second, a tenth, and the
     * parallelism they are for. Dropping it is `nng_ctx_close`. */
    context() {
      return contextOf(Class, this, this[NATIVE].context(this[HANDLE]));
    },

    /** A handle on the implicit context the socket's own `send` and `recv`
     * use. */
    implicitContext() {
      return contextOf(Class, this, this[NATIVE].implicitContext(this[HANDLE]));
    },
  };
}

function contextOf(Class, socket, handle) {
  const context = adopt(Class, handle);
  context[NATIVE] = socket[NATIVE];
  context[PARENT] = socket;
  return context;
}

/** The surface of one `nng_ctx`. */
class SocketContext extends Handle {
  /** `nng_ctx_id()`: this context's number within its socket. */
  get id() {
    return this[NATIVE].ctxId(this[HANDLE]);
  }

  /** Sends on this context; as a socket's `send`. */
  async send(body, { signal } = {}) {
    const data = bytes("body", body);
    const type = this[NATIVE];
    const handle = this[HANDLE];
    await op(this, () => type.ctxSend(handle, data), type.ctxSendOpWait, type.ctxSendOpFd, signal);
  }

  /** Receives on this context; as a socket's `recv`, losing nothing when
   * aborted. */
  async recv({ signal } = {}) {
    const type = this[NATIVE];
    const handle = this[HANDLE];
    return call(
      this,
      () => type.ctxRecv(handle),
      () => type.ctxRecvFd(handle),
      signal,
    );
  }
}

/** One REQ transaction: send a request, then receive its reply. The request
 * id is this context's, so two contexts on one socket may have two requests
 * outstanding and each reply finds its own. */
export class ReqContext extends SocketContext {
  constructor() {
    super();
    noConstructor("ReqContext", "ReqSocket.context()");
  }
}

/** One REP or RESPONDENT transaction: receive, then answer what was
 * received. An answer nobody asked for is kind "ESTATE", per context. */
export class ReplyContext extends SocketContext {
  constructor() {
    super();
    noConstructor("ReplyContext", "RepSocket.context() or RespondentSocket.context()");
  }
}

/** One survey: broadcast, then collect until this context's own deadline
 * expires with kind "ETIMEDOUT". The deadline starts at the send. */
export class SurveyContext extends SocketContext {
  constructor() {
    super();
    noConstructor("SurveyContext", "SurveyorSocket.context()");
  }
}

// ---- the eleven protocols ----

/** A REQ socket: send a request, then receive its reply. The socket's own
 * `send` and `recv` are one implicit context, as NNG's are; `context()`
 * opens more, and several contexts run their transactions in parallel. */
export class ReqSocket extends Socket {
  static [TYPE] = native.req;

  /** How long a request waits for its reply before it is sent again. */
  get resendTimeMs() {
    return this[NATIVE].resendTimeUs(this[HANDLE]) / 1000;
  }
}
mix(ReqSocket, Sends, Receives, withContexts(ReqContext));

/** A REP socket: receive a request, then answer it. The tag stack of the
 * request is remembered and written back in front of the reply, which is
 * how an answer finds its way home through any number of devices. */
export class RepSocket extends Socket {
  static [TYPE] = native.rep;
}
mix(RepSocket, Sends, Receives, DropsRequests, withContexts(ReplyContext));

/** A PUSH socket: send only, round-robin over the peers that can take a
 * message now. A PUSH never discards: with no eligible peer the send waits
 * and then reports kind "ETIMEDOUT". */
export class PushSocket extends Socket {
  static [TYPE] = native.push;
}
mix(PushSocket, Sends, TrySends);

/** A PULL socket: receive only, fair-queued over its pipes. */
export class PullSocket extends Socket {
  static [TYPE] = native.pull;
}
mix(PullSocket, Receives, TryReceives);

/** A PUB socket: send only, one copy to every subscriber. There is no
 * filtering here, because SP filters at the receiver. */
export class PubSocket extends Socket {
  static [TYPE] = native.pub;
}
mix(PubSocket, Broadcasts);

/** A SUB socket: receive only, and only what matches a subscription. */
export class SubSocket extends Socket {
  static [TYPE] = native.sub;
}
mix(SubSocket, Receives, TryReceives, Subscribes);

/** A PAIR v0 socket: one peer at a time, in both directions, with no
 * protocol header at all. */
export class Pair0Socket extends Socket {
  static [TYPE] = native.pair0;
}
mix(Pair0Socket, Sends, TrySends, Receives, TryReceives);

/** A PAIR v1 socket: one peer at a time, with a hop count; a message past
 * `maxTtl` hops is dropped and the pipe kept. */
export class Pair1Socket extends Socket {
  static [TYPE] = native.pair1;

  /** Messages dropped because they had travelled more than `maxTtl` hops. */
  get droppedOverTtl() {
    return this[NATIVE].droppedOverTtl(this[HANDLE]);
  }

  /** The hop ceiling in force. */
  get maxTtl() {
    return this[NATIVE].maxTtl(this[HANDLE]);
  }
}
mix(Pair1Socket, Sends, TrySends, Receives);

/** A SURVEYOR socket: broadcast a survey, then collect answers until the
 * deadline, which starts at the send and runs for `surveyTimeMs`; its
 * expiry is kind "ETIMEDOUT", indistinguishable from silence because that
 * is all SP gives a surveyor. */
export class SurveyorSocket extends Socket {
  static [TYPE] = native.surveyor;

  /** The survey's deadline in force, in milliseconds. */
  get surveyTimeMs() {
    return this[NATIVE].surveyTimeUs(this[HANDLE]) / 1000;
  }

  /** Responses discarded because their survey's deadline had passed. */
  get discardedLate() {
    return this[NATIVE].discardedLate(this[HANDLE]);
  }
}
mix(SurveyorSocket, Sends, Receives, withContexts(SurveyContext));

/** A RESPONDENT socket: receive a survey, then answer it, or do not, which
 * SP treats as absence rather than failure. */
export class RespondentSocket extends Socket {
  static [TYPE] = native.respondent;
}
mix(RespondentSocket, Sends, Receives, DropsRequests, withContexts(ReplyContext));

/** A BUS socket: one hop, best effort, to every directly connected peer. A
 * mesh must be fully connected for every node to see a message. */
export class BusSocket extends Socket {
  static [TYPE] = native.bus;
}
mix(BusSocket, Broadcasts, Receives, TryReceives);

// ---- raw sockets and the device ----

function protocolOf(protocol) {
  if (typeof protocol === "string") {
    if (!Object.hasOwn(PROTOCOLS, protocol)) {
      throw new RangeError(`protocol is one of ${Object.keys(PROTOCOLS).sort().join(", ")}, not ${protocol}`);
    }
    return PROTOCOLS[protocol];
  }
  if (typeof protocol === "number") {
    if (!PROTOCOL_NAMES.has(protocol)) {
      throw new RangeError(`protocol is one of ${Object.keys(PROTOCOLS).sort().join(", ")}, not ${protocol}`);
    }
    return protocol;
  }
  throw new TypeError(`protocol is a name of PROTOCOLS or its constant, not ${describe(protocol)}`);
}

/**
 * A raw socket of one protocol: the protocol header is the application's.
 * `new RawSocket(context, "req")` (or `"pair1"`, ...; the names of
 * `PROTOCOLS` or their constants) takes and gives `Message` values and
 * names a pipe by its id. It is the building block of a forwarder:
 * `device(first, second)` forwards between two of them. There are no
 * contexts on a raw socket.
 */
export class RawSocket extends Socket {
  static [TYPE] = native.raw;

  constructor(context, protocol, options = null) {
    super(context, options, protocolOf(protocol));
  }

  /** Sends `message` to whichever pipe the protocol picks and resolves with
   * that pipe's id. */
  async send(message, { signal } = {}) {
    const m = messageOf(message);
    const handle = this[HANDLE];
    return op(
      this,
      () => native.raw.send(handle, m.header, m.body),
      native.raw.sendOpWait,
      native.raw.sendOpFd,
      signal,
    );
  }

  /** Sends `message` to the pipe named by `pipe`. */
  async sendTo(pipe, message, { signal } = {}) {
    const id = integer("pipe", pipe, U32);
    const m = messageOf(message);
    const handle = this[HANDLE];
    await op(
      this,
      () => native.raw.sendTo(handle, id, m.header, m.body),
      native.raw.sendToOpWait,
      native.raw.sendToOpFd,
      signal,
    );
  }

  /** Sends a copy to every pipe and returns the `Broadcast`. Never
   * waits. */
  sendToAll(message) {
    const m = messageOf(message);
    return broadcast(native.raw.sendToAll(this[HANDLE], m.header, m.body));
  }

  /** `sendToAll` to every pipe but `pipe`, which is what a forwarder wants
   * for a message it just received on it. */
  sendToAllExcluding(pipe, message) {
    const id = integer("pipe", pipe, U32);
    const m = messageOf(message);
    return broadcast(native.raw.sendToAllExcluding(this[HANDLE], id, m.header, m.body));
  }

  /** Receives the next message, whole, as a frozen `{ pipe, message }`: the
   * pipe it came in on and the body exactly as it arrived behind its
   * header. Aborting it loses nothing. */
  async recv({ signal } = {}) {
    const handle = this[HANDLE];
    const raw = await call(
      this,
      () => native.raw.recv(handle),
      () => native.raw.recvFd(handle),
      signal,
    );
    return Object.freeze({ pipe: raw.pipe, message: new Message(raw.body, { header: raw.header }) });
  }
}

/**
 * Forwards messages between two raw sockets until either is closed, and
 * resolves with a frozen `{ forwarded, dropped }`. Kind "ENOTSUP" when the
 * protocols do not pair. Aborting it stops the forwarding.
 */
export async function device(first, second, { signal } = {}) {
  for (const socket of [first, second]) {
    if (!(socket instanceof RawSocket)) {
      throw new TypeError("device forwards between two RawSocket objects");
    }
  }
  const a = first[HANDLE];
  const b = second[HANDLE];
  return Object.freeze(await op(first, () => native.device(a, b), native.deviceOpWait, native.deviceOpFd, signal));
}
