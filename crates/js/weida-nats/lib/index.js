// weida-nats: a Core NATS client for JavaScript, over the Node-API addon of
// libweida_nats, the C ABI of the Rust `weida-nats` client
// (docs/libraries/nats-js.md). The API is the Python package `weida_nats`'s
// in JavaScript idiom: `connect` and a Connection; a Subscription and the
// connection's Refusals, read by `next()` or `for await`; immutable values
// a caller reads (Message, RemoteInfo, State, Refusal) and builds
// (TlsConfig); and one error class, NatsError.
//
// Every method that waits returns a Promise and takes an optional last
// `{ signal }`; `AbortSignal.timeout(ms)` is the caller's own patience.
// Aborting an operation drops it (a request is withdrawn); aborting a
// receive loses nothing, the next receive gets the message. A dropped object
// throws NatsError `WEIDA_NATS_ECLOSED` without calling C. Durations are
// milliseconds.
//
// No protocol behaviour lives here: subject validation, INFO.max_payload,
// the inbox, the mandatory request window, the 503-versus-timeout
// distinction, queue groups and every bound are the library's, called and
// never re-derived.
import { fileURLToPath } from "node:url";

import native, { libraryPath as LIBRARY_PATH } from "./native.js";
import { NatsError } from "./errors.js";
import {
  MAX_QUEUE,
  buildHeaders,
  buildTls,
  count,
  headersOf,
  ms,
  nativeOptions,
  subjectOf,
} from "./arguments.js";
import { nonceQueue, served } from "./signers.js";
import {
  bytes,
  certPem,
  isAnchor,
  isBytes,
  keyPem,
  optionalText,
  optionsOf,
  text,
  withBuilt,
} from "./shared/convert.js";
import { HANDLE, Handle, adopt, noConstructor } from "./shared/handle.js";
import { call, op } from "./shared/wait.js";

export { NatsError };

const C = native.CONSTANTS;
const U64 = 2n ** 64n - 1n;
const decoder = new TextDecoder("utf-8", { fatal: true });

/** Every constant of weida_nats.h by name (`WEIDA_NATS_ENO_RESPONDERS`,
 * `WEIDA_NATS_DEFAULT_PING_INTERVAL_MS`, ...), frozen. */
export const CONSTANTS = C;

/** The status of the fast no-responder answer, which `Message.status`
 * carries. */
export const NO_RESPONDERS = C.WEIDA_NATS_NO_RESPONDERS_STATUS;
/** The default port of a NATS server. */
export const DEFAULT_PORT = C.WEIDA_NATS_PORT;
/** What an inbox subject starts with unless the `inboxPrefix` option says
 * otherwise. A literal: the C header cannot carry a string constant. */
export const INBOX_PREFIX = "_INBOX.";

/** The version of the native library this package opened, which is the
 * package's own (the loader refuses a library of another version). */
export function version() {
  return native.version();
}

/** The absolute path of the native library this package opened: the
 * libweida_full of weida-native-full when that is installed at this
 * package's version (and then the same file `weida` opened), else the
 * libweida_nats the package carries. */
export function libraryPath() {
  return LIBRARY_PATH;
}

/** The description of a status code, either sign; "unknown error" for one
 * libweida_nats does not define. */
export function strerror(code) {
  return native.strerror(code);
}

const EMPTY = new Uint8Array(0);

// ---- values a caller reads ----

/**
 * One delivered message, copied out when it arrived, so holding one pins
 * nothing of the connection; frozen. `subject` is the literal subject it was
 * published on as octets (a Uint8Array), not the pattern that matched it;
 * `subjectStr` is that as text, null where it is not UTF-8. `sid` is the
 * subscription this copy was delivered to. `replyTo` is where the publisher
 * listens for a response (octets, or null). `payload` is exactly as long as
 * the control line declared. `headers` is the header block as frozen
 * `[name, value]` pairs in order, duplicates kept (null for a message that
 * arrived as MSG rather than HMSG); `status` is the `NATS/1.0` status (null
 * for none) and `isNoResponders` whether it is the 503 answer.
 */
export class Message {
  constructor() {
    noConstructor("Message", "a subscription or a request");
  }

  get subjectStr() {
    try {
      return decoder.decode(this.subject);
    } catch {
      return null;
    }
  }
}

function message(raw) {
  const m = Object.create(Message.prototype);
  m.subject = raw.subject;
  m.sid = raw.sid;
  m.replyTo = raw.replyTo;
  m.payload = raw.payload;
  m.headers = raw.headers === null ? null : Object.freeze(raw.headers.map((pair) => Object.freeze(pair)));
  m.status = raw.status;
  m.isNoResponders = raw.isNoResponders;
  return Object.freeze(m);
}

/**
 * The server's INFO as the connection understands it now: a frozen snapshot
 * with the fields the protocol names. A later INFO merges into what the
 * connection holds rather than replacing it, so a topology notice that
 * mentions no `maxPayload` does not change one. `connectUrls` are the
 * servers a client can connect to: the material a reconnect policy needs,
 * which this client does not have.
 */
export class RemoteInfo {
  constructor() {
    noConstructor("RemoteInfo", "Connection.info()");
  }
}

function remoteInfo(raw) {
  const i = Object.create(RemoteInfo.prototype);
  for (const key of [
    "serverId",
    "serverName",
    "version",
    "proto",
    "host",
    "port",
    "maxPayload",
    "headers",
    "authRequired",
    "tlsRequired",
    "tlsAvailable",
    "tlsVerify",
    "nonce",
    "lameDuck",
  ]) {
    i[key] = raw[key];
  }
  i.connectUrls = Object.freeze(raw.connectUrls);
  return Object.freeze(i);
}

const STATES = new Map([
  [C.WEIDA_NATS_STATE_CONNECTED, "connected"],
  [C.WEIDA_NATS_STATE_CLOSED, "closed"],
  [C.WEIDA_NATS_STATE_FAILED, "failed"],
]);

/**
 * Where a connection is, frozen. Three states and no fourth: NATS has no
 * CLOSE verb, so ending a connection is ending the transport, and a
 * connection that failed keeps the reason. `name` is `"connected"`,
 * `"closed"` or `"failed"`, `why` the reason of a failed one (else null),
 * and `isUsable` whether anything further can be sent.
 */
export class State {
  constructor() {
    noConstructor("State", "Connection.state()");
  }

  get isUsable() {
    return this.name === "connected";
  }
}

function state(raw) {
  const s = Object.create(State.prototype);
  s.name = STATES.get(raw.kind);
  s.why = raw.message;
  return Object.freeze(s);
}

const REFUSAL_KINDS = new Map([
  [C.WEIDA_NATS_REFUSAL_PERMISSION_VIOLATION, "permissionViolation"],
  [C.WEIDA_NATS_REFUSAL_INVALID_SUBJECT, "invalidSubject"],
  [C.WEIDA_NATS_REFUSAL_SUBSCRIPTION_LIMIT, "subscriptionLimit"],
  [C.WEIDA_NATS_REFUSAL_UNKNOWN, "unknown"],
]);

/** What a refused operation was refused for: `RefusalKind.PERMISSION_VIOLATION`
 * (`"permissionViolation"`), `INVALID_SUBJECT`, `SUBSCRIPTION_LIMIT`, or
 * `UNKNOWN` for a sentence this package has no name for (the library's kind
 * is non-exhaustive). `RefusalKind.of(code)` is the kind of a
 * `WEIDA_NATS_REFUSAL_*` constant, `UNKNOWN` for one it does not know. */
export const RefusalKind = Object.freeze(
  Object.defineProperty(
    {
      PERMISSION_VIOLATION: "permissionViolation",
      INVALID_SUBJECT: "invalidSubject",
      SUBSCRIPTION_LIMIT: "subscriptionLimit",
      UNKNOWN: "unknown",
    },
    "of",
    { value: (code) => REFUSAL_KINDS.get(code) ?? "unknown" },
  ),
);

/**
 * An -ERR that leaves the connection alone, frozen: a publish or
 * subscription outside the user's permissions, a malformed subject, the
 * subscription limit. The call that caused it returned long ago, which is
 * why this is where an application learns that a publish was not accepted.
 * `kind` is a RefusalKind, `subject` the subject the sentence names (or
 * null) and `reason` the server's own sentence.
 */
export class Refusal {
  constructor() {
    noConstructor("Refusal", "a connection's Refusals");
  }
}

function refusal(raw) {
  const r = Object.create(Refusal.prototype);
  r.kind = RefusalKind.of(raw.kind);
  r.subject = raw.subject;
  r.reason = raw.reason;
  return Object.freeze(r);
}

// ---- the TLS terms ----

/**
 * The client side of TLS for a connection (`connect(host, port, { tls })`),
 * frozen. `ca` is what the server's certificate must chain to: PEM bytes, an
 * X509Certificate, the path of a PEM file (a string or a file: URL, read
 * when the connection is started), or an array of those. `identity` is an
 * optional client certificate `{ cert, key }` for a server whose INFO says
 * `tls_verify`: `cert` PEM bytes, an X509Certificate or an array of them,
 * `key` PEM bytes or a private KeyObject. `serverName` is the name the
 * certificate must carry: this one, else the `tlsServerName` option, else
 * the host. `verify: false` skips the certificate check entirely, for a test
 * against a throwaway certificate.
 *
 * Handing terms over is asking for TLS whatever the server's INFO says
 * (NATS upgrades the connection in place after it), and the handshake
 * completes before any ordinary traffic. Verifying with no `ca` is refused
 * by the connect, kind "Configuration", because it could only fail every
 * handshake. There is no default store: which authorities an application
 * trusts is the application's decision.
 */
export class TlsConfig {
  constructor(options = {}) {
    const o = optionsOf(options, ["ca", "identity", "serverName", "verify"], "TlsConfig");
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

// ---- subjects ----

/** Whether the subscription `pattern` selects `subject`, by the server's
 * own rule: `*` is exactly one token and `>` one or more, last. */
export function matches(pattern, subject) {
  return native.subjectMatches(text("pattern", pattern), text("subject", subject));
}

/** Throws NatsError kind "InvalidSubject" (`condition` the rule) where
 * `subject` is not one this client will publish to: empty, an empty token,
 * whitespace, or a wildcard (wildcards are for subscriptions). */
export function checkPublishSubject(subject) {
  native.checkPublishSubject(text("subject", subject));
}

/** Throws kind "InvalidSubject" where `subject` is not a legal subscription
 * pattern: as a publish subject, and a `>` that is not the last token. */
export function checkSubscribeSubject(subject) {
  native.checkSubscribeSubject(text("subject", subject));
}

/** Throws kind "InvalidSubject" where `group` is not a legal queue group
 * name: empty, or with whitespace or a control byte. */
export function checkQueueGroup(group) {
  native.checkQueueGroup(text("group", group));
}

// ---- connecting ----

const REACTOR = Symbol("weida-nats.reactor");
const PARENT = Symbol("weida-nats.parent");

/** A reactor (weida_nats_context): the library's own threads, which no
 * JavaScript event loop drives. It shuts down in the background once it and
 * every connection, subscription, refusals and operation made from it are
 * gone. */
class Reactor extends Handle {}

function optionsObject(options, what) {
  if (options == null) {
    return {};
  }
  if (typeof options !== "object") {
    throw new TypeError(`the options of ${what} are an object`);
  }
  return options;
}

/** The checked arguments of a connect: everything is refused here, before
 * anything is dialled. Returns `{ host, port, options, signer }`, the C
 * options the caller's to drop. */
function connectArguments(host, port, tls, rest) {
  text("host", host);
  const p = count("port", port, 65535);
  if (tls != null && !(tls instanceof TlsConfig)) {
    throw new TypeError("tls is a TlsConfig");
  }
  const { handle, signer } = nativeOptions(rest);
  return { host, port: p, options: handle, signer };
}

/** Runs the handshake on `reactor` and wraps what comes back: the one place
 * a connection is made, so the constructors differ in the line that chose
 * the reactor and in nothing else. Drops `args.options`. */
async function dial(reactor, args, tls, signal) {
  let queue = null;
  try {
    queue = args.signer === null ? null : nonceQueue(args.signer);
    const handle = await served(queue, () =>
      op(
        reactor,
        () => {
          const start = (terms) =>
            native.connectionConnect(
              reactor[HANDLE],
              args.host,
              args.port,
              args.options,
              terms,
              queue === null ? null : queue[HANDLE],
            );
          return tls == null ? start(null) : withBuilt(buildTls, tls, start);
        },
        native.connectionConnectOpWait,
        native.connectionConnectOpFd,
        signal,
      ),
    );
    const connection = adopt(Connection, handle);
    connection[REACTOR] = reactor;
    return connection;
  } finally {
    queue?.drop();
    native.drop(args.options);
  }
}

/**
 * Connects to `host`:`port` and resolves with a Connection that owns its
 * reactor. `options` holds every CONNECT field and bound (an unknown name is
 * refused with kind "Configuration" naming the real ones): `name`,
 * `verbose`, `pedantic`, `headers`, `noResponders`, `echo`, `requireTls`,
 * `tlsServerName`, `pingIntervalMs`, `maxPingsOut`, `inboxPrefix`,
 * `maxSubscriptions`, `maxPendingRequests`, `subscriptionQueue`,
 * `maxQueuedBytes`, `outgoingQueue`, `refusalQueue`, `maxConnectUrls`,
 * `maxHeaderEntries`, `maxControlLine`, `maxInboundControlLine`,
 * `maxInfoLine`, `maxInboundPayload`, `handshakeTimeoutMs`,
 * `writeTimeoutMs`, `maxResolvedAddresses`; the credentials `token`, `user`
 * and `password`, `jwt` with an optional `signer`, `nkeySigner`; and
 * `tls` (a TlsConfig), `workerThreads` (the reactor's threads, 1 by
 * default: enough for a driver whose work is a socket and a timer) and
 * `signal`. A signer is a function taking the server's nonce as bytes and
 * returning, or resolving with, the base64url signature or a
 * `[signature, publicKey]` pair; it runs on this thread while the connect is
 * awaited.
 */
export async function connect(host, port, options = {}) {
  const { workerThreads = 1, tls = null, signal, ...rest } = optionsObject(options, "connect");
  const threads = count("workerThreads", workerThreads, U64);
  const args = connectArguments(host, port, tls, rest);
  let reactor;
  try {
    signal?.throwIfAborted();
    reactor = adopt(Reactor, native.contextOwned(threads));
  } catch (error) {
    native.drop(args.options);
    throw error;
  }
  try {
    return await dial(reactor, args, tls, signal);
  } catch (error) {
    reactor.drop();
    throw error;
  }
}

// ---- the connection ----

/** Starts a SUB on `connection` and wraps the Subscription it resolves
 * with; the subscription keeps the connection object alive, so a program
 * that keeps a subscription and drops the connection object still has its
 * messages. */
async function subscribing(connection, subject, group, signal) {
  const handle = await op(
    connection,
    () => native.connectionSubscribe(connection[HANDLE], subject, group),
    native.connectionSubscribeOpWait,
    native.connectionSubscribeOpFd,
    signal,
  );
  const subscription = adopt(Subscription, handle);
  subscription[PARENT] = connection;
  subscription[READERS] = 0;
  return subscription;
}

/** One connection to one server; every method that waits returns a
 * Promise. */
export class Connection extends Handle {
  constructor() {
    super();
    noConstructor("Connection", "connect()");
  }

  /** Always rejects with kind "Runtime": libweida_nats owns its reactor and
   * has no constructor that joins an ambient one. Kept so a caller that
   * tried it learns why; `connectSharing` shares a reactor. */
  static async connectCurrent() {
    throw native.errorWith(
      C.WEIDA_NATS_ERUNTIME,
      "there is no ambient reactor: a connection owns its own, or shares another's",
      null,
      null,
      0,
    );
  }

  /** A second connection on `other`'s reactor: two connections over one
   * thread pool, which is what a program that talks to two clusters wants.
   * `options` as `connect`'s, without `workerThreads`. */
  static async connectSharing(other, host, port, options = {}) {
    if (!(other instanceof Connection)) {
      throw new TypeError("other is a Connection");
    }
    const { tls = null, signal, ...rest } = optionsObject(options, "connectSharing");
    const args = connectArguments(host, port, tls, rest);
    try {
      signal?.throwIfAborted();
    } catch (error) {
      native.drop(args.options);
      throw error;
    }
    return dial(other[REACTOR], args, tls, signal);
  }

  /** The server's INFO as it now stands, a RemoteInfo. */
  info() {
    return remoteInfo(native.connectionInfo(this[HANDLE]));
  }

  /** INFO.max_payload: the largest publication this server accepts. The
   * check against it is the library's, before anything is written. */
  maxPayload() {
    return native.connectionMaxPayload(this[HANDLE]);
  }

  /** Whether headers were negotiated, which is what HPUB needs. */
  headersSupported() {
    return native.connectionHeadersSupported(this[HANDLE]);
  }

  /** Whether the server has said it is draining (INFO.ldm). */
  isLameDuck() {
    return native.connectionIsLameDuck(this[HANDLE]);
  }

  /** Where this connection is, now: a State. */
  state() {
    return state(native.connectionState(this[HANDLE]));
  }

  /** A reader of the refusals the server sends from now on. Publishing
   * succeeds when the operation was queued, and nothing more: this is where
   * an application learns that a publish was not accepted. */
  refusals() {
    const reader = adopt(Refusals, native.connectionRefusals(this[HANDLE]));
    reader[PARENT] = this;
    reader[READERS] = 0;
    return reader;
  }

  /**
   * `PUB <subject> <#bytes>`. Resolving means the operation was queued for
   * the driver and nothing more: Core NATS has no publish acknowledgement.
   * `flush` is how a caller learns the server read it; `refusals()` how it
   * learns the server did not accept it. A payload above `maxPayload()` is
   * refused before the wire, kind "PayloadTooLarge" with `max` the bound.
   */
  async publish(subject, payload, { signal } = {}) {
    const s = subjectOf("subject", subject);
    const data = bytes("payload", payload);
    await op(
      this,
      () => native.connectionPublishWith(this[HANDLE], s, null, null, data),
      native.connectionPublishOpWait,
      native.connectionPublishOpFd,
      signal,
    );
  }

  /** PUB or HPUB with an optional reply subject (what makes a publication a
   * request) and header block: an array of `[name, value]` pairs (the one
   * spelling that can repeat a name), a Map or an object. A block needs
   * `headersSupported()`; that refusal is the library's. */
  async publishWith(subject, { replyTo = null, headers = null, payload = null, signal } = {}) {
    const s = subjectOf("subject", subject);
    const reply = replyTo == null ? null : subjectOf("replyTo", replyTo);
    const pairs = headers == null ? null : headersOf(headers);
    const data = payload == null ? EMPTY : bytes("payload", payload);
    await op(
      this,
      () =>
        pairs === null
          ? native.connectionPublishWith(this[HANDLE], s, reply, null, data)
          : withBuilt(buildHeaders, pairs, (h) => native.connectionPublishWith(this[HANDLE], s, reply, h, data)),
      native.connectionPublishOpWait,
      native.connectionPublishOpFd,
      signal,
    );
  }

  /** `SUB <subject> <sid>`: one copy of every matching publication. */
  async subscribe(subject, { signal } = {}) {
    return subscribing(this, subjectOf("subject", subject), null, signal);
  }

  /** `SUB <subject> <queue group> <sid>`: one copy per publication between
   * all members of the group. A queue group is not a broker queue: an
   * ordinary subscription beside one still gets its own copy. */
  async subscribeWithQueueGroup(subject, queueGroup, { signal } = {}) {
    return subscribing(this, subjectOf("subject", subject), subjectOf("queueGroup", queueGroup), signal);
  }

  /**
   * Publishes a request and resolves with the one reply that arrives within
   * `timeoutMs` (the window, mandatory: a request API that can hang is the
   * failure this call exists to prevent). Three outcomes, three facts: a
   * Message; kind "NoResponders", which arrives in one round trip because
   * nobody was subscribed then; and kind "RequestTimeout", which means
   * somebody may well have been.
   */
  async request(subject, payload, timeoutMs, { signal } = {}) {
    const s = subjectOf("subject", subject);
    const data = bytes("payload", payload);
    const window = ms("timeoutMs", timeoutMs);
    return message(
      await op(
        this,
        () => native.connectionRequest(this[HANDLE], s, data, window),
        native.connectionRequestOpWait,
        native.connectionRequestOpFd,
        signal,
      ),
    );
  }

  /** Publishes a request and collects every reply that arrives within
   * `timeoutMs`, up to `maxReplies`: scatter-gather. It resolves with what
   * arrived when the window closed, which may be nothing; a 503 is still
   * kind "NoResponders". */
  async requestMany(subject, payload, timeoutMs, maxReplies, { signal } = {}) {
    const s = subjectOf("subject", subject);
    const data = bytes("payload", payload);
    const window = ms("timeoutMs", timeoutMs);
    const most = count("maxReplies", maxReplies, MAX_QUEUE);
    const replies = await op(
      this,
      () => native.connectionRequestMany(this[HANDLE], s, data, window, most),
      native.connectionRequestManyOpWait,
      native.connectionRequestManyOpFd,
      signal,
    );
    return Object.freeze(replies.map(message));
  }

  /** PING, resolved when the PONG comes back: the protocol's only round
   * trip, and the only way to learn that the server has read everything
   * written before it. Not a delivery confirmation. */
  async flush({ signal } = {}) {
    await op(
      this,
      () => native.connectionFlush(this[HANDLE]),
      native.connectionFlushOpWait,
      native.connectionFlushOpFd,
      signal,
    );
  }

  /** Ends the connection. Idempotent: closing a closed connection is not a
   * failure, and there is no CLOSE verb to be refused. */
  async close({ signal } = {}) {
    await op(
      this,
      () => native.connectionClose(this[HANDLE]),
      native.connectionCloseOpWait,
      native.connectionCloseOpFd,
      signal,
    );
  }

  /** Waits for the server to enter Lame Duck Mode: true when the notice
   * arrived, false when the connection ended first. Where to redial to is
   * `info().connectUrls`. */
  async lameDuckNotice({ signal } = {}) {
    return op(
      this,
      () => native.connectionLameDuckNotice(this[HANDLE]),
      native.connectionLameDuckNoticeOpWait,
      native.connectionLameDuckNoticeOpFd,
      signal,
    );
  }

  /** Waits for the connection to stop being usable, and says why: the State
   * it left to. */
  async closed({ signal } = {}) {
    return state(
      await op(
        this,
        () => native.connectionClosed(this[HANDLE]),
        native.connectionClosedOpWait,
        native.connectionClosedOpFd,
        signal,
      ),
    );
  }
}

// ---- what a connection streams ----

const READERS = Symbol("weida-nats.readers");

/** What `tryNext` throws while another reader waits: Node's own EAGAIN,
 * because "nothing queued" and "somebody else is reading" are different
 * facts. */
function busy(what) {
  const error = new Error(`another reader is waiting on this ${what}, and this call was told not to wait`);
  error.code = "EAGAIN";
  return error;
}

/** The next item of the try handle `stream`, or null once it ended. */
async function receive(stream, next, fd, signal) {
  const handle = stream[HANDLE];
  stream[READERS] += 1;
  try {
    return await call(
      stream,
      () => next(handle),
      () => fd(handle),
      signal,
    );
  } finally {
    stream[READERS] -= 1;
  }
}

/** The next item if one is queued, null if not or once it ended. */
function tryReceive(stream, next, what) {
  if (stream[READERS] > 0) {
    throw busy(what);
  }
  const raw = next(stream[HANDLE]);
  return raw === native.AGAIN ? null : raw;
}

/**
 * One SUB and what it receives: `next()`, `tryNext()` and `for await`. A
 * subscription ends when it is unsubscribed, when an auto-unsubscribe count
 * is reached, when the server refuses it or when the connection goes away;
 * `next()` resolves with null then and a loop ends. Aborting a `next()`
 * loses nothing: the take stays in flight in the library and the next
 * receive gets its message. Leaving a loop early leaves the subscription
 * usable. Dropping it unsubscribes, as dropping the library's Subscription
 * does.
 */
export class Subscription extends Handle {
  constructor() {
    super();
    noConstructor("Subscription", "Connection.subscribe()");
  }

  /** The next Message, waiting for one, or null once the subscription has
   * ended. Unbounded: a caller that wants a deadline passes
   * `{ signal: AbortSignal.timeout(ms) }`. */
  async next({ signal } = {}) {
    const raw = await receive(this, native.subscriptionNext, native.subscriptionFd, signal);
    return raw === null ? null : message(raw);
  }

  /** The next Message if one is already queued, null if not (or once the
   * subscription ended). Throws an Error with `code` "EAGAIN" while another
   * `next()` is waiting, rather than say "no message" about a subscription
   * that may well have one. */
  tryNext() {
    const raw = tryReceive(this, native.subscriptionNext, "subscription");
    return raw === null ? null : message(raw);
  }

  /** `UNSUB <sid>`: removes the subscription now. It does not wait behind a
   * pending `next()`, which resolves with null; messages the server had
   * already written stay readable. */
  async unsubscribe({ signal } = {}) {
    const handle = this[HANDLE];
    await call(
      this,
      () => native.subscriptionUnsubscribe(handle, null),
      () => native.subscriptionFd(handle),
      signal,
    );
  }

  /** `UNSUB <sid> <maxMsgs>`: removes the subscription once it has received
   * `maxMsgs` messages in total, as the server counts them, so one that has
   * already had that many ends at once. */
  async unsubscribeAfter(maxMsgs, { signal } = {}) {
    const most = count("maxMsgs", maxMsgs, U64);
    const handle = this[HANDLE];
    await call(
      this,
      () => native.subscriptionUnsubscribe(handle, most),
      () => native.subscriptionFd(handle),
      signal,
    );
  }

  /** The subject or pattern this subscription asked for, as octets. */
  subject() {
    return native.subscriptionSubject(this[HANDLE]);
  }

  /** The queue group this subscription joined as octets, or null. */
  queueGroup() {
    return native.subscriptionQueueGroup(this[HANDLE]);
  }

  /** The sid this client chose, which every MSG for it carries. */
  sid() {
    return native.subscriptionSid(this[HANDLE]);
  }

  /** How many copies were dropped because the queue for this subscription
   * (`subscriptionQueue` messages, or `maxQueuedBytes` over the
   * connection) was full: Core NATS is at-most-once. Exact while no receive
   * is in flight; while one is, as of the last one that began or
   * finished. */
  dropped() {
    return native.subscriptionDropped(this[HANDLE]);
  }

  /** The Refusal that ended this subscription, or null where it did not
   * end that way. */
  refusal() {
    const raw = native.subscriptionRefusal(this[HANDLE]);
    return raw === null ? null : refusal(raw);
  }

  async *[Symbol.asyncIterator]() {
    for (let m = await this.next(); m !== null; m = await this.next()) {
      yield m;
    }
  }
}

/** The refusals the server sent from the moment `Connection.refusals()`
 * made this reader on: `next()`, `tryNext()` and `for await`, ending once
 * the connection has ended and every refusal was taken. `refusalQueue`
 * bounds what is kept; `lost()` counts what the reader fell too far behind
 * to have kept. */
export class Refusals extends Handle {
  constructor() {
    super();
    noConstructor("Refusals", "Connection.refusals()");
  }

  /** The next Refusal, waiting for one, or null once the connection has
   * ended and every refusal was taken. */
  async next({ signal } = {}) {
    const raw = await receive(this, native.refusalsNext, native.refusalsFd, signal);
    return raw === null ? null : refusal(raw);
  }

  /** The next Refusal if one is already queued, null if not; throws as
   * `Subscription.tryNext` does while another `next()` is waiting. */
  tryNext() {
    const raw = tryReceive(this, native.refusalsNext, "refusals reader");
    return raw === null ? null : refusal(raw);
  }

  /** How many refusals were not kept because the reader was too far
   * behind. */
  lost() {
    return native.refusalsLost(this[HANDLE]);
  }

  async *[Symbol.asyncIterator]() {
    for (let r = await this.next(); r !== null; r = await this.next()) {
      yield r;
    }
  }
}
